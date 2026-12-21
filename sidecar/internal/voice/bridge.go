package voice

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
)

// ControlEvent mirrors pa-voice/packages/transport-ws/src/protocol.ts control events.
type ControlEvent struct {
	Type        string `json:"type"`
	Muted       bool   `json:"muted,omitempty"`
	Speaking    bool   `json:"speaking,omitempty"`
	Text        string `json:"text,omitempty"`
	ID          string `json:"id,omitempty"`
	TaskID      string `json:"taskId,omitempty"`
	ResumeToken string `json:"resumeToken,omitempty"`
	OutputID    string `json:"outputId,omitempty"`
	Epoch       uint32 `json:"epoch,omitempty"`
	PlayedMs    int64  `json:"playedMs,omitempty"`
	Ended       bool   `json:"ended,omitempty"`
}

// DownlinkAudioFrame matches pa-voice/packages/transport-ws/src/protocol.ts binary downlink format:
// [0x02, epoch(u32le), seq(u32le), idLen(u8), ...outputId, ...pcm16le]
type DownlinkAudioFrame struct {
	Epoch    uint32
	Seq      uint32
	OutputID string
	PCM      []byte
}

// DecodeDownlinkFrame parses a binary downlink PCM frame from pa-voice transport-ws.
func DecodeDownlinkFrame(b []byte) (DownlinkAudioFrame, error) {
	if len(b) < 11 || b[0] != 2 {
		return DownlinkAudioFrame{}, errors.New("invalid pa-voice downlink frame")
	}
	idLen := int(b[9])
	start := 10 + idLen
	if idLen == 0 || start > len(b) || (len(b)-start)%2 != 0 {
		return DownlinkAudioFrame{}, errors.New("corrupt pa-voice downlink frame")
	}
	return DownlinkAudioFrame{
		Epoch:    binary.LittleEndian.Uint32(b[1:5]),
		Seq:      binary.LittleEndian.Uint32(b[5:9]),
		OutputID: string(b[10:start]),
		PCM:      b[start:],
	}, nil
}

// EncodeUplinkFrame wraps raw PCM16LE bytes into pa-voice transport-ws uplink binary format: [0x01, ...pcm].
func EncodeUplinkFrame(pcm []byte) []byte {
	out := make([]byte, 1+len(pcm))
	out[0] = 1
	copy(out[1:], pcm)
	return out
}

// Session represents one active low-bandwidth WebRTC Opus (+ reserved VideoTrack) call bridged to pa-voice.
type Session struct {
	SessionID   string
	DeviceID    string
	ResumeToken string
	VoiceTicket string
	AudioTrack  *webrtc.TrackLocalStaticSample // Opus 48kHz (24-32 kbps)
	VideoTrack  *webrtc.TrackLocalStaticSample // Reserved H.264 track for future live video calls

	mu         sync.Mutex
	upstream   *websocket.Conn
	outbox     chan upstreamMsg // every write to pa-voice goes through one writer goroutine
	ctrlDC     *webrtc.DataChannel
	downPCMIn  io.WriteCloser
	upOggIn    io.WriteCloser
	upOgg      *OggOpusWriter
	ctx        context.Context
	cancel     context.CancelFunc
	closed     bool
	hangup     sync.Once
	uplinkPkts int64
	playback   *playbackQueue

	// Only the upstream reader updates these, in wire order.
	live, reported, ended bool
}

type upstreamMsg struct {
	kind    int
	data    []byte
	written chan struct{}
}

// sendUpstream queues a message for pa-voice. gorilla/websocket allows only one
// concurrent writer for uplink audio, control and playback reports. Drop
// incoming data when full so a stalled upstream cannot block media capture.
func (s *Session) sendUpstream(kind int, data []byte) {
	s.mu.Lock()
	box, closed := s.outbox, s.closed
	s.mu.Unlock()
	if box == nil || closed {
		return
	}
	select {
	case box <- upstreamMsg{kind: kind, data: data}:
	default:
	}
}

func (s *Session) sendReports(reports []PlaybackReport) {
	for _, r := range reports {
		if b, err := json.Marshal(r); err == nil {
			s.sendUpstream(websocket.TextMessage, b)
		}
	}
}

func runUpstreamWriter(ctx context.Context, conn *websocket.Conn, box <-chan upstreamMsg) {
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-box:
			_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
			err := conn.WriteMessage(m.kind, m.data)
			if m.written != nil {
				close(m.written)
			}
			if err != nil {
				_ = conn.Close() // Wake the reader, which owns the terminal notification.
				return
			}
		}
	}
}

// UplinkPackets returns the number of inbound Opus RTP packets received from the remote peer.
func (s *Session) UplinkPackets() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.uplinkPkts
}

// WriteOpusFrame writes one encoded Opus audio frame (20ms default) to the WebRTC AudioTrack.
func (s *Session) WriteOpusFrame(opusPacket []byte, dur time.Duration) error {
	if dur <= 0 {
		dur = 20 * time.Millisecond
	}
	return s.AudioTrack.WriteSample(media.Sample{Data: opusPacket, Duration: dur})
}

// Bridge manages active voice/video call sessions and bridges them to pa-voice loopback transport.
type Bridge struct {
	voiceWSURL string
	voiceToken string
	ffmpegBin  string
	dialer     *websocket.Dialer

	mu       sync.RWMutex
	sessions map[string]*Session
}

func NewBridge(voiceWSURL string) *Bridge {
	return &Bridge{
		voiceWSURL: voiceWSURL,
		ffmpegBin:  "ffmpeg",
		dialer:     &websocket.Dialer{HandshakeTimeout: 5 * time.Second},
		sessions:   make(map[string]*Session),
	}
}

func (b *Bridge) SetVoiceToken(token string) {
	b.mu.Lock()
	b.voiceToken = token
	b.mu.Unlock()
}

// AttachTracks creates the Opus AudioTrack + reserved VideoTrack and wires pc.OnTrack for inbound Opus RTP!
func (b *Bridge) AttachTracks(ctx context.Context, pc *webrtc.PeerConnection, sessionID, deviceID, resumeToken, voiceTicket string) (*Session, error) {
	audioTrack, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2},
		"pa-voice-audio",
		"pa-voice",
	)
	if err != nil {
		return nil, err
	}
	if _, err := pc.AddTrack(audioTrack); err != nil {
		return nil, err
	}

	videoTrack, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeH264, ClockRate: 90000},
		"pa-voice-video",
		"pa-voice",
	)
	if err != nil {
		return nil, err
	}
	if _, err := pc.AddTrack(videoTrack); err != nil {
		return nil, err
	}

	sessCtx, cancel := context.WithCancel(ctx)
	sess := &Session{
		SessionID:   sessionID,
		DeviceID:    deviceID,
		ResumeToken: resumeToken,
		VoiceTicket: voiceTicket,
		AudioTrack:  audioTrack,
		VideoTrack:  videoTrack,
		ctx:         sessCtx,
		cancel:      cancel,
	}

	// Handle inbound microphone Opus RTP track from mobile/web browser -> decode to PCM -> pa-voice [0x01, ...pcm].
	pc.OnTrack(func(remote *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		if !strings.EqualFold(remote.Codec().MimeType, webrtc.MimeTypeOpus) {
			return
		}
		b.pumpUplinkOpus(sessCtx, sess, remote)
	})

	b.mu.Lock()
	if b.sessions[sessionID] != nil {
		b.mu.Unlock()
		cancel()
		return nil, errors.New("voice session already active")
	}
	b.sessions[sessionID] = sess
	b.mu.Unlock()
	return sess, nil
}

// SetControlChannel waits for the ordered DataChannel before starting the one
// upstream reader. Only that reader sends terminal messages, including on EOF.
func (b *Bridge) SetControlChannel(sess *Session, dc *webrtc.DataChannel, onEnded func()) {
	sess.mu.Lock()
	if sess.closed || sess.ctrlDC != nil {
		sess.mu.Unlock()
		_ = dc.Close()
		return
	}
	sess.ctrlDC = dc
	sess.mu.Unlock()

	dc.OnClose(onEnded)
	dc.OnOpen(func() {
		err := b.runUpstream(sess, dc)
		if sess.ctx.Err() != nil {
			return
		}
		if err != nil && dc.ReadyState() == webrtc.DataChannelStateOpen {
			if !sess.reported {
				text := "语音服务未能接通，请稍后再试"
				if sess.live {
					text = "语音服务连接中断，请重新拨打"
				}
				notice, _ := json.Marshal(map[string]string{"type": "notice", "level": "error", "text": text})
				_ = dc.SendText(string(notice))
			}
			if dc.SendText(`{"type":"state","connection":"ended","floor":"quiet"}`) != nil {
				onEnded()
			}
		}
		b.Close(sess)
		// Let the ordered terminal messages drain before closing the peer.
		_ = dc.Close()
	})
}

func (b *Bridge) runUpstream(sess *Session, ctrlDC *webrtc.DataChannel) error {
	if b.voiceWSURL == "" {
		return errors.New("pa-voice upstream URL not configured")
	}
	conn, _, err := b.dialer.DialContext(sess.ctx, b.voiceWSURL, nil)
	if err != nil {
		return err
	}

	b.mu.RLock()
	tok := b.voiceToken
	b.mu.RUnlock()
	if sess.VoiceTicket != "" {
		tok = sess.VoiceTicket
	}

	hello := map[string]any{
		"type":       "hello",
		"v":          1,
		"client":     "pa-remote-webrtc",
		"inputRate":  16000,
		"outputRate": 48000,
	}
	if tok != "" {
		hello["token"] = tok
	}
	sess.mu.Lock()
	if sess.ResumeToken != "" {
		hello["resumeToken"] = sess.ResumeToken
	}
	sess.mu.Unlock()
	_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if err := conn.WriteJSON(hello); err != nil {
		_ = conn.Close()
		return err
	}

	sess.mu.Lock()
	if sess.closed {
		sess.mu.Unlock()
		_ = conn.Close()
		return errors.New("voice session closed")
	}
	sess.upstream = conn
	sess.outbox = make(chan upstreamMsg, 512)
	box := sess.outbox
	sess.mu.Unlock()
	go runUpstreamWriter(sess.ctx, conn, box)

	for {
		msgType, payload, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		switch msgType {
		case websocket.TextMessage:
			if !b.handleVoiceText(sess, payload) {
				if sess.playback == nil {
					return errors.New("invalid voice output rate")
				}
				continue
			}
			if err := ctrlDC.SendText(string(payload)); err != nil {
				return err
			}
			if sess.ended {
				return nil
			}
		case websocket.BinaryMessage:
			frame, err := DecodeDownlinkFrame(payload)
			if err == nil && len(frame.PCM) > 0 && sess.playback != nil {
				sess.playback.Push(frame)
			}
		}
	}
}

// handleVoiceText applies pa-voice playback control messages locally. It
// returns true when the message should also be forwarded to the phone.
func (b *Bridge) handleVoiceText(s *Session, raw []byte) bool {
	var m struct {
		Type       string `json:"type"`
		Epoch      uint32 `json:"epoch"`
		OutputID   string `json:"outputId"`
		OutputRate int    `json:"outputRate"`
		Connection string `json:"connection"`
		Level      string `json:"level"`
		On         bool   `json:"on"`
	}
	if json.Unmarshal(raw, &m) != nil {
		return true
	}
	switch m.Type {
	case "state":
		if m.Connection == "live" {
			s.live = true
			s.reported = false
		}
		s.ended = m.Connection == "ended"
	case "notice":
		if m.Level == "error" || (!s.live && m.Level == "warn") {
			s.reported = true
		}
	}
	if s.playback == nil {
		if m.Type != "hello.ok" {
			return true
		}
		switch m.OutputRate {
		case 16000, 24000, 48000:
			s.playback = newPlaybackQueue(m.OutputRate)
		default:
			// An unusable handshake must not mark the call live on the phone.
			return false
		}
		s.playback.Reset(m.Epoch)
		b.startDownlinkEncoder(s)
		return true
	}
	switch m.Type {
	case "flush":
		s.sendReports(s.playback.Flush(m.Epoch))
		return false
	case "duck":
		s.playback.Duck(m.On)
		return false
	case "output.start":
		s.playback.Start(m.Epoch, m.OutputID)
		return false
	case "output.end":
		s.playback.End(m.Epoch, m.OutputID)
		return false
	}
	return true
}

// downlinkEncoderArgs turns negotiated-rate mono PCM on stdin into Ogg Opus
// on stdout with one page per 20 ms packet, flushed at once. ffmpeg's default
// 1 s pages held back up to a second of speech, including each sentence's tail.
func downlinkEncoderArgs(rate int) []string {
	return []string{
		"-hide_banner", "-loglevel", "error",
		// Without these ffmpeg probes ~5 s of input before encoding anything, so
		// the start of every call was held back and then sent in one burst.
		"-probesize", "32", "-analyzeduration", "0",
		"-f", "s16le", "-ar", strconv.Itoa(rate), "-ac", "1", "-i", "pipe:0",
		"-ar", "48000",
		"-c:a", "libopus", "-b:a", "32k", "-vbr", "off",
		"-frame_duration", "20", "-application", "voip",
		"-flush_packets", "1", "-page_duration", "20000",
		"-f", "ogg", "pipe:1",
	}
}

func (b *Bridge) startDownlinkEncoder(sess *Session) {
	if _, err := exec.LookPath(b.ffmpegBin); err != nil {
		return
	}
	cmd := exec.CommandContext(sess.ctx, b.ffmpegBin, downlinkEncoderArgs(sess.playback.rate)...)
	stdin, err1 := cmd.StdinPipe()
	stdout, err2 := cmd.StdoutPipe()
	if err1 != nil || err2 != nil || cmd.Start() != nil {
		return
	}
	sess.mu.Lock()
	sess.downPCMIn = stdin
	sess.mu.Unlock()

	go func() {
		defer func() { _ = cmd.Wait() }()
		_ = ReadOggOpusPackets(stdout, func(opusPacket []byte) error {
			return sess.WriteOpusFrame(opusPacket, 20*time.Millisecond)
		})
	}()
	go runDownlinkPacer(sess.ctx, sess, stdin)
}

// runDownlinkPacer feeds the encoder one 20 ms frame at a time on the wall
// clock: queued speech when there is some, silence otherwise. Sending TTS as
// fast as it arrives overflowed the phone's jitter buffer, which then dropped
// or sped up audio. Continuous frames also keep RTP timestamps in step with
// real time across pauses.
func runDownlinkPacer(ctx context.Context, sess *Session, w io.Writer) {
	const frame = 20 * time.Millisecond
	samples := make([]int16, sess.playback.rate/50)
	buf := make([]byte, len(samples)*2)
	timer := time.NewTimer(0)
	defer timer.Stop()
	next := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		sess.sendReports(sess.playback.Render(samples))
		for i, v := range samples {
			binary.LittleEndian.PutUint16(buf[i*2:], uint16(v))
		}
		if _, err := w.Write(buf); err != nil {
			return
		}
		next = next.Add(frame)
		wait := time.Until(next)
		if wait < -5*frame { // stalled (e.g. machine asleep): resync instead of bursting to catch up
			next = time.Now()
			wait = 0
		}
		timer.Reset(max(wait, 0))
	}
}

// uplinkDecoderArgs turns the phone's Opus (wrapped in Ogg) into the 16 kHz
// PCM pa-voice listens to.
var uplinkDecoderArgs = []string{
	"-hide_banner", "-loglevel", "error",
	"-probesize", "32", "-analyzeduration", "0",
	"-f", "ogg", "-i", "pipe:0",
	"-f", "s16le", "-ar", "16000", "-ac", "1", "pipe:1",
}

func (b *Bridge) pumpUplinkOpus(ctx context.Context, sess *Session, remote *webrtc.TrackRemote) {
	var oggWriter *OggOpusWriter
	if _, err := exec.LookPath(b.ffmpegBin); err == nil {
		cmd := exec.CommandContext(ctx, b.ffmpegBin, uplinkDecoderArgs...)
		stdin, err1 := cmd.StdinPipe()
		stdout, err2 := cmd.StdoutPipe()
		if err1 == nil && err2 == nil && cmd.Start() == nil {
			if ow, err := NewOggOpusWriter(stdin, 0x50415631, 1, 48000); err == nil {
				oggWriter = ow
				sess.mu.Lock()
				sess.upOggIn = stdin
				sess.upOgg = ow
				sess.mu.Unlock()
				go func() {
					defer func() { _ = cmd.Wait() }()
					chunk := make([]byte, 640) // 20ms @ 16kHz mono s16le
					for {
						n, err := io.ReadFull(stdout, chunk)
						if n > 0 && n%2 == 0 {
							sess.sendUpstream(websocket.BinaryMessage, EncodeUplinkFrame(chunk[:n]))
						}
						if err != nil {
							return
						}
					}
				}()
			}
		}
	}

	for {
		pkt, _, err := remote.ReadRTP()
		if err != nil {
			return
		}
		sess.mu.Lock()
		sess.uplinkPkts++
		sess.mu.Unlock()
		if oggWriter != nil && len(pkt.Payload) > 0 {
			_ = oggWriter.WritePacket(pkt.Payload, 960)
		}
	}
}

// Hangup is sent over both the control channel and rtc.close. Flush it once
// before tearing down the socket so pa-voice needn't wait out its detach grace.
func (sess *Session) Hangup() {
	sess.hangup.Do(func() {
		sess.mu.Lock()
		box, closed := sess.outbox, sess.closed
		sess.mu.Unlock()
		if closed || box == nil {
			return
		}
		written := make(chan struct{})
		timeout := time.NewTimer(250 * time.Millisecond)
		defer timeout.Stop()
		select {
		case box <- upstreamMsg{websocket.TextMessage, []byte(`{"type":"hangup"}`), written}:
		case <-sess.ctx.Done():
			return
		case <-timeout.C:
			return
		}
		select {
		case <-written:
		case <-sess.ctx.Done():
		case <-timeout.C:
		}
	})
}

// HandleControl forwards a JSON control event from mobile/web DataChannel to pa-voice upstream.
func (sess *Session) HandleControl(raw []byte) error {
	var evt ControlEvent
	if err := json.Unmarshal(raw, &evt); err != nil {
		return err
	}
	if evt.Type == "hangup" {
		sess.Hangup()
		return nil
	}
	if evt.ResumeToken != "" {
		sess.mu.Lock()
		sess.ResumeToken = evt.ResumeToken
		sess.mu.Unlock()
	}
	sess.sendUpstream(websocket.TextMessage, append([]byte(nil), raw...))
	return nil
}

// GetSession returns an active voice session by ID.
func (b *Bridge) GetSession(sessionID string) *Session {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.sessions[sessionID]
}

// Close releases only this peer. A late reader from an old connection cannot
// tear down a replacement that happens to reuse the same session ID.
func (b *Bridge) Close(sess *Session) {
	b.mu.Lock()
	if b.sessions[sess.SessionID] == sess {
		delete(b.sessions, sess.SessionID)
	}
	b.mu.Unlock()
	sess.mu.Lock()
	if sess.closed {
		sess.mu.Unlock()
		return
	}
	sess.closed = true
	up := sess.upstream
	sess.upstream = nil
	downIn := sess.downPCMIn
	sess.downPCMIn = nil
	upIn := sess.upOggIn
	sess.upOggIn = nil
	cancel := sess.cancel
	sess.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if downIn != nil {
		_ = downIn.Close()
	}
	if upIn != nil {
		_ = upIn.Close()
	}
	if up != nil {
		_ = up.Close()
	}
}

// CloseByDevice tears down all active voice sessions owned by deviceID (called on revoke/disconnect).
func (b *Bridge) CloseByDevice(deviceID string) int {
	b.mu.RLock()
	var targets []*Session
	for _, sess := range b.sessions {
		if sess.DeviceID == deviceID {
			targets = append(targets, sess)
		}
	}
	b.mu.RUnlock()
	for _, sess := range targets {
		b.Close(sess)
	}
	return len(targets)
}

// ActiveCount returns the number of active voice sessions.
func (b *Bridge) ActiveCount() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.sessions)
}
