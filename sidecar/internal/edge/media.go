package edge

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tobi1chi/pa-remote/sidecar/internal/browser"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/control"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/voice"
	"github.com/google/uuid"
)

// Control follows the logical session, while audio and video are never replayed.
type mediaStream struct {
	id, kind, taskID, windowID string
	leaseToken                 string // only mutated under p.mu while the stream is registered
	call                       *voice.Session
	cancel                     context.CancelFunc
	once                       sync.Once
}

func (m *mediaStream) close() { m.once.Do(m.cancel) }
func (m *mediaStream) transport() string {
	if m.kind == "browser" {
		return "MoQ · H.264"
	}
	return "Datagram · Opus"
}

func (p *peerSession) mediaSend(kind byte, data []byte) error {
	b := p.upgrade.Load()
	if b == nil || p.dead.Load() {
		return nil
	}
	p.sendMu.Lock()
	defer p.sendMu.Unlock()
	if p.active != b.peer || b.peer.parent.Load() != p || p.revokeAck != nil || p.upgrade.Load() != b {
		return nil
	}
	if len(b.out) > 12 {
		return nil
	}
	if err := b.put(kind, data); err == nil {
		path := p.wire.Path
		name := "voice"
		if kind == irohVideo {
			name = "browser"
			path = b.videoPath
			if path == "" {
				return nil
			}
		}
		p.wire.Count(path, name, "tx", len(data))
	}
	return nil
}
func (p *peerSession) voicePacket(b *irohBridge, data []byte) {
	if len(data) < 7 || int(data[0])+5 >= len(data) || len(data) > 1500 {
		return
	}
	end := 1 + int(data[0])
	id := string(data[1:end])
	p.mu.Lock()
	m := p.media[id]
	p.mu.Unlock()
	if m == nil || m.call == nil {
		return
	}
	p.sendMu.Lock()
	defer p.sendMu.Unlock()
	if p.active != b.peer || b.peer.parent.Load() != p || p.upgrade.Load() != b || p.revokeAck != nil {
		return
	}
	seq := binary.BigEndian.Uint32(data[end:])
	if id == b.lastVoice && seq <= b.lastSeq {
		return
	}
	b.lastVoice = id
	b.lastSeq = seq
	p.wire.Count(p.wire.Path, "voice", "rx", len(data))
	m.call.ReceiveOpus(data[end+4:])
}

func (s *Server) closeMedia(p *peerSession, m *mediaStream, reason string) {
	p.mu.Lock()
	if p.media[m.id] != m {
		p.mu.Unlock()
		return
	}
	delete(p.media, m.id)
	p.mu.Unlock()
	m.close()
	_ = p.sendEnvelope(control.Envelope{Type: "media.close", SessionID: m.id, Reason: reason})
}

func (s *Server) openMedia(p *peerSession, e control.Envelope) error {
	id := e.SessionID
	reject := func(reason string) error {
		return p.sendEnvelope(control.Envelope{Type: "media.close", SessionID: id, Reason: reason})
	}
	if id == "" || len(id) > 96 || !s.bound(p) {
		return reject("unauthorized")
	}
	if e.Kind == "voice" && strings.TrimSpace(e.VoiceTicket) == "" {
		return reject("ticket-required")
	}
	if e.Kind != "voice" && e.Kind != "browser" {
		return reject("unsupported")
	}
	if e.Kind == "browser" && (e.TaskID == "" || e.WindowID == "") {
		return reject("missing-target")
	}
	p.mu.Lock()
	if p.media == nil {
		p.mu.Unlock()
		return net.ErrClosed
	}
	for _, other := range p.media {
		if other.id == id {
			p.mu.Unlock()
			return nil
		}
		if other.kind == e.Kind {
			p.mu.Unlock()
			return reject("busy")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &mediaStream{id: id, kind: e.Kind, taskID: e.TaskID, windowID: e.WindowID}
	prefix := append([]byte{byte(len(id))}, id...)
	if e.Kind == "voice" {
		var seq atomic.Uint32
		vs, err := s.voice.Open(ctx, id, p.deviceID, e.ResumeToken, e.VoiceTicket, func(packet []byte) error {
			data := make([]byte, len(prefix)+4+len(packet))
			copy(data, prefix)
			binary.BigEndian.PutUint32(data[len(prefix):], seq.Add(1))
			copy(data[len(prefix)+4:], packet)
			return p.mediaSend(irohVoice, data)
		})
		if err != nil {
			p.mu.Unlock()
			cancel()
			return reject("busy")
		}
		m.call = vs
		m.cancel = func() { cancel(); s.voice.Close(vs) }
	} else {
		m.cancel = func() {
			cancel()
			if m.leaseToken != "" {
				s.browser.RevokeLease(m.leaseToken, "", "browser-closed")
			}
		}
	}
	p.media[id] = m
	p.mu.Unlock()
	opened := control.Envelope{Type: "media.opened", Kind: e.Kind, SessionID: id}
	if m.call != nil {
		if err := p.sendEnvelope(opened); err != nil {
			s.closeMedia(p, m, "transport")
			return err
		}
		go func() {
			s.voice.Run(m.call, func(text string) error {
				return p.sendEnvelope(control.Envelope{Type: "media.event", SessionID: id, Data: text})
			})
			s.closeMedia(p, m, "ended")
		}()
		return nil
	}
	cfg := browser.StreamConfig{Display: s.cfg.BrowserDisplay, Width: s.cfg.BrowserWidth, Height: s.cfg.BrowserHeight, FPS: s.cfg.BrowserFPS, TestPattern: s.cfg.BrowserTestPattern}
	dims, _ := json.Marshal(map[string]int{"width": cfg.Width, "height": cfg.Height, "fps": cfg.FPS})
	opened.Data = string(dims)
	if err := p.sendEnvelope(opened); err != nil {
		s.closeMedia(p, m, "transport")
		return err
	}
	go func() {
		err := browser.StreamH264(ctx, cfg, func(frame []byte, key bool) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			body := make([]byte, 1+len(prefix)+len(frame))
			if key {
				body[0] = 1
			}
			copy(body[1:], prefix)
			copy(body[1+len(prefix):], frame)
			return p.mediaSend(irohVideo, body)
		})
		if err != nil && ctx.Err() == nil {
			s.closeMedia(p, m, "capture-unavailable")
		}
	}()
	return nil
}

type probeWait struct {
	peer *peerSession
	done chan struct{}
}

func (s *Server) probe(ctx context.Context, _ json.RawMessage) (any, error) {
	s.mu.RLock()
	var p *peerSession
	for _, v := range s.sessions {
		if v.parent.Load() != nil || v.offline.Load() {
			continue
		}
		v.sendMu.Lock()
		ready := strings.HasPrefix(v.wire.Path, "iroh-")
		v.sendMu.Unlock()
		if ready {
			p = v
			break
		}
	}
	s.mu.RUnlock()
	if p == nil {
		return nil, errors.New("no active Iroh device")
	}
	id := uuid.NewString()
	waiter := &probeWait{p, make(chan struct{}, 1)}
	s.probes.Store(id, waiter)
	defer s.probes.Delete(id)
	start := time.Now()
	if err := p.sendEnvelope(control.Envelope{Type: "media.probe", ID: id}); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(4 * time.Second):
		return nil, errors.New("probe timeout")
	case <-waiter.done:
		p.sendMu.Lock()
		defer p.sendMu.Unlock()
		return map[string]any{"path": p.wire.Path, "rttMs": time.Since(start).Milliseconds()}, nil
	}
}
func (s *Server) handleMedia(p *peerSession, e control.Envelope) error {
	switch e.Type {
	case "media.probe":
		return p.sendEnvelope(control.Envelope{Type: "media.pong", ID: e.ID})
	case "media.pong":
		if raw, ok := s.probes.Load(e.ID); ok {
			w := raw.(*probeWait)
			if w.peer == p {
				select {
				case w.done <- struct{}{}:
				default:
				}
			}
		}
		return nil
	case "media.open":
		return s.openMedia(p, e)
	}
	p.mu.Lock()
	m := p.media[e.SessionID]
	var token string
	if m != nil {
		token = m.leaseToken
	}
	p.mu.Unlock()
	if m == nil {
		return nil
	}
	switch e.Type {
	case "media.close":
		if m.call != nil {
			m.call.Hangup()
		}
		s.closeMedia(p, m, "closed")
	case "media.control":
		if m.call != nil {
			_ = m.call.HandleControl([]byte(e.Data))
		}
	case "media.input":
		var evt browser.InputEvent
		lease, ok := s.browser.CanWrite(p.deviceID, m.taskID, m.windowID)
		if m.kind != "browser" || token == "" || token != e.LeaseToken || !p.videoActive() || !ok || lease.LeaseToken != e.LeaseToken || json.Unmarshal([]byte(e.Data), &evt) != nil || s.browser.HandleInput(p.deviceID, m.taskID, m.windowID, evt) != nil {
			return p.sendEnvelope(control.Envelope{Type: "media.denied", SessionID: m.id, Reason: "read-only"})
		}
	}
	return nil
}
func (s *Server) endBrowser(p *peerSession, reason string) {
	p.mu.Lock()
	var browser *mediaStream
	for _, m := range p.media {
		if m.kind == "browser" {
			browser = m
			break
		}
	}
	p.mu.Unlock()
	if browser != nil {
		s.closeMedia(p, browser, reason)
	}
}
