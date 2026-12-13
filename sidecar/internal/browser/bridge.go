package browser

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os/exec"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
)

var (
	ErrReadOnly      = errors.New("browser view is read-only: no active write lease")
	ErrLeaseConflict = errors.New("browser task is currently taken over by another device")
)

// Lease binds write permission strictly to one (DeviceID, TaskID, WindowID) tuple (GT-04 / GT-06).
type Lease struct {
	LeaseToken string    `json:"leaseToken"`
	DeviceID   string    `json:"deviceId"`
	TaskID     string    `json:"taskId"`
	WindowID   string    `json:"windowId"`
	GrantedAt  time.Time `json:"grantedAt"`
}

// InputEvent is a mobile/web browser interaction sent over an authorized DataChannel.
type InputEvent struct {
	Kind   string  `json:"kind"` // "tap" | "move" | "key" | "text" | "otp" | "scroll"
	X      float64 `json:"x,omitempty"`
	Y      float64 `json:"y,omitempty"`
	DeltaX float64 `json:"dx,omitempty"`
	DeltaY float64 `json:"dy,omitempty"`
	Key    string  `json:"key,omitempty"`
	Text   string  `json:"text,omitempty"`
}

// RevokeCallback is notified immediately when a write lease is revoked (e.g., on disconnect).
type RevokeCallback func(lease Lease, reason string)

// InputSink receives strictly authorized input events for forwarding to pa-browser.
type InputSink func(lease Lease, evt InputEvent) error

// Manager enforces read-only by default and device/task/window write leases.
type Manager struct {
	mu       sync.RWMutex
	leases   map[string]Lease // keyed by taskId
	onRevoke RevokeCallback
	onInput  InputSink
}

func NewManager(onRevoke RevokeCallback, onInput InputSink) *Manager {
	return &Manager{
		leases:   make(map[string]Lease),
		onRevoke: onRevoke,
		onInput:  onInput,
	}
}

// SetInputSink sets or replaces the authorized input sink (e.g. CDPInputSink).
func (m *Manager) SetInputSink(sink InputSink) {
	m.mu.Lock()
	m.onInput = sink
	m.mu.Unlock()
}

// GrantLease activates write control for a specific device/task/window once pa-browser has paused at a step boundary.
func (m *Manager) GrantLease(l Lease) error {
	if l.DeviceID == "" || l.TaskID == "" || l.WindowID == "" || l.LeaseToken == "" {
		return errors.New("lease requires deviceId, taskId, windowId, leaseToken")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.leases[l.TaskID]; ok && existing.DeviceID != l.DeviceID {
		return ErrLeaseConflict
	}
	if l.GrantedAt.IsZero() {
		l.GrantedAt = time.Now().UTC()
	}
	m.leases[l.TaskID] = l
	return nil
}

// RevokeLease explicitly revokes a write lease by token or taskId.
func (m *Manager) RevokeLease(leaseToken, taskID, reason string) bool {
	m.mu.Lock()
	var revoked []Lease
	for k, l := range m.leases {
		if (leaseToken != "" && l.LeaseToken == leaseToken) || (taskID != "" && l.TaskID == taskID) {
			revoked = append(revoked, l)
			delete(m.leases, k)
		}
	}
	cb := m.onRevoke
	m.mu.Unlock()
	if cb != nil {
		for _, l := range revoked {
			cb(l, reason)
		}
	}
	return len(revoked) > 0
}

// RevokeByDevice revokes all write leases held by deviceID (called on ICE/control disconnect or device revoke).
func (m *Manager) RevokeByDevice(deviceID, reason string) int {
	if deviceID == "" {
		return 0
	}
	m.mu.Lock()
	var revoked []Lease
	for k, l := range m.leases {
		if l.DeviceID == deviceID {
			revoked = append(revoked, l)
			delete(m.leases, k)
		}
	}
	cb := m.onRevoke
	m.mu.Unlock()
	if cb != nil {
		for _, l := range revoked {
			cb(l, reason)
		}
	}
	return len(revoked)
}

// ActiveLeases returns a snapshot of all currently held leases.
func (m *Manager) ActiveLeases() []Lease {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Lease, 0, len(m.leases))
	for _, l := range m.leases {
		out = append(out, l)
	}
	return out
}

// CanWrite returns true only if deviceID holds an active lease for (taskID, windowID).
func (m *Manager) CanWrite(deviceID, taskID, windowID string) (Lease, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	l, ok := m.leases[taskID]
	if !ok {
		return Lease{}, false
	}
	if l.DeviceID != deviceID || l.WindowID != windowID {
		return Lease{}, false
	}
	return l, true
}

// HandleInput enforces strict read-only dropping unless an active lease matches (deviceID, taskID, windowID).
func (m *Manager) HandleInput(deviceID, taskID, windowID string, evt InputEvent) error {
	lease, ok := m.CanWrite(deviceID, taskID, windowID)
	if !ok {
		return ErrReadOnly
	}
	m.mu.RLock()
	sink := m.onInput
	m.mu.RUnlock()
	if sink != nil {
		return sink(lease, evt)
	}
	return nil
}

// FilterRFBClientMessage mirrors pa-ui/src/node/rfb.ts read-only filtering:
// drops KeyEvent (4), PointerEvent (5), ClientCutText (6) whenever writable is false.
func FilterRFBClientMessage(msg []byte, writable bool) bool {
	if len(msg) == 0 {
		return false
	}
	if writable {
		return true
	}
	switch msg[0] {
	case 0, 2, 3: // SetPixelFormat, SetEncodings, FramebufferUpdateRequest
		return true
	default:
		return false
	}
}

// AttachRFBTunnel bridges a WebRTC DataChannel to local TigerVNC (rfbAddr) with live GT-04 read-only filtering.
func (m *Manager) AttachRFBTunnel(ctx context.Context, dc *webrtc.DataChannel, rfbAddr, deviceID, taskID, windowID string) {
	if rfbAddr == "" {
		rfbAddr = "127.0.0.1:5997"
	}
	dc.OnOpen(func() {
		conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "tcp", rfbAddr)
		if err != nil {
			_ = dc.Close()
			return
		}
		go func() {
			<-ctx.Done()
			_ = conn.Close()
		}()
		dc.OnClose(func() { _ = conn.Close() })
		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			_, writable := m.CanWrite(deviceID, taskID, windowID)
			if !FilterRFBClientMessage(msg.Data, writable) {
				return
			}
			_, _ = conn.Write(msg.Data)
		})
		go func() {
			defer func() {
				_ = conn.Close()
				_ = dc.Close()
			}()
			buf := make([]byte, 32*1024)
			for {
				n, err := conn.Read(buf)
				if n > 0 {
					if serr := dc.Send(buf[:n]); serr != nil {
						return
					}
				}
				if err != nil {
					return
				}
			}
		}()
	})
}

// StreamConfig configures external zero-CGO ffmpeg Xvfb -> H.264 WebRTC VideoTrack capture.
type StreamConfig struct {
	FFmpegBin   string
	Display     string // e.g. ":97"
	Width       int
	Height      int
	FPS         int
	Bitrate     string // e.g. "1200k"
	TestPattern bool   // optional lavfi testsrc fallback for headless/non-X11 verification
}

// AttachVideoTrack creates and adds an H.264 WebRTC VideoTrack for pa-browser live streaming.
func AttachVideoTrack(pc *webrtc.PeerConnection) (*webrtc.TrackLocalStaticSample, error) {
	track, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeH264, ClockRate: 90000},
		"pa-browser-video",
		"pa-browser",
	)
	if err != nil {
		return nil, err
	}
	if _, err := pc.AddTrack(track); err != nil {
		return nil, err
	}
	return track, nil
}

// StartH264Stream launches a supervised external ffmpeg process (zero CGO) and feeds Annex-B NAL units into videoTrack.
func StartH264Stream(ctx context.Context, cfg StreamConfig, videoTrack *webrtc.TrackLocalStaticSample) error {
	if cfg.FFmpegBin == "" {
		cfg.FFmpegBin = "ffmpeg"
	}
	if cfg.Display == "" {
		cfg.Display = ":97"
	}
	if cfg.Width <= 0 {
		cfg.Width = 1440
	}
	if cfg.Height <= 0 {
		cfg.Height = 900
	}
	if cfg.FPS <= 0 {
		cfg.FPS = 20
	}
	if cfg.Bitrate == "" {
		cfg.Bitrate = "1200k"
	}

	var inputArgs []string
	if cfg.TestPattern {
		inputArgs = []string{
			"-re",
			"-f", "lavfi",
			"-i", fmt.Sprintf("testsrc=size=%dx%d:rate=%d", cfg.Width, cfg.Height, cfg.FPS),
		}
	} else {
		inputArgs = []string{
			"-f", "x11grab",
			"-framerate", fmt.Sprintf("%d", cfg.FPS),
			"-video_size", fmt.Sprintf("%dx%d", cfg.Width, cfg.Height),
			"-i", cfg.Display,
		}
	}

	args := append([]string{"-hide_banner", "-loglevel", "error"}, inputArgs...)
	args = append(args,
		"-c:v", "libx264",
		"-preset", "ultrafast",
		"-tune", "zerolatency",
		"-profile:v", "baseline",
		"-pix_fmt", "yuv420p",
		"-b:v", cfg.Bitrate,
		"-g", fmt.Sprintf("%d", cfg.FPS*2),
		"-f", "h264",
		"pipe:1",
	)

	cmd := exec.CommandContext(ctx, cfg.FFmpegBin, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}

	frameDur := time.Second / time.Duration(cfg.FPS)
	go func() {
		defer func() { _ = cmd.Wait() }()
		_ = pumpAnnexB(ctx, stdout, frameDur, videoTrack)
	}()
	return nil
}

// pumpAnnexB splits an H.264 Annex-B byte stream on 0x00000001 start codes and writes WebRTC samples.
func pumpAnnexB(ctx context.Context, r io.Reader, frameDur time.Duration, track *webrtc.TrackLocalStaticSample) error {
	br := bufio.NewReaderSize(r, 256*1024)
	startCode := []byte{0x00, 0x00, 0x00, 0x01}
	var buf bytes.Buffer
	tmp := make([]byte, 32*1024)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		n, err := br.Read(tmp)
		if n > 0 {
			buf.Write(tmp[:n])
			for {
				data := buf.Bytes()
				first := bytes.Index(data, startCode)
				if first < 0 {
					break
				}
				next := bytes.Index(data[first+4:], startCode)
				if next < 0 {
					break
				}
				nalEnd := first + 4 + next
				nal := append([]byte(nil), data[first:nalEnd]...)
				buf.Next(nalEnd)
				if werr := track.WriteSample(media.Sample{Data: nal, Duration: frameDur}); werr != nil {
					return werr
				}
			}
		}
		if err != nil {
			return err
		}
	}
}
