package edge

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/Tobi1chi/pa-remote/sidecar/internal/browser"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/control"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/hub"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/identity"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/ipc"
	panoise "github.com/Tobi1chi/pa-remote/sidecar/internal/noise"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/relay"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/voice"
	"sync/atomic"
)

// Config configures the Go pa-remote edge sidecar.
type Config struct {
	StateDir           string
	DSHUpstream        string // e.g. "http://127.0.0.1:8765"
	VoiceUpstreamWS    string // e.g. "ws://127.0.0.1:8787/ws"
	BrowserDisplay     string // e.g. ":97"
	BrowserWidth       int    // default 1440
	BrowserHeight      int    // default 900
	BrowserFPS         int    // default 20
	BrowserCDPPort     int    // default 47831
	BrowserTestPattern bool   // optional lavfi testsrc fallback for headless verification
	LanListenAddr      string // e.g. ":8790" (empty disables LAN listener)
	PlainLAN           bool   // optional plain HTTP LAN mode for local dev/testing (default false = pinned TLS)
	IPCSocketPath      string
	IPCToken           string
	RelayURL           string // e.g. "https://pa-relay.example.com"
	RelayAccessToken   string
}

type handshakeClientMeta struct {
	DeviceID string `json:"deviceId"`
	Client   string `json:"client"`
}

type handshakeHostMeta struct {
	OK      bool   `json:"ok"`
	HostFP  string `json:"hostFp"`
	Version int    `json:"v"`
}

// The first authenticated path owns the logical session. Subsequent transports
// attach to this owner without reopening upstream WebSockets or media peers.
type peerSession struct {
	id        string
	deviceID  string
	noise     *panoise.Session
	proxy     *control.Proxy
	sendRaw   func(ciphertext []byte) error
	sendLocal func(ciphertext []byte) error
	upgrade   atomic.Pointer[irohBridge]
	revokeAck chan struct{}
	closeFn   func()

	mu       sync.Mutex
	media    map[string]*mediaStream
	sendMu   sync.Mutex
	parent   atomic.Pointer[peerSession]
	input    sync.Mutex
	active   *peerSession
	previous *peerSession
	wire     hub.Session
	expiry   *time.Timer
	offline  atomic.Bool
	dead     atomic.Bool
	path     string
}

// Only the active Iroh peer with a subscribed MoQ stream may write.
func (ps *peerSession) videoActive() bool {
	ps.sendMu.Lock()
	defer ps.sendMu.Unlock()
	b := ps.upgrade.Load()
	return b != nil && ps.active == b.peer && b.videoPath != "" && !ps.dead.Load() && ps.revokeAck == nil
}

func (ps *peerSession) sendEnvelope(env control.Envelope) error {
	ps.sendMu.Lock()
	defer ps.sendMu.Unlock()
	if ps.dead.Load() || ps.revokeAck != nil {
		return net.ErrClosed
	}
	if ps.wire.ID != "" {
		var write hub.Send
		if ps.active != nil {
			write = ps.active.write
		}
		before := ps.wire.Tx
		if err := ps.wire.Send(env, write); err != nil {
			if before == ps.wire.Tx {
				return err
			}
			// Already queued. Keep the upstream WS alive for replay.
			if ps.active != nil && ps.active.closeFn != nil {
				go ps.active.closeFn()
			}
		}
		return nil
	}
	plain, err := json.Marshal(env)
	if err != nil {
		return err
	}
	ps.wire.Count(ps.path, hub.Kind(env), "tx", len(plain))
	return ps.write(plain)
}

func (ps *peerSession) closeAll() {
	if ps.dead.Swap(true) {
		return
	}
	ps.sendMu.Lock()
	if ps.expiry != nil {
		ps.expiry.Stop()
	}
	if bridge := ps.upgrade.Swap(nil); bridge != nil {
		bridge.stop()
	}
	route := ps.active
	prev := ps.previous
	ps.previous = nil
	ps.active = nil
	ps.sendMu.Unlock()
	if prev != nil && prev != ps && prev.closeFn != nil {
		go prev.closeFn()
	}
	if route != nil && route != ps && route.closeFn != nil {
		route.closeFn()
	}
	ps.mu.Lock()
	streams := ps.media
	ps.media = nil
	ps.mu.Unlock()
	for _, m := range streams {
		m.close()
	}
	ps.proxy.Close()
	if ps.closeFn != nil {
		ps.closeFn()
	}
}

// Server is the star-topology hub (edge_sidecar) connecting LAN, Relay, Iroh media, Control, Browser, Voice, and IPC.
type Server struct {
	probes     sync.Map
	cfg        Config
	id         *identity.Identity
	pairedKeys *identity.PairedKeyStore
	ipcSrv     *ipc.Server
	browser    *browser.Manager
	voice      *voice.Bridge
	relay      *relay.Client

	lanListener net.Listener
	lanHTTP     *http.Server
	lanPort     int

	mu            sync.RWMutex
	sessions      map[string]*peerSession // Noise IK sessions
	revokedEvents []string
}

// New creates and initializes the edge Server with persistent host identity.
func New(cfg Config) (*Server, error) {
	if cfg.StateDir == "" {
		return nil, errors.New("StateDir is required")
	}
	if cfg.DSHUpstream == "" {
		cfg.DSHUpstream = "http://127.0.0.1:8765"
	}
	if cfg.BrowserDisplay == "" {
		cfg.BrowserDisplay = ":97"
	}
	if cfg.BrowserWidth <= 0 {
		cfg.BrowserWidth = 1440
	}
	if cfg.BrowserHeight <= 0 {
		cfg.BrowserHeight = 900
	}
	if cfg.BrowserFPS <= 0 {
		cfg.BrowserFPS = 20
	}
	if cfg.BrowserCDPPort <= 0 {
		cfg.BrowserCDPPort = 47831
	}

	id, err := identity.LoadOrCreate(cfg.StateDir)
	if err != nil {
		return nil, fmt.Errorf("load identity: %w", err)
	}

	s := &Server{
		cfg:        cfg,
		id:         id,
		pairedKeys: identity.LoadPairedKeys(cfg.StateDir),
		sessions:   make(map[string]*peerSession),
		voice:      voice.NewBridge(cfg.VoiceUpstreamWS),
	}
	cdpSink := browser.NewCDPInputSink(cfg.BrowserCDPPort)
	s.browser = browser.NewManager(func(l browser.Lease, reason string) {
		s.mu.Lock()
		s.revokedEvents = append(s.revokedEvents, fmt.Sprintf("%s:%s:%s", l.TaskID, l.DeviceID, reason))
		s.mu.Unlock()
	}, cdpSink.Dispatch)

	if cfg.RelayURL != "" {
		s.relay = relay.NewClient(cfg.RelayURL, id.RoomID(), cfg.RelayAccessToken, s.handleRelayBlob, s.handleRelayPeerClosed)
	}
	if cfg.IPCSocketPath != "" {
		s.ipcSrv = ipc.NewServer(cfg.IPCSocketPath, cfg.IPCToken)
		s.registerIPCHandlers()
	}
	return s, nil
}

// Identity returns the host cryptographic identity.
func (s *Server) Identity() *identity.Identity { return s.id }

// PairedKeys returns the persistent Noise static key store bound via QR pairing.
func (s *Server) PairedKeys() *identity.PairedKeyStore { return s.pairedKeys }

// BrowserManager returns the browser lease manager.
func (s *Server) BrowserManager() *browser.Manager { return s.browser }

// VoiceBridge returns the voice call bridge.
func (s *Server) VoiceBridge() *voice.Bridge { return s.voice }

// LanPort returns the bound LAN listener TCP port (0 if disabled).
func (s *Server) LanPort() int { return s.lanPort }

// Start launches IPC, LAN listener, and outbound zero-knowledge Relay client.
func (s *Server) Start(ctx context.Context) error {
	if s.ipcSrv != nil {
		if err := s.ipcSrv.Start(ctx); err != nil {
			return fmt.Errorf("start ipc: %w", err)
		}
	}
	if s.cfg.LanListenAddr != "" {
		if err := s.startLAN(ctx); err != nil {
			return fmt.Errorf("start lan: %w", err)
		}
	}
	if s.relay != nil {
		go s.relay.Run(ctx)
	}
	return nil
}

// Close shuts down LAN HTTP, IPC, Iroh media sessions, and all active peer sessions.
func (s *Server) Close() {
	s.mu.Lock()
	all := s.sessions
	s.sessions = make(map[string]*peerSession)

	s.mu.Unlock()

	for _, ps := range all {
		s.browser.RevokeByDevice(ps.deviceID, "server-shutdown")
		s.voice.CloseByDevice(ps.deviceID)
		ps.closeAll()
	}
	if s.lanHTTP != nil {
		_ = s.lanHTTP.Close()
	}
	if s.ipcSrv != nil {
		_ = s.ipcSrv.Close()
	}
}

// Status returns a structured snapshot for DSH plugin / desktop UI.
func (s *Server) Status() map[string]any {
	s.mu.RLock()
	activeSessions := 0
	var routes []map[string]any
	devices := make([]string, 0, len(s.sessions))
	for _, ps := range s.sessions {
		if ps.parent.Load() != nil {
			continue
		}
		snapshot := ps.snapshot()
		snapshot["media"] = ps.mediaRoutes()
		routes = append(routes, snapshot)
		if ps.offline.Load() {
			continue
		}
		activeSessions++
		if ps.deviceID != "" {
			devices = append(devices, ps.deviceID)
		}
	}

	s.mu.RUnlock()

	scheme := "https"
	if s.cfg.PlainLAN {
		scheme = "http"
	}
	lanURLs := make([]string, 0)
	if s.lanPort > 0 {
		for _, ip := range identity.DetectLanIPs() {
			lanURLs = append(lanURLs, fmt.Sprintf("%s://%s:%d", scheme, ip, s.lanPort))
		}
		if len(lanURLs) == 0 {
			lanURLs = append(lanURLs, fmt.Sprintf("%s://127.0.0.1:%d", scheme, s.lanPort))
		}
	}
	relayConnected := false
	if s.relay != nil {
		relayConnected = s.relay.Connected()
	}
	return map[string]any{
		"publicKey":       s.id.PublicKeyBase64(),
		"fingerprint":     s.id.Fingerprint(),
		"certFingerprint": s.id.CertFingerprint,
		"roomId":          s.id.RoomID(),
		"lanPort":         s.lanPort,
		"lanScheme":       scheme,
		"lanUrls":         lanURLs,
		"relayUrl":        s.cfg.RelayURL,
		"relayConnected":  relayConnected,
		"activeSessions":  activeSessions, "hub": routes,
		"onlineDevices": devices,
		"activeLeases":  s.browser.ActiveLeases(),
		"activeVoice":   s.voice.ActiveCount(),
	}
}

// RevokeDevice immediately tears down control sessions, Iroh media streams, browser leases, and voice calls for deviceID (GT-02/GT-04).
func (s *Server) RevokeDevice(deviceID string) int {
	if deviceID == "" {
		return 0
	}
	_ = s.pairedKeys.Delete(deviceID)
	s.voice.CloseByDevice(deviceID)

	s.mu.Lock()
	var targets []*peerSession
	for id, ps := range s.sessions {
		if ps.deviceID == deviceID {
			if ps.parent.Load() == nil {
				targets = append(targets, ps)
			}
			delete(s.sessions, id)
		}
	}
	s.mu.Unlock()

	s.browser.RevokeByDevice(deviceID, "device-revoked")
	for _, ps := range targets {
		ps.revoke()
	}
	return len(targets)
}

func (s *Server) registerIPCHandlers() {
	s.ipcSrv.Handle("status", func(_ context.Context, _ json.RawMessage) (any, error) {
		return s.Status(), nil
	})
	s.ipcSrv.Handle("device.revoke", func(_ context.Context, params json.RawMessage) (any, error) {
		var p struct {
			DeviceID string `json:"deviceId"`
		}
		if err := json.Unmarshal(params, &p); err != nil || p.DeviceID == "" {
			return nil, ipc.ErrBadParams
		}
		kicked := s.RevokeDevice(p.DeviceID)
		return map[string]any{"kicked": kicked}, nil
	})
	s.ipcSrv.Handle("browser.lease.grant", func(_ context.Context, params json.RawMessage) (any, error) {
		var p struct {
			browser.Lease
			NoiseSessionID string `json:"noiseSessionId"`
		}
		if err := json.Unmarshal(params, &p); err != nil {
			return nil, ipc.ErrBadParams
		}
		if p.NoiseSessionID != "" {
			// Serialize grant with removal of the Noise session and its browser peer.
			s.mu.RLock()
			defer s.mu.RUnlock()
			ps := s.sessions[p.NoiseSessionID]
			if ps == nil || ps.offline.Load() || ps.deviceID != p.DeviceID {
				return map[string]any{"granted": false}, nil
			}
			ps.mu.Lock()
			defer ps.mu.Unlock()
			var screen *mediaStream
			for _, m := range ps.media {
				if m.kind == "browser" && m.taskID == p.TaskID && m.windowID == p.WindowID {
					screen = m
					break
				}
			}
			if screen == nil || !ps.videoActive() {
				return map[string]any{"granted": false}, nil
			}
			if err := s.browser.GrantLease(p.Lease); err != nil {
				return nil, err
			}
			screen.leaseToken = p.LeaseToken
			return map[string]any{"granted": true, "lease": p.Lease}, nil
		}
		if err := s.browser.GrantLease(p.Lease); err != nil {
			return nil, err
		}
		return map[string]any{"granted": true, "lease": p.Lease}, nil
	})
	s.ipcSrv.Handle("browser.lease.revoke", func(_ context.Context, params json.RawMessage) (any, error) {
		var p struct {
			LeaseToken string `json:"leaseToken"`
			TaskID     string `json:"taskId"`
			Reason     string `json:"reason"`
		}
		if err := json.Unmarshal(params, &p); err != nil {
			return nil, ipc.ErrBadParams
		}
		revoked := s.browser.RevokeLease(p.LeaseToken, p.TaskID, p.Reason)
		return map[string]any{"revoked": revoked}, nil
	})
	s.ipcSrv.Handle("browser.lease.status", func(_ context.Context, params json.RawMessage) (any, error) {
		var p struct {
			NoiseSessionID string `json:"noiseSessionId"`
			DeviceID       string `json:"deviceId"`
		}
		if len(params) != 0 && json.Unmarshal(params, &p) != nil {
			return nil, ipc.ErrBadParams
		}
		s.mu.RLock()
		ps := s.sessions[p.NoiseSessionID]
		alive := ps != nil && !ps.offline.Load() && ps.deviceID == p.DeviceID
		s.mu.RUnlock()
		return map[string]any{"leases": s.browser.ActiveLeases(), "sessionAlive": alive}, nil
	})

	s.ipcSrv.Handle("hub.probe", s.probe)
}

func (s *Server) startLAN(ctx context.Context) error {
	upURL, err := url.Parse(s.cfg.DSHUpstream)
	if err != nil {
		return err
	}
	reverseProxy := httputil.NewSingleHostReverseProxy(upURL)
	upgrader := websocket.Upgrader{
		CheckOrigin: func(*http.Request) bool { return true },
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/pa-remote/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("content-type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":          true,
			"publicKey":   s.id.PublicKeyBase64(),
			"fingerprint": s.id.Fingerprint(),
			"roomId":      s.id.RoomID(),
		})
	})

	// Primary L0 LAN Noise IK encrypted WebSocket endpoint.
	mux.HandleFunc("/pa-remote/noise", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		s.serveNoiseWebSocket(ctx, conn)
	})

	// Direct LAN /pa-app/* proxy (works over pinned-TLS HTTPS LAN for seamless pa-app v1 compatibility).
	mux.HandleFunc("/pa-app/", func(w http.ResponseWriter, r *http.Request) {
		reverseProxy.ServeHTTP(w, r)
	})

	ln, err := net.Listen("tcp", s.cfg.LanListenAddr)
	if err != nil {
		return err
	}
	s.lanPort = ln.Addr().(*net.TCPAddr).Port
	if !s.cfg.PlainLAN {
		ln = tls.NewListener(ln, &tls.Config{
			Certificates: []tls.Certificate{s.id.TLSCert},
			MinVersion:   tls.VersionTLS13,
		})
	}
	s.lanListener = ln
	s.lanHTTP = &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	go func() {
		<-ctx.Done()
		_ = s.lanHTTP.Close()
	}()
	go func() {
		_ = s.lanHTTP.Serve(ln)
	}()
	return nil
}

func (s *Server) serveNoiseWebSocket(ctx context.Context, conn *websocket.Conn) {
	defer conn.Close()
	var writeMu sync.Mutex
	sendBin := func(b []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return conn.WriteMessage(websocket.BinaryMessage, b)
	}

	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	msgType, msg1, err := conn.ReadMessage()
	if err != nil || msgType != websocket.BinaryMessage {
		return
	}
	_ = conn.SetReadDeadline(time.Time{})

	respPayload, _ := json.Marshal(handshakeHostMeta{OK: true, HostFP: s.id.Fingerprint(), Version: 1})
	msg2, clientPayload, noiseSess, err := panoise.ResponderHandshake(s.id.PrivateKey, s.id.PublicKey, msg1, respPayload)
	if err != nil {
		return
	}
	if err := sendBin(msg2); err != nil {
		return
	}

	var meta handshakeClientMeta
	_ = json.Unmarshal(clientPayload, &meta)
	sessionID := fmt.Sprintf("lan-%d-%s", time.Now().UnixNano(), noiseSess.PeerStaticBase64()[:8])

	ps := &peerSession{
		id:       sessionID,
		path:     "lan",
		deviceID: meta.DeviceID,
		noise:    noiseSess,
		proxy:    control.NewProxy(s.cfg.DSHUpstream),
		sendRaw:  sendBin,
		closeFn:  func() { _ = conn.Close() },
		media:    make(map[string]*mediaStream),
	}
	s.mu.Lock()
	s.sessions[sessionID] = ps
	s.mu.Unlock()

	defer s.lost(ps)

	for {
		mt, ct, err := conn.ReadMessage()
		if err != nil || mt != websocket.BinaryMessage {
			return
		}
		if err := s.dispatchEncryptedFrame(ctx, ps, ct); err != nil {
			return
		}
	}
}

func (s *Server) handleRelayBlob(peerID string, blob []byte) {
	ctx := context.Background()
	s.mu.RLock()
	ps := s.sessions["relay-"+peerID]
	s.mu.RUnlock()

	if ps == nil {
		// First blob from this relay peer MUST be Noise IK msg1.
		respPayload, _ := json.Marshal(handshakeHostMeta{OK: true, HostFP: s.id.Fingerprint(), Version: 1})
		msg2, clientPayload, noiseSess, err := panoise.ResponderHandshake(s.id.PrivateKey, s.id.PublicKey, blob, respPayload)
		if err != nil {
			return
		}
		if err := s.relay.SendBlob(peerID, msg2); err != nil {
			return
		}
		var meta handshakeClientMeta
		_ = json.Unmarshal(clientPayload, &meta)
		sessionID := "relay-" + peerID
		ps = &peerSession{
			id:       sessionID,
			path:     "relay",
			deviceID: meta.DeviceID,
			noise:    noiseSess,
			proxy:    control.NewProxy(s.cfg.DSHUpstream),
			sendRaw:  func(ct []byte) error { return s.relay.SendBlob(peerID, ct) },
			media:    make(map[string]*mediaStream),
		}
		s.mu.Lock()
		s.sessions[sessionID] = ps
		s.mu.Unlock()
		return
	}

	if err := s.dispatchEncryptedFrame(ctx, ps, blob); err != nil {
		s.handleRelayPeerClosed(peerID)
	}
}

func (s *Server) handleRelayPeerClosed(peerID string) {
	sessionID := "relay-" + peerID
	s.mu.RLock()
	ps := s.sessions[sessionID]
	s.mu.RUnlock()
	if ps != nil {
		s.lost(ps)
	}
}

func (s *Server) dispatchEncryptedFrame(ctx context.Context, ps *peerSession, ciphertext []byte) error {
	plain, err := ps.noise.Decrypt(ciphertext)
	if err != nil {
		return err
	}
	return s.acceptPacket(ctx, ps, plain)
}
func (s *Server) dispatchBusiness(ctx context.Context, ps *peerSession, env control.Envelope) error {
	isPairReq := env.Type == "http.req" && strings.EqualFold(env.Method, http.MethodPost) && env.Path == "/pa-app/pair"
	verified := s.pairedKeys.Verify(ps.deviceID, ps.noise.PeerStaticBase64())
	if strings.HasPrefix(ps.id, "relay-") {
		pinned, ok := s.pairedKeys.PinnedKey(ps.deviceID)
		verified = ok && pinned == ps.noise.PeerStaticBase64()
	}
	if !isPairReq && !verified {
		if env.Type == "ws.open" && env.Path == "/pa-app/ws" {
			_ = ps.sendEnvelope(control.Envelope{Type: "device.revoked", Code: 4401})
		}
		return errors.New("client static key mismatch for paired device")
	}

	switch env.Type {
	case "ping":
		_ = ps.sendEnvelope(control.Envelope{Type: "pong", TS: env.TS})
	case "http.req":
		if isPairReq {
			go ps.proxy.HandleHTTP(ctx, ps.deviceID, ps.id, env, func(res control.Envelope) error {
				if res.Type == "http.res" && res.Status == http.StatusOK && ps.deviceID != "" {
					_ = s.pairedKeys.Pin(ps.deviceID, ps.noise.PeerStaticBase64())
				}
				return ps.sendEnvelope(res)
			})
		} else {
			go ps.proxy.HandleHTTP(ctx, ps.deviceID, ps.id, env, ps.sendEnvelope)
		}
	case "ws.open":
		go ps.proxy.OpenWS(ctx, ps.deviceID, env, ps.sendEnvelope)
	case "ws.text", "ws.bin", "ws.close":
		ps.proxy.ForwardWS(env)
	case "media.open", "media.close", "media.input", "media.control", "media.pong", "media.probe":
		return s.handleMedia(ps, env)
	}
	return nil
}
