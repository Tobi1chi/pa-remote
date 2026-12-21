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
	"github.com/pion/webrtc/v4"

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
	VoiceToken         string // optional pa-voice access token
	BrowserDisplay     string // e.g. ":97"
	BrowserWidth       int    // default 1440
	BrowserHeight      int    // default 900
	BrowserFPS         int    // default 20
	BrowserRFBAddr     string // default "127.0.0.1:5997"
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

// RTCOfferRequest describes one WebRTC offer (either over Noise IK from mobile or over IPC from pa-ui web).
type RTCOfferRequest struct {
	SessionID   string `json:"sessionId"`
	DeviceID    string `json:"deviceId"`
	Kind        string `json:"kind"` // "browser" | "voice" | "probe"
	SDP         string `json:"sdp"`
	TaskID      string `json:"taskId,omitempty"`
	WindowID    string `json:"windowId,omitempty"`
	ResumeToken string `json:"resumeToken,omitempty"`
	VoiceTicket string `json:"voiceTicket,omitempty"`
	WaitGather  bool   `json:"waitGather,omitempty"`
}

// RTCOfferResult is returned to web callers over IPC/HTTP.
type RTCOfferResult struct {
	SessionID  string             `json:"sessionId"`
	Kind       string             `json:"kind"`
	SDP        string             `json:"sdp"`
	ICEServers []webrtc.ICEServer `json:"iceServers"`
}

type managedPC struct {
	sessionID string
	deviceID  string
	kind      string
	taskID    string
	windowID  string
	pc        *webrtc.PeerConnection
	voice     *voice.Session
	dataPath  atomic.Pointer[peerSession]
	cancel    context.CancelFunc
}

func (m *managedPC) close() {
	if m.cancel != nil {
		m.cancel()
	}
	if m.pc != nil {
		_ = m.pc.Close()
	}
}

// The first authenticated path owns the logical session. Subsequent transports
// attach to this owner without reopening upstream WebSockets or media peers.
type peerSession struct {
	id       string
	deviceID string
	noise    *panoise.Session
	proxy    *control.Proxy
	sendRaw  func(ciphertext []byte) error
	closeFn  func()

	mu       sync.Mutex
	pcs      map[string]*managedPC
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

// The caller holds ps.mu while checking and granting a lease.
func (ps *peerSession) hasBrowserPeer(taskID, windowID string) bool {
	for _, peer := range ps.pcs {
		if peer.kind != "browser" || peer.taskID != taskID || peer.windowID != windowID {
			continue
		}
		switch peer.pc.ConnectionState() {
		case webrtc.PeerConnectionStateNew, webrtc.PeerConnectionStateConnecting, webrtc.PeerConnectionStateConnected:
			return true
		}
	}
	return false
}

func (ps *peerSession) sendEnvelope(env control.Envelope) error {
	ps.sendMu.Lock()
	defer ps.sendMu.Unlock()
	if ps.dead.Load() {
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
	pcs := ps.pcs
	ps.pcs = nil
	ps.mu.Unlock()
	for _, m := range pcs {
		m.close()
	}
	ps.proxy.Close()
	if ps.closeFn != nil {
		ps.closeFn()
	}
}

// Server is the star-topology hub (edge_sidecar) connecting LAN, Relay, WebRTC, Control, Browser, Voice, and IPC.
type Server struct {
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
	webRTCs       map[string]*managedPC   // Direct web/IPC WebRTC sessions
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
	if cfg.BrowserRFBAddr == "" {
		cfg.BrowserRFBAddr = "127.0.0.1:5997"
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
		webRTCs:    make(map[string]*managedPC),
		voice:      voice.NewBridge(cfg.VoiceUpstreamWS),
	}
	if cfg.VoiceToken != "" {
		s.voice.SetVoiceToken(cfg.VoiceToken)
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

// Close shuts down LAN HTTP, IPC, WebRTC sessions, and all active peer sessions.
func (s *Server) Close() {
	s.mu.Lock()
	all := s.sessions
	s.sessions = make(map[string]*peerSession)
	webPCs := s.webRTCs
	s.webRTCs = make(map[string]*managedPC)
	s.mu.Unlock()

	for _, ps := range all {
		s.browser.RevokeByDevice(ps.deviceID, "server-shutdown")
		s.voice.CloseByDevice(ps.deviceID)
		ps.closeAll()
	}
	for _, m := range webPCs {
		s.browser.RevokeByDevice(m.deviceID, "server-shutdown")
		m.close()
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
	activeSessions := len(s.webRTCs)
	var routes []map[string]any
	devices := make([]string, 0, len(s.sessions))
	for _, ps := range s.sessions {
		if ps.parent.Load() != nil {
			continue
		}
		snapshot := ps.snapshot()
		snapshot["ice"] = ps.mediaRoutes()
		routes = append(routes, snapshot)
		if ps.offline.Load() {
			continue
		}
		activeSessions++
		if ps.deviceID != "" {
			devices = append(devices, ps.deviceID)
		}
	}
	webRTCCount := len(s.webRTCs)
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
		"activeWebRTC":  webRTCCount,
		"onlineDevices": devices,
		"activeLeases":  s.browser.ActiveLeases(),
		"activeVoice":   s.voice.ActiveCount(),
	}
}

// RevokeDevice immediately tears down control sessions, WebRTC PCs, browser leases, and voice calls for deviceID (GT-02/GT-04).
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
	var webTargets []*managedPC
	for id, m := range s.webRTCs {
		if m.deviceID == deviceID {
			webTargets = append(webTargets, m)
			delete(s.webRTCs, id)
		}
	}
	s.mu.Unlock()

	s.browser.RevokeByDevice(deviceID, "device-revoked")
	for _, ps := range targets {
		_ = ps.sendEnvelope(control.Envelope{Type: "device.revoked", Code: 4401})
		ps.closeAll()
	}
	for _, m := range webTargets {
		m.close()
	}
	return len(targets) + len(webTargets)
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
			if !ps.hasBrowserPeer(p.TaskID, p.WindowID) {
				return map[string]any{"granted": false}, nil
			}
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

	// Web-side authenticated WebRTC signaling over 0600 Unix socket IPC (used by pa-ui /pa-remote/rtc/*).
	s.ipcSrv.Handle("rtc.offer", func(ctx context.Context, params json.RawMessage) (any, error) {
		var req RTCOfferRequest
		if err := json.Unmarshal(params, &req); err != nil || req.SDP == "" {
			return nil, ipc.ErrBadParams
		}
		if req.SessionID == "" {
			req.SessionID = fmt.Sprintf("web-rtc-%d", time.Now().UnixNano())
		}
		if req.DeviceID == "" {
			req.DeviceID = "web-desktop"
		}
		if req.Kind == "" {
			req.Kind = "probe"
		}
		req.WaitGather = true
		return s.CreateWebRTCSession(ctx, req)
	})
	s.ipcSrv.Handle("rtc.ice", func(_ context.Context, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			Candidate     string `json:"candidate"`
			SDPMid        string `json:"sdpMid"`
			SDPMLineIndex uint16 `json:"sdpMLineIndex"`
		}
		if err := json.Unmarshal(params, &p); err != nil || p.SessionID == "" {
			return nil, ipc.ErrBadParams
		}
		if err := s.AddWebRTCIce(p.SessionID, p.Candidate, p.SDPMid, p.SDPMLineIndex); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true}, nil
	})
	s.ipcSrv.Handle("rtc.close", func(_ context.Context, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := json.Unmarshal(params, &p); err != nil || p.SessionID == "" {
			return nil, ipc.ErrBadParams
		}
		closed := s.CloseWebRTCSession(p.SessionID)
		return map[string]any{"closed": closed}, nil
	})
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
		pcs:      make(map[string]*managedPC),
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
			pcs:      make(map[string]*managedPC),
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
	case "rtc.ice_servers":
		go s.handleNoiseRTCIceServers(ctx, ps, env)
	case "rtc.offer":
		// Reserve the voice ID before dispatch so rtc.close can cancel an
		// in-flight offer without blocking other messages on the Noise tunnel.
		var pending *managedPC
		if env.Kind == "voice" {
			if env.SessionID == "" || env.SDP == "" {
				return nil
			}
			ps.mu.Lock()
			if ps.pcs == nil || ps.pcs[env.SessionID] != nil {
				ps.mu.Unlock()
				return nil
			}
			pending = &managedPC{sessionID: env.SessionID, kind: env.Kind}
			ps.pcs[env.SessionID] = pending
			ps.mu.Unlock()
		}
		go s.handleNoiseRTCOffer(ctx, ps, env, pending)
	case "rtc.ice":
		s.handleNoiseRTCIce(ps, env)
	case "rtc.close":
		s.closeNoiseRTC(ps, env.SessionID)
	}
	return nil
}

func (s *Server) fetchICEServers(ctx context.Context) []webrtc.ICEServer {
	if s.relay != nil {
		return s.relay.FetchICEServers(ctx)
	}
	return []webrtc.ICEServer{{URLs: []string{"stun:stun.cloudflare.com:3478"}}}
}

func (s *Server) handleNoiseRTCIceServers(ctx context.Context, ps *peerSession, env control.Envelope) {
	servers := s.fetchICEServers(ctx)
	_ = ps.sendEnvelope(control.Envelope{
		Type:       "rtc.ice_servers",
		ID:         env.ID,
		ICEServers: servers,
	})
}

// buildPeerConnection wires real browser H.264/RFB, bidirectional voice Opus, or probe DataChannel on Pion WebRTC.
func (s *Server) buildPeerConnection(
	ctx context.Context,
	req RTCOfferRequest,
	onICE func(c webrtc.ICECandidateInit),
	onCleanup func(*managedPC), owner *peerSession,
) (*managedPC, []webrtc.ICEServer, string, error) {
	iceServers := s.fetchICEServers(ctx)
	if req.Kind == "hub" {
		iceServers = directServers(iceServers)
	}

	var settings webrtc.SettingEngine
	if req.Kind == "voice" {
		// Match the phone's recovery window after ICE enters Disconnected.
		settings.SetICETimeouts(5*time.Second, 12*time.Second, 2*time.Second)
	}
	pc, err := webrtc.NewAPI(webrtc.WithSettingEngine(settings)).NewPeerConnection(webrtc.Configuration{ICEServers: iceServers})
	if err != nil {
		return nil, nil, "", err
	}
	pcCtx, pcCancel := context.WithCancel(context.Background())
	mpc := &managedPC{
		sessionID: req.SessionID,
		deviceID:  req.DeviceID,
		kind:      req.Kind,
		taskID:    req.TaskID,
		windowID:  req.WindowID,
		pc:        pc,
		cancel:    pcCancel,
	}

	if onICE != nil {
		pc.OnICECandidate(func(c *webrtc.ICECandidate) {
			if c != nil {
				onICE(c.ToJSON())
			}
		})
	}

	var browserVideo *webrtc.TrackLocalStaticSample

	switch req.Kind {
	case "browser":
		track, err := browser.AttachVideoTrack(pc)
		if err != nil {
			mpc.close()
			return nil, nil, "", err
		}
		browserVideo = track
	case "voice":
		vs, err := s.voice.AttachTracks(pcCtx, pc, req.SessionID, req.DeviceID, req.ResumeToken, req.VoiceTicket)
		if err != nil {
			mpc.close()
			return nil, nil, "", err
		}
		mpc.voice = vs
		mpc.cancel = func() {
			pcCancel()
			s.voice.Close(vs)
		}
	}

	var streamOnce sync.Once
	startBrowserStream := func() {
		if browserVideo == nil {
			return
		}
		streamOnce.Do(func() {
			_ = browser.StartH264Stream(pcCtx, browser.StreamConfig{
				Display:     s.cfg.BrowserDisplay,
				Width:       s.cfg.BrowserWidth,
				Height:      s.cfg.BrowserHeight,
				FPS:         s.cfg.BrowserFPS,
				TestPattern: s.cfg.BrowserTestPattern,
			}, browserVideo)
		})
	}

	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		switch state {
		case webrtc.PeerConnectionStateConnected:
			if req.Kind == "browser" {
				startBrowserStream()
			}
		case webrtc.PeerConnectionStateDisconnected, webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed:
			if req.Kind == "voice" && state == webrtc.PeerConnectionStateDisconnected {
				return // Pion transitions to Connected on recovery or Failed on expiry.
			}
			if req.Kind == "hub" {
				if p := mpc.dataPath.Load(); p != nil && p.parent.Load() != nil {
					s.lost(p)
				}
				if state != webrtc.PeerConnectionStateClosed {
					go pc.Close()
				}
			}
			mpc.cancel()
			if onCleanup != nil {
				onCleanup(mpc)
			}
			if req.Kind == "browser" {
				s.browser.RevokeByDevice(req.DeviceID, "webrtc-"+strings.ToLower(state.String()))
			}
			if req.Kind == "voice" && state == webrtc.PeerConnectionStateFailed {
				_ = pc.Close()
			}
		}
	})

	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		switch dc.Label() {
		case "browser-input":
			dc.OnMessage(func(msg webrtc.DataChannelMessage) {
				var evt browser.InputEvent
				if err := json.Unmarshal(msg.Data, &evt); err != nil {
					return
				}
				if err := s.browser.HandleInput(req.DeviceID, req.TaskID, req.WindowID, evt); err != nil {
					_ = dc.SendText(`{"ok":false,"error":"read-only"}`)
				} else {
					_ = dc.SendText(`{"ok":true}`)
				}
			})
		case "rfb-tunnel":
			s.browser.AttachRFBTunnel(pcCtx, dc, s.cfg.BrowserRFBAddr, req.DeviceID, req.TaskID, req.WindowID)
		case "pa-voice-ctrl":
			if mpc.voice == nil {
				return
			}
			dc.OnMessage(func(msg webrtc.DataChannelMessage) {
				_ = mpc.voice.HandleControl(msg.Data)
			})
			s.voice.SetControlChannel(mpc.voice, dc, mpc.close)
		case "pa-hub-v2":
			if req.Kind == "hub" && owner != nil {
				s.hubChannel(owner, mpc, dc)
			} else {
				_ = dc.Close()
			}
		case "pa-probe":
			dc.OnMessage(func(msg webrtc.DataChannelMessage) {
				text := string(msg.Data)
				if strings.HasPrefix(text, "ping:") {
					_ = dc.SendText("pong:" + strings.TrimPrefix(text, "ping:"))
				} else {
					_ = dc.SendText("echo:" + text)
				}
			})
		}
	})

	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: req.SDP}); err != nil {
		mpc.close()
		return nil, nil, "", err
	}
	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		mpc.close()
		return nil, nil, "", err
	}
	gatherComplete := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(answer); err != nil {
		mpc.close()
		return nil, nil, "", err
	}
	if req.WaitGather {
		select {
		case <-gatherComplete:
		case <-time.After(2 * time.Second):
		case <-ctx.Done():
		}
	}
	local := pc.LocalDescription()
	if local == nil {
		mpc.close()
		return nil, nil, "", errors.New("missing local SDP description")
	}
	return mpc, iceServers, local.SDP, nil
}

// CreateWebRTCSession handles a direct authenticated web/IPC WebRTC offer (browser, voice, or probe).
func (s *Server) CreateWebRTCSession(ctx context.Context, req RTCOfferRequest) (*RTCOfferResult, error) {
	mpc, iceServers, sdp, err := s.buildPeerConnection(ctx, req, nil, func(closed *managedPC) {
		s.mu.Lock()
		if s.webRTCs[req.SessionID] == closed {
			delete(s.webRTCs, req.SessionID)
		}
		s.mu.Unlock()
	}, nil)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	old := s.webRTCs[req.SessionID]
	s.webRTCs[req.SessionID] = mpc
	s.mu.Unlock()
	if old != nil {
		old.close()
	}

	return &RTCOfferResult{
		SessionID:  req.SessionID,
		Kind:       req.Kind,
		SDP:        sdp,
		ICEServers: iceServers,
	}, nil
}

// AddWebRTCIce adds a trickle ICE candidate to an active web/IPC WebRTC session.
func (s *Server) AddWebRTCIce(sessionID, candidate, sdpMid string, sdpMLineIndex uint16) error {
	s.mu.RLock()
	mpc := s.webRTCs[sessionID]
	s.mu.RUnlock()
	if mpc == nil {
		return errors.New("unknown rtc session")
	}
	if candidate == "" {
		return nil
	}
	return mpc.pc.AddICECandidate(webrtc.ICECandidateInit{
		Candidate:     candidate,
		SDPMid:        &sdpMid,
		SDPMLineIndex: &sdpMLineIndex,
	})
}

// CloseWebRTCSession closes an active web/IPC WebRTC session and revokes associated browser/voice resources.
func (s *Server) CloseWebRTCSession(sessionID string) bool {
	s.mu.Lock()
	mpc := s.webRTCs[sessionID]
	delete(s.webRTCs, sessionID)
	s.mu.Unlock()
	if mpc == nil {
		return false
	}
	if mpc.kind == "browser" {
		s.browser.RevokeByDevice(mpc.deviceID, "webrtc-closed")
	}
	if mpc.voice != nil {
		mpc.voice.Hangup()
	}
	mpc.close()
	return true
}

// handleNoiseRTCOffer establishes an on-demand WebRTC PeerConnection with SDP exchanged strictly inside Noise IK (Lock #3).
func (s *Server) handleNoiseRTCOffer(ctx context.Context, ps *peerSession, env control.Envelope, pending *managedPC) {
	if env.SessionID == "" || env.SDP == "" {
		return
	}
	req := RTCOfferRequest{
		SessionID:   env.SessionID,
		DeviceID:    ps.deviceID,
		Kind:        env.Kind,
		SDP:         env.SDP,
		TaskID:      env.TaskID,
		WindowID:    env.WindowID,
		ResumeToken: env.ResumeToken,
		VoiceTicket: env.VoiceTicket,
	}
	if req.Kind == "" {
		req.Kind = "browser"
	}
	mpc, iceServers, sdp, err := s.buildPeerConnection(ctx, req, func(ci webrtc.ICECandidateInit) {
		mid := ""
		var idx uint16
		if ci.SDPMid != nil {
			mid = *ci.SDPMid
		}
		if ci.SDPMLineIndex != nil {
			idx = *ci.SDPMLineIndex
		}
		_ = ps.sendEnvelope(control.Envelope{
			Type:          "rtc.ice",
			SessionID:     env.SessionID,
			Candidate:     ci.Candidate,
			SDPMid:        mid,
			SDPMLineIndex: idx,
		})
	}, func(closed *managedPC) {
		ps.mu.Lock()
		if ps.pcs[env.SessionID] == closed {
			delete(ps.pcs, env.SessionID)
		}
		ps.mu.Unlock()
	}, ps)
	ps.mu.Lock()
	old := ps.pcs[env.SessionID]
	if ps.pcs == nil || (pending != nil && old != pending) {
		ps.mu.Unlock()
		if mpc != nil {
			mpc.close()
		}
		return
	}
	if err != nil {
		if pending != nil {
			delete(ps.pcs, env.SessionID)
		}
		ps.mu.Unlock()
		if pending != nil {
			_ = ps.sendEnvelope(control.Envelope{Type: "rtc.close", SessionID: env.SessionID})
		}
		return
	}
	ps.pcs[env.SessionID] = mpc
	ps.mu.Unlock()
	if old != nil {
		old.close()
	}

	if err := ps.sendEnvelope(control.Envelope{
		Type:       "rtc.answer",
		SessionID:  env.SessionID,
		SDP:        sdp,
		ICEServers: iceServers,
	}); err != nil {
		mpc.close()
	}
}

func (s *Server) handleNoiseRTCIce(ps *peerSession, env control.Envelope) {
	ps.mu.Lock()
	mpc := ps.pcs[env.SessionID]
	ps.mu.Unlock()
	if mpc == nil || mpc.pc == nil || env.Candidate == "" {
		return
	}
	mid := env.SDPMid
	idx := env.SDPMLineIndex
	_ = mpc.pc.AddICECandidate(webrtc.ICECandidateInit{
		Candidate:     env.Candidate,
		SDPMid:        &mid,
		SDPMLineIndex: &idx,
	})
}

func (s *Server) closeNoiseRTC(ps *peerSession, sessionID string) {
	ps.mu.Lock()
	mpc := ps.pcs[sessionID]
	delete(ps.pcs, sessionID)
	ps.mu.Unlock()
	if mpc != nil {
		if mpc.kind == "browser" {
			s.browser.RevokeByDevice(mpc.deviceID, "webrtc-closed")
		}
		if mpc.voice != nil {
			mpc.voice.Hangup()
		}
		mpc.close()
	}
}
