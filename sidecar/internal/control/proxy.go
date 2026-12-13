package control

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// Envelope is the plaintext JSON frame carried strictly inside a Noise IK encrypted channel.
type Envelope struct {
	Type    string            `json:"t"`
	ID      string            `json:"id,omitempty"`
	SID     string            `json:"sid,omitempty"`
	Method  string            `json:"method,omitempty"`
	Path    string            `json:"path,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	BodyB64 string            `json:"bodyB64,omitempty"`
	Status  int               `json:"status,omitempty"`
	Data    string            `json:"data,omitempty"`
	DataB64 string            `json:"dataB64,omitempty"`
	Code    int               `json:"code,omitempty"`
	Reason  string            `json:"reason,omitempty"`
	TS      any               `json:"ts,omitempty"`

	// SDP-over-Noise signaling fields (Zero-Trust Lock #3: SDP never travels plaintext).
	SessionID     string `json:"sessionId,omitempty"`
	Kind          string `json:"kind,omitempty"`
	SDP           string `json:"sdp,omitempty"`
	Candidate     string `json:"candidate,omitempty"`
	SDPMid        string `json:"sdpMid,omitempty"`
	SDPMLineIndex uint16 `json:"sdpMLineIndex,omitempty"`
	TaskID        string `json:"taskId,omitempty"`
	WindowID      string `json:"windowId,omitempty"`
	LeaseToken    string `json:"leaseToken,omitempty"`
	ResumeToken   string `json:"resumeToken,omitempty"`
	VoiceTicket   string `json:"voiceTicket,omitempty"`
	ICEServers    any    `json:"iceServers,omitempty"`
}

var allowedPathPrefixes = []string{"/pa-app/", "/pa-ui/", "/pa-remote/"}

// AllowedPath ensures proxied control requests stay strictly within permitted PA endpoints.
func AllowedPath(raw string) (string, error) {
	if raw == "" || !strings.HasPrefix(raw, "/") {
		return "", errors.New("path must start with /")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "" || u.Host != "" {
		return "", errors.New("invalid relative path")
	}
	cleaned := path.Clean(u.Path)
	if strings.Contains(u.Path, "..") {
		return "", errors.New("path traversal blocked")
	}
	ok := false
	for _, prefix := range allowedPathPrefixes {
		if strings.HasPrefix(cleaned, prefix) || cleaned+"/" == prefix {
			ok = true
			break
		}
	}
	if !ok {
		return "", errors.New("path not permitted")
	}
	if u.RawQuery != "" {
		return cleaned + "?" + u.RawQuery, nil
	}
	return cleaned, nil
}

// SendFunc sends one encrypted control Envelope back to the remote client.
type SendFunc func(Envelope) error

// Proxy bridges multiplexed HTTP and WebSocket streams inside a Noise session to local DSH loopback.
type Proxy struct {
	upstreamBase string
	httpClient   *http.Client
	dialer       *websocket.Dialer

	mu        sync.Mutex
	wsStreams map[string]*websocket.Conn
}

func NewProxy(upstreamBase string) *Proxy {
	return &Proxy{
		upstreamBase: strings.TrimRight(upstreamBase, "/"),
		httpClient:   &http.Client{Timeout: 60 * time.Second},
		dialer:       &websocket.Dialer{HandshakeTimeout: 10 * time.Second},
		wsStreams:    make(map[string]*websocket.Conn),
	}
}

// Close closes all active proxied loopback WebSocket streams.
func (p *Proxy) Close() {
	p.mu.Lock()
	conns := p.wsStreams
	p.wsStreams = make(map[string]*websocket.Conn)
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

// HandleHTTP proxies a single HTTP request over the Noise tunnel to DSH loopback.
func (p *Proxy) HandleHTTP(ctx context.Context, deviceID, sessionID string, env Envelope, send SendFunc) {
	replyErr := func(status int, msg string) {
		_ = send(Envelope{
			Type:    "http.res",
			ID:      env.ID,
			Status:  status,
			Headers: map[string]string{"content-type": "application/json; charset=utf-8"},
			BodyB64: base64.StdEncoding.EncodeToString([]byte(`{"error":"` + msg + `"}`)),
		})
	}

	safePath, err := AllowedPath(env.Path)
	if err != nil {
		replyErr(403, "forbidden-path")
		return
	}
	method := env.Method
	if method == "" {
		method = http.MethodGet
	}
	var bodyReader io.Reader
	if env.BodyB64 != "" {
		raw, err := base64.StdEncoding.DecodeString(env.BodyB64)
		if err != nil {
			replyErr(400, "bad-body")
			return
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, p.upstreamBase+safePath, bodyReader)
	if err != nil {
		replyErr(400, "bad-request")
		return
	}
	for k, v := range env.Headers {
		kl := strings.ToLower(k)
		if kl == "host" || kl == "connection" || kl == "upgrade" || kl == "content-length" ||
			kl == "x-pa-remote-device" || kl == "x-pa-remote-session" {
			continue
		}
		req.Header.Set(k, v)
	}
	if deviceID != "" {
		req.Header.Set("X-PA-Remote-Device", deviceID)
		req.Header.Set("X-PA-Remote-Session", sessionID)
	}

	resp, err := p.httpClient.Do(req)
	if err != nil {
		replyErr(502, "upstream-unreachable")
		return
	}
	defer resp.Body.Close()

	// Cap single tunneled HTTP response body at 50 MiB (matches pa-imgateway-app upload limit).
	const maxResp = 50 * 1024 * 1024
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResp+1))
	if err != nil {
		replyErr(502, "upstream-read-error")
		return
	}
	if len(data) > maxResp {
		replyErr(413, "response-too-large")
		return
	}

	headers := make(map[string]string, len(resp.Header))
	for k, vals := range resp.Header {
		if len(vals) > 0 {
			headers[strings.ToLower(k)] = vals[0]
		}
	}
	_ = send(Envelope{
		Type:    "http.res",
		ID:      env.ID,
		Status:  resp.StatusCode,
		Headers: headers,
		BodyB64: base64.StdEncoding.EncodeToString(data),
	})
}

// OpenWS opens a tunneled WebSocket connection to DSH loopback (e.g. /pa-app/ws).
func (p *Proxy) OpenWS(ctx context.Context, deviceID string, env Envelope, send SendFunc) {
	sid := env.SID
	if sid == "" {
		return
	}
	safePath, err := AllowedPath(env.Path)
	if err != nil {
		_ = send(Envelope{Type: "ws.close", SID: sid, Code: 4403, Reason: "forbidden-path"})
		return
	}
	u, err := url.Parse(p.upstreamBase + safePath)
	if err != nil {
		_ = send(Envelope{Type: "ws.close", SID: sid, Code: 1011, Reason: "bad-upstream"})
		return
	}
	if u.Scheme == "https" {
		u.Scheme = "wss"
	} else {
		u.Scheme = "ws"
	}
	hdr := http.Header{}
	for k, v := range env.Headers {
		kl := strings.ToLower(k)
		if kl == "authorization" || kl == "sec-websocket-protocol" {
			hdr.Set(k, v)
		}
	}
	if deviceID != "" {
		hdr.Set("X-PA-Remote-Device", deviceID)
	}

	conn, _, err := p.dialer.DialContext(ctx, u.String(), hdr)
	if err != nil {
		_ = send(Envelope{Type: "ws.close", SID: sid, Code: 1011, Reason: "upstream-dial-failed"})
		return
	}

	p.mu.Lock()
	if old, exists := p.wsStreams[sid]; exists {
		_ = old.Close()
	}
	p.wsStreams[sid] = conn
	p.mu.Unlock()

	if err := send(Envelope{Type: "ws.opened", SID: sid}); err != nil {
		_ = conn.Close()
		return
	}

	go func() {
		defer func() {
			p.mu.Lock()
			if p.wsStreams[sid] == conn {
				delete(p.wsStreams, sid)
			}
			p.mu.Unlock()
			_ = conn.Close()
		}()
		for {
			msgType, payload, err := conn.ReadMessage()
			if err != nil {
				code := 1000
				reason := ""
				if ce, ok := err.(*websocket.CloseError); ok {
					code = ce.Code
					reason = ce.Text
				}
				_ = send(Envelope{Type: "ws.close", SID: sid, Code: code, Reason: reason})
				return
			}
			switch msgType {
			case websocket.TextMessage:
				if err := send(Envelope{Type: "ws.text", SID: sid, Data: string(payload)}); err != nil {
					return
				}
			case websocket.BinaryMessage:
				if err := send(Envelope{Type: "ws.bin", SID: sid, DataB64: base64.StdEncoding.EncodeToString(payload)}); err != nil {
					return
				}
			}
		}
	}()
}

// ForwardWS forwards an inbound text/binary/close frame to the matching loopback WS stream.
func (p *Proxy) ForwardWS(env Envelope) {
	p.mu.Lock()
	conn := p.wsStreams[env.SID]
	if env.Type == "ws.close" {
		delete(p.wsStreams, env.SID)
	}
	p.mu.Unlock()
	if conn == nil {
		return
	}
	switch env.Type {
	case "ws.text":
		_ = conn.WriteMessage(websocket.TextMessage, []byte(env.Data))
	case "ws.bin":
		raw, err := base64.StdEncoding.DecodeString(env.DataB64)
		if err == nil {
			_ = conn.WriteMessage(websocket.BinaryMessage, raw)
		}
	case "ws.close":
		code := env.Code
		if code == 0 {
			code = websocket.CloseNormalClosure
		}
		_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(code, env.Reason))
		_ = conn.Close()
	}
}
