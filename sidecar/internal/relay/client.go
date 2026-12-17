package relay

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"
)

// Envelope is the zero-knowledge relay frame exchanged with Cloudflare Workers DO / pa-remote-relay.
// The relay ONLY sees anonymous peer connection IDs and opaque Noise ciphertext blobs.
type Envelope struct {
	Type string `json:"t"` // "blob" | "peer.closed" | "ping" | "pong"
	Peer string `json:"peer,omitempty"`
	Blob string `json:"blob,omitempty"` // base64-encoded Noise handshake or transport ciphertext
}

// BlobHandler receives opaque Noise ciphertext bytes from a specific remote peer connection via relay.
type BlobHandler func(peerID string, ciphertext []byte)

// PeerClosedHandler is called when a remote peer disconnects from the relay room.
type PeerClosedHandler func(peerID string)

// Client maintains a persistent outbound WSS link to the zero-knowledge relay_bootstrap room.
type Client struct {
	relayBaseURL string
	roomID       string
	accessToken  string
	onBlob       BlobHandler
	onClosed     PeerClosedHandler
	httpClient   *http.Client

	mu        sync.Mutex
	conn      *websocket.Conn
	connected bool
}

func NewClient(relayBaseURL, roomID, accessToken string, onBlob BlobHandler, onClosed PeerClosedHandler) *Client {
	return &Client{
		relayBaseURL: strings.TrimRight(relayBaseURL, "/"),
		roomID:       roomID,
		accessToken:  accessToken,
		onBlob:       onBlob,
		onClosed:     onClosed,
		httpClient:   &http.Client{Timeout: 10 * time.Second},
	}
}

// Connected reports whether the outbound relay WebSocket is currently up.
func (c *Client) Connected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected
}

// Run maintains the outbound WSS connection with exponential backoff until ctx is canceled.
func (c *Client) Run(ctx context.Context) {
	if c.relayBaseURL == "" || c.roomID == "" {
		return
	}
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		err := c.connectOnce(ctx)
		if err == nil {
			backoff = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			backoff *= 2
			if backoff > 30*time.Second {
				backoff = 30 * time.Second
			}
		}
	}
}

func (c *Client) connectOnce(ctx context.Context) error {
	u, err := url.Parse(c.relayBaseURL + "/room/" + url.PathEscape(c.roomID) + "?role=host")
	if err != nil {
		return err
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	}
	hdr := http.Header{}
	if c.accessToken != "" {
		hdr.Set("Authorization", "Bearer "+c.accessToken)
	}
	dialer := websocket.Dialer{HandshakeTimeout: 15 * time.Second, Proxy: http.ProxyFromEnvironment}
	conn, _, err := dialer.DialContext(ctx, u.String(), hdr)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.conn = conn
	c.connected = true
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		if c.conn == conn {
			c.conn = nil
			c.connected = false
		}
		c.mu.Unlock()
		_ = conn.Close()
	}()

	// Drop any old Noise sessions when the host link is lost. Peer IDs are
	// assigned afresh by the room after each reconnect.
	peers := make(map[string]bool)
	defer func() {
		if c.onClosed != nil {
			for id := range peers {
				c.onClosed(id)
			}
		}
	}()
	lifetime, cancel := context.WithCancel(ctx)
	defer cancel()
	conn.SetReadLimit(2 << 20)
	refresh := func() error { return conn.SetReadDeadline(time.Now().Add(90 * time.Second)) }
	_ = refresh()
	conn.SetPongHandler(func(string) error { return refresh() })
	go func() {
		defer conn.Close()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-lifetime.Done():
				return
			case <-ticker.C:
				if conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(10*time.Second)) != nil {
					return
				}
			}
		}
	}()

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		_ = refresh()
		var env Envelope
		if err := json.Unmarshal(raw, &env); err != nil {
			continue
		}
		switch env.Type {
		case "blob":
			if env.Peer == "" || env.Blob == "" {
				continue
			}
			data, err := base64.StdEncoding.DecodeString(env.Blob)
			if err != nil {
				continue
			}
			if c.onBlob != nil {
				peers[env.Peer] = true
				c.onBlob(env.Peer, data)
			}
		case "peer.closed":
			delete(peers, env.Peer)
			if env.Peer != "" && c.onClosed != nil {
				c.onClosed(env.Peer)
			}
		case "ping":
			_ = c.sendRaw(Envelope{Type: "pong"})
		}
	}
}

// SendBlob sends an opaque Noise ciphertext blob to a remote peer through the relay.
func (c *Client) SendBlob(peerID string, ciphertext []byte) error {
	return c.sendRaw(Envelope{
		Type: "blob",
		Peer: peerID,
		Blob: base64.StdEncoding.EncodeToString(ciphertext),
	})
}

func (c *Client) sendRaw(env Envelope) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return errors.New("relay not connected")
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(15 * time.Second))
	return c.conn.WriteJSON(env)
}

// FetchICEServers requests short-lived TURN credentials from the relay bootstrap endpoint.
// Falls back to standard public STUN when relayBaseURL is unset or unreachable.
func (c *Client) FetchICEServers(ctx context.Context) []webrtc.ICEServer {
	fallback := []webrtc.ICEServer{
		{URLs: []string{"stun:stun.cloudflare.com:3478", "stun:stun.l.google.com:19302"}},
	}
	if c.relayBaseURL == "" {
		return fallback
	}
	httpBase := c.relayBaseURL
	if strings.HasPrefix(httpBase, "wss://") {
		httpBase = "https://" + strings.TrimPrefix(httpBase, "wss://")
	} else if strings.HasPrefix(httpBase, "ws://") {
		httpBase = "http://" + strings.TrimPrefix(httpBase, "ws://")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, httpBase+"/turn-credentials", nil)
	if err != nil {
		return fallback
	}
	if c.accessToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.accessToken)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fallback
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fallback
	}
	var body struct {
		IceServers []webrtc.ICEServer `json:"iceServers"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || len(body.IceServers) == 0 {
		return fallback
	}
	return body.IceServers
}
