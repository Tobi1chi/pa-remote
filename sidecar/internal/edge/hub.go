package edge

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"strings"
	"time"

	"github.com/Tobi1chi/pa-remote/sidecar/internal/control"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/hub"
	"github.com/google/uuid"
	"github.com/pion/webrtc/v4"
)

func (p *peerSession) write(b []byte) error {
	restricted := len(b) >= 18 && b[0] == 2 && b[1]&2 != 0
	if restricted {
		b[1] &^= 2
	}
	ct, err := p.noise.Encrypt(b)
	if err != nil {
		return err
	}
	if restricted && p.sendLocal != nil {
		return p.sendLocal(ct)
	}
	return p.sendRaw(ct)
}
func (p *peerSession) raw(value any) error {
	b, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return p.write(b)
}
func (p *peerSession) mediaRoutes() map[string]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	result := map[string]string{}
	for _, m := range p.pcs {
		if m.pc == nil || m.pc.ConnectionState() != webrtc.PeerConnectionStateConnected {
			continue
		}
		sctp := m.pc.SCTP()
		if sctp == nil || sctp.Transport() == nil {
			continue
		}
		pair, err := sctp.Transport().ICETransport().GetSelectedCandidatePair()
		if err != nil || pair == nil {
			continue
		}
		route := pair.Local.Typ.String() + "/" + pair.Remote.Typ.String()
		if pair.Local.Typ == webrtc.ICECandidateTypeRelay || pair.Remote.Typ == webrtc.ICECandidateTypeRelay {
			route = "TURN " + route
		}
		result[m.kind] = route
	}
	return result
}
func (p *peerSession) snapshot() map[string]any {
	p.sendMu.Lock()
	defer p.sendMu.Unlock()
	counters := map[string]int64{}
	for k, v := range p.wire.Counts {
		counters[k] = v
	}
	path := p.path
	if p.wire.ID != "" {
		path = p.wire.Path
	}
	return map[string]any{"path": path, "epoch": p.wire.Epoch, "device": p.deviceID, "rx": p.wire.Rx, "tx": p.wire.Tx, "pendingBytes": p.wire.Pending, "bytes": counters}
}

// The helper writes asynchronously. Deny all new business immediately,
// then give the terminal notification a bounded window for a transport ACK.
func (p *peerSession) revoke() {
	defer p.closeAll()
	env := control.Envelope{Type: "device.revoked", Code: 4401}
	p.sendMu.Lock()
	if p.dead.Load() {
		p.sendMu.Unlock()
		return
	}
	if p.wire.ID == "" || p.active == nil || !strings.HasPrefix(p.wire.Path, "iroh-") {
		p.sendMu.Unlock()
		_ = p.sendEnvelope(env)
		return
	}
	ack := make(chan struct{}, 1)
	p.revokeAck = ack
	err := p.wire.Send(env, p.active.write)
	p.sendMu.Unlock()
	if err == nil {
		select {
		case <-ack:
		case <-time.After(time.Second):
		}
	}
}
func (s *Server) forget(p *peerSession) {
	s.mu.Lock()
	if s.sessions[p.id] == p {
		delete(s.sessions, p.id)
	}
	s.mu.Unlock()
}
func (s *Server) lost(p *peerSession) {
	root := p.parent.Load()
	if root == nil {
		root = p
	} else {
		s.forget(p)
	}
	root.input.Lock()
	defer root.input.Unlock()
	root.sendMu.Lock()
	if root.dead.Load() || (root.wire.ID != "" && root.active != p) {
		root.sendMu.Unlock()
		return
	}
	root.active = nil
	root.offline.Store(true)
	suspended := root.wire.ID != ""
	if suspended {
		root.wire.Path = "offline"
		root.expiry = time.AfterFunc(60*time.Second, func() {
			root.input.Lock()
			defer root.input.Unlock()
			if root.offline.Load() {
				s.forget(root)
				root.closeAll()
			}
		})
	}
	root.sendMu.Unlock()
	s.browser.RevokeByDevice(root.deviceID, "transport-lost")
	if !suspended {
		s.forget(root)
		root.closeAll()
	}
}

func (s *Server) bound(p *peerSession) bool {
	key, ok := s.pairedKeys.PinnedKey(p.deviceID)
	return ok && key == p.noise.PeerStaticBase64()
}

type attach struct {
	Type  string `json:"t"`
	ID    string `json:"id"`
	Epoch uint64 `json:"epoch"`
	Ack   uint64 `json:"ack"`
}

func (s *Server) join(w *peerSession, req attach, expected *peerSession) error {
	root := expected
	if root == nil {
		s.mu.RLock()
		for _, p := range s.sessions {
			if p.deviceID != w.deviceID || p.parent.Load() != nil {
				continue
			}
			p.sendMu.Lock()
			match := p.wire.ID == req.ID
			p.sendMu.Unlock()
			if match {
				root = p
				break
			}
		}
		s.mu.RUnlock()
	}
	if root == nil || req.ID == "" || w == root || !s.bound(w) || w.noise.PeerStaticBase64() != root.noise.PeerStaticBase64() || w.deviceID != root.deviceID {
		return w.raw(attach{Type: "hub.reset"})
	}
	root.input.Lock()
	defer root.input.Unlock()
	root.sendMu.Lock()
	defer root.sendMu.Unlock()
	h := &root.wire
	if root.dead.Load() || req.ID != h.ID || req.Epoch != h.Epoch || req.Ack > h.Tx || w.parent.Load() != nil {
		return w.raw(attach{Type: "hub.reset"})
	}
	if err := w.raw(attach{"hub.ready", h.ID, h.Epoch + 1, h.Rx}); err != nil {
		return err
	}
	prev := root.active
	w.parent.Store(root)
	root.active = w
	root.offline.Store(false)
	if root.expiry != nil {
		root.expiry.Stop()
	}
	if old := root.previous; old != nil && old.closeFn != nil {
		go old.closeFn()
	}
	root.previous = prev
	return h.Resume(w.path, req.Ack, w.write)
}

func (s *Server) acceptPacket(ctx context.Context, p *peerSession, b []byte) error {
	if len(b) == 0 {
		return net.ErrClosed
	}
	if b[0] == '{' {
		var req attach
		if json.Unmarshal(b, &req) == nil && req.Type == "hub.attach" && p.parent.Load() == nil {
			return s.join(p, req, nil)
		}
	}
	root := p.parent.Load()
	if root == nil {
		root = p
	}
	root.input.Lock()
	defer root.input.Unlock()
	if root.dead.Load() {
		return net.ErrClosed
	}
	root.sendMu.Lock()
	h := &root.wire
	if root.revokeAck != nil {
		defer root.sendMu.Unlock()
		if p == root.active && b[0] == 2 {
			_, err := h.Receive(b, p.write)
			if err == nil && h.Pending == 0 {
				select {
				case root.revokeAck <- struct{}{}:
				default:
				}
			}
			return err
		}
		return nil
	}
	// Only the authenticated previous path can recover an upgrade whose
	// ready was lost. Once the new path confirms, previous is retired.
	if b[0] == '{' && h.ID != "" {
		var req attach
		if json.Unmarshal(b, &req) == nil && req.Type == "hub.recover" {
			defer root.sendMu.Unlock()
			if !s.bound(p) || req.ID != h.ID || req.Ack > h.Tx {
				return net.ErrClosed
			}
			if p == root.active && req.Epoch == h.Epoch {
				return nil
			}
			if p != root.previous || req.Epoch+1 != h.Epoch {
				return nil
			}
			if err := p.raw(attach{"hub.ready", h.ID, h.Epoch, h.Rx}); err != nil {
				return err
			}
			if old := root.active; old != nil && old.closeFn != nil {
				go old.closeFn()
			}
			if root.expiry != nil {
				root.expiry.Stop()
			}
			root.active = p
			root.previous = nil
			root.offline.Store(false)
			h.Epoch = req.Epoch
			return h.Resume(p.path, req.Ack, p.write)
		}
	}
	if h.ID != "" && p != root.active {
		root.sendMu.Unlock()
		return nil
	}
	var err error
	if b[0] == 2 {
		if h.ID == "" {
			root.sendMu.Unlock()
			return net.ErrClosed
		}
		if prev := root.previous; prev != nil {
			root.previous = nil
			if prev.closeFn != nil {
				go prev.closeFn()
			}
		}
		b, err = h.Receive(b, p.write)
		if err != nil || b == nil {
			root.sendMu.Unlock()
			return err
		}
	}
	env, err := hub.Decode(b)
	if err != nil {
		root.sendMu.Unlock()
		return err
	}
	if env.Type == "hub.open" {
		defer root.sendMu.Unlock()
		if h.ID != "" || !s.bound(p) || !hubEnabled(p.deviceID) {
			return nil
		}
		h.ID = uuid.NewString()
		h.Epoch = 1
		h.Path = p.path
		root.active = p
		return p.raw(attach{"hub.ready", h.ID, h.Epoch, 0})
	}
	h.Count(p.path, hub.Kind(env), "rx", len(b))
	root.sendMu.Unlock()
	if env.Type == "hub.status" && h.ID != "" {
		return root.sendEnvelope(control.Envelope{Type: "hub.status", Headers: root.mediaRoutes()})
	}
	if env.Type == "hub.skip" {
		return nil
	}
	if env.Type == "hub.end" && h.ID != "" {
		s.forget(root)
		root.closeAll()
		return nil
	}
	if h.ID != "" && !s.bound(root) {
		return net.ErrClosed
	}
	if env.Type == "hub.iroh" && h.ID != "" {
		return s.offerIroh(root, env)
	}
	if env.Kind == "hub" && env.Type == "rtc.offer" {
		// Pre-Iroh v2 clients can keep using the current authenticated path.
		return root.sendEnvelope(control.Envelope{Type: "rtc.close", SessionID: env.SessionID})
	}
	return s.dispatchBusiness(ctx, root, env)
}

func hubEnabled(id string) bool {
	cfg := os.Getenv("PA_REMOTE_HUB")
	if cfg == "" || cfg == "1" {
		return true
	}
	for _, v := range strings.Split(cfg, ",") {
		if v != "0" && strings.TrimSpace(v) == id {
			return true
		}
	}
	return false
}
