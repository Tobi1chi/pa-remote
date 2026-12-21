package edge

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/Tobi1chi/pa-remote/sidecar/internal/control"
	panoise "github.com/Tobi1chi/pa-remote/sidecar/internal/noise"
)

// One helper per active mobile path. Credentials and application plaintext
// never enter the helper. The initial endpoint IDs travel over paired Noise.
type irohBridge struct {
	stop context.CancelFunc
	out  chan []byte
	ctx  context.Context
}

const (
	irohData = iota
	irohAddr
	irohDirect
	irohRelay
	irohRestricted
)

func (b *irohBridge) put(kind byte, data []byte) error {
	packet := make([]byte, 5+len(data))
	packet[0] = kind
	binary.BigEndian.PutUint32(packet[1:], uint32(len(data)))
	copy(packet[5:], data)
	select {
	case b.out <- packet:
		return nil
	case <-b.ctx.Done():
		return net.ErrClosed
	default:
		b.stop()
		return io.ErrShortWrite
	}
}

func (s *Server) offerIroh(owner *peerSession, env control.Envelope) error {
	if len(env.Data) != 64 || !strings.HasPrefix(env.ID, "hub-") || len(env.ID) > 90 {
		return nil
	}
	owner.sendMu.Lock()
	defer owner.sendMu.Unlock()
	if owner.dead.Load() || strings.HasPrefix(owner.wire.Path, "iroh-") {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &irohBridge{stop: cancel, ctx: ctx, out: make(chan []byte, 128)}
	if previous := owner.upgrade.Swap(b); previous != nil {
		previous.stop()
	}
	go s.runIroh(owner, b, env)
	return nil
}
func (s *Server) runIroh(owner *peerSession, b *irohBridge, env control.Envelope) {
	p := &peerSession{deviceID: owner.deviceID, closeFn: b.stop,
		sendRaw:   func(ct []byte) error { return b.put(irohData, ct) },
		sendLocal: func(ct []byte) error { return b.put(irohRestricted, ct) }}
	defer func() {
		b.stop()
		current := owner.upgrade.CompareAndSwap(b, nil)
		if p.parent.Load() != nil {
			s.lost(p)
		} else if current && !owner.dead.Load() {
			_ = owner.sendEnvelope(control.Envelope{Type: "hub.iroh.closed", ID: env.ID})
		}
	}()
	exe, err := os.Executable()
	if err != nil {
		return
	}
	path := filepath.Join(filepath.Dir(exe), "pa-iroh")
	if runtime.GOOS == "windows" {
		path += ".exe"
	}
	var args []string
	if os.Getenv("PA_IROH_RELAY_ONLY") == "1" {
		args = append(args, "--relay-only")
	}
	cmd := exec.CommandContext(b.ctx, path, args...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return
	}
	defer stdin.Close()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return
	}
	defer stdout.Close()
	if err = cmd.Start(); err != nil {
		return
	}
	defer func() { b.stop(); _ = cmd.Wait() }()
	timer := time.AfterFunc(25*time.Second, b.stop)
	defer timer.Stop()
	go func() {
		for {
			select {
			case <-b.ctx.Done():
				return
			case data := <-b.out:
				if _, err := stdin.Write(data); err != nil {
					b.stop()
					return
				}
			}
		}
	}()
	if b.put(irohAddr, []byte(env.Data)) != nil {
		return
	}
	var header [5]byte
	for {
		if _, err = io.ReadFull(stdout, header[:]); err != nil {
			return
		}
		n := binary.BigEndian.Uint32(header[1:])
		if n > 32768 {
			return
		}
		data := make([]byte, n)
		if _, err = io.ReadFull(stdout, data); err != nil || owner.upgrade.Load() != b {
			return
		}
		switch header[0] {
		case irohAddr:
			if owner.sendEnvelope(control.Envelope{Type: "hub.iroh.addr", ID: env.ID, Data: string(data)}) != nil {
				return
			}
		case irohDirect, irohRelay:
			route := "iroh-direct"
			if header[0] == irohRelay {
				route = "iroh-relay"
			}
			owner.sendMu.Lock()
			p.path = route
			if owner.active == p {
				owner.wire.Path = route
			}
			owner.sendMu.Unlock()
		case irohData:
			if p.path == "" {
				return
			}
			if p.noise == nil {
				answer, _, session, err := panoise.ResponderHandshake(s.id.PrivateKey, s.id.PublicKey, data, []byte(`{"ok":true}`))
				if err != nil || session.PeerStaticBase64() != owner.noise.PeerStaticBase64() {
					return
				}
				p.noise = session
				if p.sendRaw(answer) != nil {
					return
				}
				continue
			}
			plain, err := p.noise.Decrypt(data)
			if err != nil {
				return
			}
			if p.parent.Load() == nil {
				var req attach
				if json.Unmarshal(plain, &req) != nil || req.Type != "hub.attach" {
					return
				}
				if s.join(p, req, owner) != nil || p.parent.Load() != owner {
					return
				}
				timer.Stop()
			} else if s.acceptPacket(context.Background(), p, plain) != nil {
				return
			}
		default:
			return
		}
	}
}
