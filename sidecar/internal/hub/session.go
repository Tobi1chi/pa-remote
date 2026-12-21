// Package hub multiplexes ordered application messages over independently
// authenticated paths. The device owner serializes all calls to Session.
package hub

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/control"
	"strings"
)

const FrameSize = 16000
const header = 18
const MaxMessage = 8 << 20
const Window = 12 << 20

type payload struct {
	seq          uint64
	stream       string
	data         []byte
	restrictedID string
}
type Session struct {
	ID            string
	Epoch, Tx, Rx uint64
	Path          string
	Pending       int
	queue         []payload
	partial       []byte
	Counts        map[string]int64
}

func (s *Session) Count(path, stream, dir string, n int) {
	if s.Counts == nil {
		s.Counts = map[string]int64{}
	}
	s.Counts[path+"."+stream+"."+dir] += int64(n)
}
func Kind(e control.Envelope) string {
	switch {
	case strings.HasPrefix(e.Type, "media."), strings.HasPrefix(e.Type, "hub."):
		return "control"
	case strings.Contains(e.Path, "/files"), strings.HasPrefix(e.ID, "file-"):
		return "bulk"
	case strings.HasPrefix(e.ID, "edge-"), strings.Contains(e.Path, "/edge/"):
		return "events"
	default:
		return "interactive"
	}
}

// File bytes follow the JSON line verbatim, outside base64. Legacy upstream
// proxy requests still have their original envelope at the boundary.
func Encode(e control.Envelope) ([]byte, error) {
	if e.BodyB64 == "" {
		return json.Marshal(e)
	}
	body, err := base64.StdEncoding.DecodeString(e.BodyB64)
	if err != nil {
		return nil, err
	}
	e.BodyB64 = ""
	h, err := json.Marshal(e)
	if err != nil {
		return nil, err
	}
	return append(append(h, 10), body...), nil
}
func Decode(b []byte) (e control.Envelope, err error) {
	h, body, ok := bytes.Cut(b, []byte{10})
	err = json.Unmarshal(h, &e)
	if ok {
		e.BodyB64 = base64.StdEncoding.EncodeToString(body)
	}
	return
}

type Send func([]byte) error

func (s *Session) emit(m payload, send Send) error {
	data := m.data
	if m.restrictedID != "" && (s.Path == "relay" || s.Path == "iroh-relay") {
		// Never forward a restricted response on a relay. The opaque request ID
		// lets the caller re-offer the same file even if path events arrive out of order.
		data, _ = json.Marshal(control.Envelope{Type: "http.res", ID: m.restrictedID, Reason: "direct-required"})
		m.restrictedID = ""
		m.stream = "control"
	}
	sent := len(data)
	for {
		n := min(len(data), FrameSize-header)
		b := make([]byte, n+header)
		b[0] = 2
		if n == len(data) {
			b[1] = 1
		}
		// Process-local hint, stripped before encryption.
		if m.restrictedID != "" {
			b[1] |= 2
		}
		binary.BigEndian.PutUint64(b[2:], m.seq)
		binary.BigEndian.PutUint64(b[10:], s.Rx)
		copy(b[header:], data[:n])
		if err := send(b); err != nil {
			return err
		}
		if n == len(data) {
			break
		}
		data = data[n:]
	}
	s.Count(s.Path, m.stream, "tx", sent)
	return nil
}
func (s *Session) Send(e control.Envelope, send Send) error {
	data, err := Encode(e)
	if err != nil {
		return err
	}
	if len(data) > MaxMessage || s.Pending+len(data) > Window {
		return errors.New("hub window full")
	}
	s.Tx++
	m := payload{seq: s.Tx, stream: Kind(e), data: data}
	if strings.HasPrefix(e.ID, "file-local-") || strings.HasPrefix(e.ID, "ext-local-") {
		m.restrictedID = e.ID
	}
	s.queue = append(s.queue, m)
	s.Pending += len(data)
	if send == nil {
		return nil
	}
	return s.emit(m, send)
}
func (s *Session) confirm(ack uint64) error {
	if ack > s.Tx {
		return errors.New("invalid acknowledgement")
	}
	for len(s.queue) > 0 && s.queue[0].seq <= ack {
		s.Pending -= len(s.queue[0].data)
		s.queue[0] = payload{}
		s.queue = s.queue[1:]
	}
	return nil
}
func (s *Session) Resume(path string, ack uint64, send Send) error {
	if err := s.confirm(ack); err != nil {
		return err
	}
	s.partial = nil
	s.Path = path
	s.Epoch++
	for _, m := range s.queue {
		if err := s.emit(m, send); err != nil {
			return err
		}
	}
	return nil
}
func (s *Session) Receive(b []byte, send Send) ([]byte, error) {
	if len(b) < header || len(b) > FrameSize || b[0] != 2 {
		return nil, errors.New("invalid hub frame")
	}
	if err := s.confirm(binary.BigEndian.Uint64(b[10:])); err != nil {
		return nil, err
	}
	seq := binary.BigEndian.Uint64(b[2:])
	if seq == 0 {
		return nil, nil
	}
	if seq > s.Rx+1 || len(s.partial)+len(b)-header > MaxMessage {
		return nil, errors.New("invalid hub sequence or size")
	}
	var out []byte
	if seq == s.Rx+1 {
		s.partial = append(s.partial, b[header:]...)
		if b[1] == 0 {
			return nil, nil
		}
		out = s.partial
		s.partial = nil
		s.Rx = seq
	}
	ack := make([]byte, header)
	ack[0] = 2
	binary.BigEndian.PutUint64(ack[10:], s.Rx)
	// Transport ACK only. Durable business ACKs come from the existing inboxes.
	_ = send(ack)
	return out, nil
}
