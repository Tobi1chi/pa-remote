package ipc

import (
	"bufio"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
)

// Request is a single newline-delimited JSON-RPC call over the 0600 Unix Domain Socket.
type Request struct {
	ID     string          `json:"id"`
	Token  string          `json:"token"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params,omitempty"`
}

// Response is returned over the Unix Domain Socket.
type Response struct {
	ID     string `json:"id"`
	OK     bool   `json:"ok"`
	Result any    `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

// Handler executes one IPC method.
type Handler func(ctx context.Context, params json.RawMessage) (any, error)

// Server listens on a 0600 Unix Domain Socket and validates a one-time startup token.
type Server struct {
	socketPath string
	token      string
	mu         sync.RWMutex
	handlers   map[string]Handler
	listener   net.Listener
}

func NewServer(socketPath, token string) *Server {
	return &Server{
		socketPath: socketPath,
		token:      token,
		handlers:   make(map[string]Handler),
	}
}

func (s *Server) Handle(method string, h Handler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handlers[method] = h
}

func (s *Server) Start(ctx context.Context) error {
	if err := os.MkdirAll(filepath.Dir(s.socketPath), 0o700); err != nil {
		return err
	}
	_ = os.Remove(s.socketPath)
	ln, err := net.Listen("unix", s.socketPath)
	if err != nil {
		return err
	}
	if err := os.Chmod(s.socketPath, 0o600); err != nil {
		_ = ln.Close()
		return err
	}
	s.listener = ln

	go func() {
		<-ctx.Done()
		_ = ln.Close()
		_ = os.Remove(s.socketPath)
	}()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serveConn(ctx, conn)
		}
	}()
	return nil
}

func (s *Server) Close() error {
	if s.listener != nil {
		err := s.listener.Close()
		_ = os.Remove(s.socketPath)
		return err
	}
	return nil
}

func (s *Server) serveConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	enc := json.NewEncoder(conn)

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var req Request
		if err := json.Unmarshal(line, &req); err != nil {
			_ = enc.Encode(Response{OK: false, Error: "bad-json"})
			continue
		}
		if s.token != "" && subtle.ConstantTimeCompare([]byte(req.Token), []byte(s.token)) != 1 {
			_ = enc.Encode(Response{ID: req.ID, OK: false, Error: "unauthorized"})
			continue
		}
		s.mu.RLock()
		h := s.handlers[req.Method]
		s.mu.RUnlock()
		if h == nil {
			_ = enc.Encode(Response{ID: req.ID, OK: false, Error: "unknown-method"})
			continue
		}
		res, err := h(ctx, req.Params)
		if err != nil {
			_ = enc.Encode(Response{ID: req.ID, OK: false, Error: err.Error()})
			continue
		}
		_ = enc.Encode(Response{ID: req.ID, OK: true, Result: res})
	}
}

// ErrBadParams indicates invalid JSON-RPC method parameters.
var ErrBadParams = errors.New("invalid params")
