package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/Tobi1chi/pa-remote/sidecar/internal/edge"
)

func main() {
	stateDir := flag.String("state-dir", "", "directory for persistent host.key and TLS cert")
	dshUpstream := flag.String("dsh-upstream", "http://127.0.0.1:8765", "local DSH webServer loopback URL")
	voiceUpstream := flag.String("voice-upstream", "ws://127.0.0.1:8787/ws", "local pa-voice loopback WS URL")
	browserDisplay := flag.String("browser-display", ":97", "Xvfb display for pa-browser H.264 WebRTC capture")
	browserWidth := flag.Int("browser-width", 1440, "pa-browser display width")
	browserHeight := flag.Int("browser-height", 900, "pa-browser display height")
	browserFPS := flag.Int("browser-fps", 20, "pa-browser H.264 framerate")
	browserRFB := flag.String("browser-rfb", "127.0.0.1:5997", "pa-browser local RFB address")
	browserCDP := flag.Int("browser-cdp", 47831, "pa-browser local CDP port")
	browserTestPattern := flag.Bool("browser-test-pattern", false, "use ffmpeg lavfi testsrc instead of x11grab (dev/testing)")
	lanListen := flag.String("lan-listen", ":8790", "LAN listen address (empty to disable)")
	plainLAN := flag.Bool("plain-lan", false, "disable TLS on LAN listener (local testing only)")
	ipcSocket := flag.String("ipc-socket", "", "0600 Unix Domain Socket path for DSH plugin IPC")
	relayURL := flag.String("relay-url", "", "optional zero-knowledge Cloudflare Worker / relay URL")
	flag.Parse()

	if *stateDir == "" {
		fmt.Fprintln(os.Stderr, "--state-dir is required")
		os.Exit(2)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Anti-orphan protection: exit cleanly when parent DSH process closes stdin.
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		cancel()
	}()

	srv, err := edge.New(edge.Config{
		StateDir:           *stateDir,
		DSHUpstream:        *dshUpstream,
		VoiceUpstreamWS:    *voiceUpstream,
		VoiceToken:         os.Getenv("PA_VOICE_TOKEN"),
		BrowserDisplay:     *browserDisplay,
		BrowserWidth:       *browserWidth,
		BrowserHeight:      *browserHeight,
		BrowserFPS:         *browserFPS,
		BrowserRFBAddr:     *browserRFB,
		BrowserCDPPort:     *browserCDP,
		BrowserTestPattern: *browserTestPattern,
		LanListenAddr:      *lanListen,
		PlainLAN:           *plainLAN,
		IPCSocketPath:      *ipcSocket,
		IPCToken:           os.Getenv("PA_REMOTE_IPC_TOKEN"),
		RelayURL:           *relayURL,
		RelayAccessToken:   os.Getenv("PA_REMOTE_RELAY_TOKEN"),
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "pa-remote-sidecar init error: %v\n", err)
		os.Exit(1)
	}
	if err := srv.Start(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "pa-remote-sidecar start error: %v\n", err)
		os.Exit(1)
	}
	defer srv.Close()

	// Emit one-line readiness JSON on stdout so parent DSH plugin can parse bound port & host identity immediately.
	ready, _ := json.Marshal(map[string]any{
		"ready":  true,
		"status": srv.Status(),
	})
	fmt.Println(string(ready))

	<-ctx.Done()
}
