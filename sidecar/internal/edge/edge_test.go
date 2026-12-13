package edge_test

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"
	"golang.org/x/crypto/curve25519"

	"github.com/Tobi1chi/pa-remote/sidecar/internal/browser"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/control"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/edge"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/ipc"
	panoise "github.com/Tobi1chi/pa-remote/sidecar/internal/noise"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/relay"
)

func genX25519(t *testing.T) ([]byte, []byte) {
	t.Helper()
	priv := make([]byte, 32)
	if _, err := rand.Read(priv); err != nil {
		t.Fatal(err)
	}
	pub, err := curve25519.X25519(priv, curve25519.Basepoint)
	if err != nil {
		t.Fatal(err)
	}
	return priv, pub
}

func startFakeDSH(t *testing.T) *httptest.Server {
	t.Helper()
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	mux := http.NewServeMux()
	mux.HandleFunc("/pa-app/pair", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(405)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("content-type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"token": "tok-test-123",
			"agent": map[string]any{"name": "猫猫", "avatarUrl": "/pa-app/avatar"},
			"echo":  body["code"],
		})
	})
	mux.HandleFunc("/pa-app/ws", func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			mt, msg, err := c.ReadMessage()
			if err != nil {
				return
			}
			_ = c.WriteMessage(mt, append([]byte("echo:"), msg...))
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestNoiseIKLanPairingWSAndRTC(t *testing.T) {
	dsh := startFakeDSH(t)
	tmp := t.TempDir()
	ipcPath := filepath.Join("/tmp", "pa-rem-"+itoa(int(time.Now().UnixNano()%1_000_000))+".sock")
	t.Cleanup(func() { _ = net.ErrClosed; _ = filepath.Clean(ipcPath) })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv, err := edge.New(edge.Config{
		StateDir:      tmp,
		DSHUpstream:   dsh.URL,
		LanListenAddr: "127.0.0.1:0",
		PlainLAN:      false, // test pinned TLS!
		IPCSocketPath: ipcPath,
		IPCToken:      "secret-ipc-tok",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	// Connect over WSS (pinned self-signed cert) to /pa-remote/noise.
	wsURL := "wss://127.0.0.1:" + itoa(srv.LanPort()) + "/pa-remote/noise"
	dialer := websocket.Dialer{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, // fingerprint checked in client layer
	}
	conn, _, err := dialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial noise ws: %v", err)
	}
	defer conn.Close()

	cPriv, cPub := genX25519(t)
	init, err := panoise.NewInitiator(cPriv, cPub, srv.Identity().PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	msg1, err := init.WriteMsg1([]byte(`{"deviceId":"dev-phone-1","client":"pa-mobile"}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, msg1); err != nil {
		t.Fatal(err)
	}
	mt, msg2, err := conn.ReadMessage()
	if err != nil || mt != websocket.BinaryMessage {
		t.Fatalf("read msg2: %v", err)
	}
	_, sess, err := init.ReadMsg2(msg2)
	if err != nil {
		t.Fatalf("noise ReadMsg2: %v", err)
	}

	sendEnv := func(env control.Envelope) {
		raw, _ := json.Marshal(env)
		ct, err := sess.Encrypt(raw)
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.WriteMessage(websocket.BinaryMessage, ct); err != nil {
			t.Fatal(err)
		}
	}
	recvEnv := func() control.Envelope {
		_, ct, err := conn.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		plain, err := sess.Decrypt(ct)
		if err != nil {
			t.Fatal(err)
		}
		var env control.Envelope
		if err := json.Unmarshal(plain, &env); err != nil {
			t.Fatal(err)
		}
		return env
	}

	// 1. Tunneled HTTP POST /pa-app/pair over Noise IK!
	pairBody := `{"code":"ABCD2345","device":{"id":"dev-phone-1","name":"Pixel","platform":"android"}}`
	sendEnv(control.Envelope{
		Type:    "http.req",
		ID:      "req-1",
		Method:  "POST",
		Path:    "/pa-app/pair",
		Headers: map[string]string{"content-type": "application/json"},
		BodyB64: base64.StdEncoding.EncodeToString([]byte(pairBody)),
	})
	res := recvEnv()
	if res.Type != "http.res" || res.Status != 200 {
		t.Fatalf("unexpected pair res: %+v", res)
	}
	bodyBytes, _ := base64.StdEncoding.DecodeString(res.BodyB64)
	if !strings.Contains(string(bodyBytes), "tok-test-123") {
		t.Fatalf("expected token in body, got %s", string(bodyBytes))
	}

	// 2. Tunneled WebSocket /pa-app/ws over Noise IK!
	sendEnv(control.Envelope{Type: "ws.open", SID: "s1", Path: "/pa-app/ws"})
	if opened := recvEnv(); opened.Type != "ws.opened" || opened.SID != "s1" {
		t.Fatalf("expected ws.opened, got %+v", opened)
	}
	sendEnv(control.Envelope{Type: "ws.text", SID: "s1", Data: `{"t":"hello"}`})
	if echoed := recvEnv(); echoed.Type != "ws.text" || echoed.Data != `echo:{"t":"hello"}` {
		t.Fatalf("expected ws echo, got %+v", echoed)
	}

	// 3. SDP-over-Noise WebRTC Answer (Zero-Trust Lock #3)!
	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	if _, err := pc.CreateDataChannel("browser-input", nil); err != nil {
		t.Fatal(err)
	}
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	sendEnv(control.Envelope{Type: "rtc.offer", SessionID: "rtc-1", Kind: "browser", TaskID: "t1", WindowID: "w1", SDP: offer.SDP})
	gotAnswer := false
	for i := 0; i < 10; i++ {
		e := recvEnv()
		if e.Type == "rtc.answer" && e.SessionID == "rtc-1" && strings.Contains(e.SDP, "a=fingerprint:") {
			gotAnswer = true
			break
		}
	}
	if !gotAnswer {
		t.Fatal("did not receive WebRTC SDP answer over Noise")
	}

	// 4. IPC device.revoke kicks the device and revokes browser lease!
	srv.BrowserManager().SetInputSink(func(browser.Lease, browser.InputEvent) error { return nil })
	if err := srv.BrowserManager().GrantLease(browser.Lease{
		LeaseToken: "lease-1", DeviceID: "dev-phone-1", TaskID: "t1", WindowID: "w1",
	}); err != nil {
		t.Fatal(err)
	}
	if err := srv.BrowserManager().HandleInput("dev-phone-1", "t1", "w1", browser.InputEvent{Kind: "tap", X: 10, Y: 20}); err != nil {
		t.Fatalf("authorized input failed: %v", err)
	}
	if err := srv.BrowserManager().HandleInput("dev-other", "t1", "w1", browser.InputEvent{Kind: "tap"}); err != browser.ErrReadOnly {
		t.Fatalf("expected ErrReadOnly for unauthorized device, got %v", err)
	}

	// Call IPC device.revoke over 0600 Unix socket.
	ipcConn, err := net.Dial("unix", ipcPath)
	if err != nil {
		t.Fatal(err)
	}
	defer ipcConn.Close()
	reqLine, _ := json.Marshal(ipc.Request{
		ID: "1", Token: "secret-ipc-tok", Method: "device.revoke", Params: json.RawMessage(`{"deviceId":"dev-phone-1"}`),
	})
	_, _ = ipcConn.Write(append(reqLine, '\n'))
	line, err := bufio.NewReader(ipcConn).ReadBytes('\n')
	if err != nil {
		t.Fatal(err)
	}
	var ipcResp ipc.Response
	if err := json.Unmarshal(line, &ipcResp); err != nil || !ipcResp.OK {
		t.Fatalf("ipc revoke failed: %s", string(line))
	}
	if _, ok := srv.BrowserManager().CanWrite("dev-phone-1", "t1", "w1"); ok {
		t.Fatal("browser lease was not revoked on device.revoke")
	}
	for {
		_, encrypted, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("connection closed before encrypted revocation notice: %v", err)
		}
		plain, err := sess.Decrypt(encrypted)
		if err != nil {
			t.Fatal(err)
		}
		var notice control.Envelope
		if err := json.Unmarshal(plain, &notice); err != nil {
			t.Fatal(err)
		}
		if notice.Type == "device.revoked" && notice.Code == 4401 {
			break
		}
	}
}

func TestZeroKnowledgeRelayE2EE(t *testing.T) {
	dsh := startFakeDSH(t)
	tmp := t.TempDir()

	// Spin up an in-memory blind relay mimicking Cloudflare Worker DO.
	var mu sync.Mutex
	var hostConn, peerConn *websocket.Conn
	var observedBlobs [][]byte
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	relaySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		role := r.URL.Query().Get("role")
		mu.Lock()
		if role == "host" {
			hostConn = c
		} else {
			peerConn = c
		}
		mu.Unlock()
		defer c.Close()
		for {
			_, raw, err := c.ReadMessage()
			if err != nil {
				return
			}
			var env relay.Envelope
			if err := json.Unmarshal(raw, &env); err != nil {
				continue
			}
			if env.Blob != "" {
				b, _ := base64.StdEncoding.DecodeString(env.Blob)
				mu.Lock()
				observedBlobs = append(observedBlobs, b)
				mu.Unlock()
			}
			mu.Lock()
			if role == "host" && peerConn != nil {
				_ = peerConn.WriteJSON(env)
			} else if role != "host" && hostConn != nil {
				env.Peer = "p1"
				_ = hostConn.WriteJSON(env)
			}
			mu.Unlock()
		}
	}))
	defer relaySrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv, err := edge.New(edge.Config{
		StateDir:    tmp,
		DSHUpstream: dsh.URL,
		RelayURL:    relaySrv.URL,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	// Wait briefly for host to connect to relay.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if srv.Status()["relayConnected"] == true {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if srv.Status()["relayConnected"] != true {
		t.Fatal("host did not connect to relay")
	}

	wsRelayURL := "ws" + strings.TrimPrefix(relaySrv.URL, "http") + "/room/" + srv.Identity().RoomID() + "?role=peer"
	pConn, _, err := websocket.DefaultDialer.Dial(wsRelayURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pConn.Close()

	cPriv, cPub := genX25519(t)
	init, _ := panoise.NewInitiator(cPriv, cPub, srv.Identity().PublicKey)
	msg1, _ := init.WriteMsg1([]byte(`{"deviceId":"dev-relay-1"}`))
	_ = pConn.WriteJSON(relay.Envelope{Type: "blob", Blob: base64.StdEncoding.EncodeToString(msg1)})

	var env2 relay.Envelope
	if err := pConn.ReadJSON(&env2); err != nil {
		t.Fatal(err)
	}
	msg2, _ := base64.StdEncoding.DecodeString(env2.Blob)
	_, sess, err := init.ReadMsg2(msg2)
	if err != nil {
		t.Fatalf("relay noise handshake failed: %v", err)
	}

	secretPhrase := "SUPER_PRIVATE_PA_MESSAGE_999"
	reqEnv, _ := json.Marshal(control.Envelope{
		Type:    "http.req",
		ID:      "r1",
		Method:  "POST",
		Path:    "/pa-app/pair",
		Headers: map[string]string{"content-type": "application/json"},
		BodyB64: base64.StdEncoding.EncodeToString([]byte(`{"code":"` + secretPhrase + `"}`)),
	})
	ct, _ := sess.Encrypt(reqEnv)
	_ = pConn.WriteJSON(relay.Envelope{Type: "blob", Blob: base64.StdEncoding.EncodeToString(ct)})

	var respEnv relay.Envelope
	if err := pConn.ReadJSON(&respEnv); err != nil {
		t.Fatal(err)
	}
	respCT, _ := base64.StdEncoding.DecodeString(respEnv.Blob)
	respPlain, err := sess.Decrypt(respCT)
	if err != nil {
		t.Fatal(err)
	}
	var httpRes control.Envelope
	_ = json.Unmarshal(respPlain, &httpRes)
	if httpRes.Status != 200 {
		t.Fatalf("expected 200 over relay, got %+v", httpRes)
	}

	// Verify ZERO-KNOWLEDGE: relay never observed secretPhrase or token in any blob!
	mu.Lock()
	defer mu.Unlock()
	for _, b := range observedBlobs {
		if strings.Contains(string(b), secretPhrase) || strings.Contains(string(b), "tok-test-123") {
			t.Fatal("ZERO-KNOWLEDGE VIOLATION: relay observed plaintext secret!")
		}
	}
}

func TestBrowserRFBReadOnlyFilter(t *testing.T) {
	if !browser.FilterRFBClientMessage([]byte{3, 0, 0}, false) {
		t.Fatal("FramebufferUpdateRequest should be allowed in read-only mode")
	}
	if browser.FilterRFBClientMessage([]byte{4, 1, 0, 0}, false) {
		t.Fatal("KeyEvent MUST be dropped in read-only mode")
	}
	if browser.FilterRFBClientMessage([]byte{5, 1, 0, 0}, false) {
		t.Fatal("PointerEvent MUST be dropped in read-only mode")
	}
	if !browser.FilterRFBClientMessage([]byte{4, 1, 0, 0}, true) {
		t.Fatal("KeyEvent should be allowed with active write lease")
	}
}

func TestNoiseRTCIceServersCloseRevokesLeaseAndClientKeyPinning(t *testing.T) {
	tmp := t.TempDir()
	sessionIDs := make(chan string, 1)
	dsh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/pa-app/pair" && r.Method == http.MethodPost {
			w.Header().Set("content-type", "application/json")
			_, _ = w.Write([]byte(`{"token":"tok-pin","agent":{"name":"猫猫","avatarUrl":"/pa-app/avatar"}}`))
			return
		}
		if r.URL.Path == "/pa-ui/browser/control" {
			sessionIDs <- r.Header.Get("X-PA-Remote-Session")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.NotFound(w, r)
	}))
	defer dsh.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ipcDir, err := os.MkdirTemp("/tmp", "pa-browser-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(ipcDir) })
	ipcPath := filepath.Join(ipcDir, "browser.sock")
	srv, err := edge.New(edge.Config{
		StateDir:      tmp,
		DSHUpstream:   dsh.URL,
		LanListenAddr: "127.0.0.1:0",
		PlainLAN:      true,
		IPCSocketPath: ipcPath,
		IPCToken:      "test-browser-ipc",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	dial := func(devID string, priv, pub []byte) (*websocket.Conn, *panoise.Session) {
		t.Helper()
		wsURL := "ws://127.0.0.1:" + itoa(srv.LanPort()) + "/pa-remote/noise"
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatalf("dial noise ws: %v", err)
		}
		init, err := panoise.NewInitiator(priv, pub, srv.Identity().PublicKey)
		if err != nil {
			t.Fatal(err)
		}
		msg1, err := init.WriteMsg1([]byte(`{"deviceId":"` + devID + `","client":"test"}`))
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.WriteMessage(websocket.BinaryMessage, msg1); err != nil {
			t.Fatal(err)
		}
		_, msg2, err := conn.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		_, sess, err := init.ReadMsg2(msg2)
		if err != nil {
			t.Fatal(err)
		}
		return conn, sess
	}

	sendEnc := func(conn *websocket.Conn, sess *panoise.Session, env control.Envelope) {
		t.Helper()
		b, _ := json.Marshal(env)
		ct, err := sess.Encrypt(b)
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.WriteMessage(websocket.BinaryMessage, ct); err != nil {
			t.Fatal(err)
		}
	}

	readEnc := func(conn *websocket.Conn, sess *panoise.Session) (control.Envelope, error) {
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, ct, err := conn.ReadMessage()
		if err != nil {
			return control.Envelope{}, err
		}
		plain, err := sess.Decrypt(ct)
		if err != nil {
			return control.Envelope{}, err
		}
		var env control.Envelope
		_ = json.Unmarshal(plain, &env)
		return env, nil
	}

	// 1. Pair device -> pins client static X25519 key in paired_keys.json.
	realPriv, realPub := genX25519(t)
	conn1, sess1 := dial("dev-pin-1", realPriv, realPub)
	sendEnc(conn1, sess1, control.Envelope{
		Type:    "http.req",
		ID:      "pair-1",
		Method:  "POST",
		Path:    "/pa-app/pair",
		Headers: map[string]string{"content-type": "application/json"},
		BodyB64: base64.StdEncoding.EncodeToString([]byte(`{"code":"OK"}`)),
	})
	pairRes, err := readEnc(conn1, sess1)
	if err != nil || pairRes.Status != 200 {
		t.Fatalf("expected pair 200, got %+v err=%v", pairRes, err)
	}
	if _, pinned := srv.PairedKeys().PinnedKey("dev-pin-1"); !pinned {
		t.Fatal("expected dev-pin-1 static key to be pinned after /pa-app/pair 200")
	}
	_ = conn1.Close()

	// 2. Imposter with different X25519 static key claiming dev-pin-1 MUST be rejected.
	badPriv, badPub := genX25519(t)
	badConn, badSess := dial("dev-pin-1", badPriv, badPub)
	defer badConn.Close()
	sendEnc(badConn, badSess, control.Envelope{Type: "rtc.ice_servers", ID: "ice-bad"})
	if _, err := readEnc(badConn, badSess); err == nil {
		t.Fatal("expected imposter static key to be closed/rejected by sidecar")
	}

	// 3. Legitimate client fetches ICE servers over Noise IK + opens browser RTC + closes RTC to revoke lease.
	conn2, sess2 := dial("dev-pin-1", realPriv, realPub)
	defer conn2.Close()
	sendEnc(conn2, sess2, control.Envelope{Type: "rtc.ice_servers", ID: "ice-ok"})
	iceRes, err := readEnc(conn2, sess2)
	if err != nil || iceRes.Type != "rtc.ice_servers" || iceRes.ID != "ice-ok" || iceRes.ICEServers == nil {
		t.Fatalf("expected rtc.ice_servers reply, got %+v err=%v", iceRes, err)
	}

	// Open a browser WebRTC PC over Noise IK, grant a write lease, then send rtc.close -> lease MUST be revoked!
	clientPC, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer clientPC.Close()
	_, _ = clientPC.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, webrtc.RTPTransceiverInit{
		Direction: webrtc.RTPTransceiverDirectionRecvonly,
	})
	offer, err := clientPC.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = clientPC.SetLocalDescription(offer)

	sendEnc(conn2, sess2, control.Envelope{
		Type:      "rtc.offer",
		SessionID: "br-noise-1",
		Kind:      "browser",
		TaskID:    "task-pin",
		WindowID:  "win-pin",
		SDP:       offer.SDP,
	})
	var gotAnswer control.Envelope
	for i := 0; i < 8; i++ {
		env, err := readEnc(conn2, sess2)
		if err != nil {
			t.Fatalf("waiting for rtc.answer: %v", err)
		}
		if env.Type == "rtc.answer" {
			gotAnswer = env
			break
		}
	}
	if gotAnswer.SDP == "" || gotAnswer.ICEServers == nil {
		t.Fatalf("expected rtc.answer with SDP and ICEServers, got %+v", gotAnswer)
	}

	sendEnc(conn2, sess2, control.Envelope{
		Type: "http.req", ID: "takeover-session", Method: "POST", Path: "/pa-ui/browser/control",
		Headers: map[string]string{"X-PA-Remote-Session": "client-supplied"},
	})
	for {
		response, err := readEnc(conn2, sess2)
		if err != nil {
			t.Fatal(err)
		}
		if response.ID == "takeover-session" {
			if response.Status != http.StatusNoContent {
				t.Fatalf("unexpected browser control status: %d", response.Status)
			}
			break
		}
	}
	sessionID := <-sessionIDs
	if sessionID == "" || sessionID == "client-supplied" {
		t.Fatalf("expected sidecar's verified session header, got %q", sessionID)
	}
	grant := func(sessionID, windowID string) bool {
		t.Helper()
		conn, err := net.DialTimeout("unix", ipcPath, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(time.Second))
		params, _ := json.Marshal(map[string]string{
			"deviceId": "dev-pin-1", "taskId": "task-pin", "windowId": windowID,
			"leaseToken": "lt-1", "noiseSessionId": sessionID,
		})
		if err := json.NewEncoder(conn).Encode(ipc.Request{
			ID: "grant", Token: "test-browser-ipc", Method: "browser.lease.grant", Params: params,
		}); err != nil {
			t.Fatal(err)
		}
		var response struct {
			OK     bool
			Result struct{ Granted bool }
		}
		if err := json.NewDecoder(conn).Decode(&response); err != nil || !response.OK {
			t.Fatalf("browser lease IPC: %+v, %v", response, err)
		}
		return response.Result.Granted
	}
	if grant("client-supplied", "win-pin") || grant(sessionID, "wrong-window") || !grant(sessionID, "win-pin") {
		t.Fatal("grant must match the live Noise session and its browser window")
	}
	if _, ok := srv.BrowserManager().CanWrite("dev-pin-1", "task-pin", "win-pin"); !ok {
		t.Fatal("expected active lease before rtc.close")
	}

	sendEnc(conn2, sess2, control.Envelope{Type: "rtc.close", SessionID: "br-noise-1"})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := srv.BrowserManager().CanWrite("dev-pin-1", "task-pin", "win-pin"); !ok {
			if grant(sessionID, "win-pin") {
				t.Fatal("late grant restored a lease after rtc.close")
			}
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("expected closeNoiseRTC to immediately revoke browser write lease")
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}
