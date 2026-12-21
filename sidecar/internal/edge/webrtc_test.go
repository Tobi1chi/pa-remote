package edge_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/Tobi1chi/pa-remote/sidecar/internal/browser"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/edge"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/voice"
)

func TestWebRTCProbeDataChannelRoundtrip(t *testing.T) {
	srv, err := edge.New(edge.Config{StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	clientPC, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer clientPC.Close()

	dc, err := clientPC.CreateDataChannel("pa-probe", nil)
	if err != nil {
		t.Fatal(err)
	}
	pongCh := make(chan string, 1)
	dc.OnOpen(func() {
		_ = dc.SendText("ping:424242")
	})
	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		pongCh <- string(msg.Data)
	})

	offer, err := clientPC.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gather := webrtc.GatheringCompletePromise(clientPC)
	if err := clientPC.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	<-gather

	res, err := srv.CreateWebRTCSession(context.Background(), edge.RTCOfferRequest{
		SessionID:  "probe-1",
		DeviceID:   "web-1",
		Kind:       "probe",
		SDP:        clientPC.LocalDescription().SDP,
		WaitGather: true,
	})
	if err != nil {
		t.Fatalf("CreateWebRTCSession probe: %v", err)
	}
	if err := clientPC.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: res.SDP}); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-pongCh:
		if got != "pong:424242" {
			t.Fatalf("expected pong:424242, got %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for WebRTC probe pong")
	}

	if !srv.CloseWebRTCSession("probe-1") {
		t.Fatal("expected CloseWebRTCSession to return true")
	}
}

func TestWebRTCBrowserVideoTrackAndAuthorizedInput(t *testing.T) {
	srv, err := edge.New(edge.Config{StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	var mu sync.Mutex
	var injected []browser.InputEvent
	srv.BrowserManager().SetInputSink(func(_ browser.Lease, evt browser.InputEvent) error {
		mu.Lock()
		injected = append(injected, evt)
		mu.Unlock()
		return nil
	})

	clientPC, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer clientPC.Close()

	if _, err := clientPC.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, webrtc.RTPTransceiverInit{
		Direction: webrtc.RTPTransceiverDirectionRecvonly,
	}); err != nil {
		t.Fatal(err)
	}

	dc, err := clientPC.CreateDataChannel("browser-input", nil)
	if err != nil {
		t.Fatal(err)
	}
	opened := make(chan struct{})
	replies := make(chan string, 4)
	dc.OnOpen(func() { close(opened) })
	dc.OnMessage(func(msg webrtc.DataChannelMessage) { replies <- string(msg.Data) })

	offer, err := clientPC.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gather := webrtc.GatheringCompletePromise(clientPC)
	if err := clientPC.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	<-gather

	res, err := srv.CreateWebRTCSession(context.Background(), edge.RTCOfferRequest{
		SessionID:  "br-1",
		DeviceID:   "phone-br",
		Kind:       "browser",
		TaskID:     "task-9",
		WindowID:   "win-9",
		SDP:        clientPC.LocalDescription().SDP,
		WaitGather: true,
	})
	if err != nil {
		t.Fatalf("CreateWebRTCSession browser: %v", err)
	}
	if !strings.Contains(res.SDP, "m=video") || !strings.Contains(strings.ToUpper(res.SDP), "H264") {
		t.Fatalf("expected H264 video track in browser SDP answer")
	}
	if err := clientPC.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: res.SDP}); err != nil {
		t.Fatal(err)
	}

	select {
	case <-opened:
	case <-time.After(5 * time.Second):
		t.Fatal("browser-input DataChannel did not open")
	}

	// 1. Before lease: GT-04 strictly drops input and replies read-only!
	_ = dc.SendText(`{"kind":"tap","x":120,"y":240}`)
	if r := <-replies; !strings.Contains(r, "read-only") {
		t.Fatalf("expected read-only rejection before lease, got %s", r)
	}

	// 2. Grant lease -> authorized OTP text flows to input sink!
	if err := srv.BrowserManager().GrantLease(browser.Lease{
		LeaseToken: "lease-br-9", DeviceID: "phone-br", TaskID: "task-9", WindowID: "win-9",
	}); err != nil {
		t.Fatal(err)
	}
	_ = dc.SendText(`{"kind":"otp","text":"482910"}`)
	if r := <-replies; !strings.Contains(r, `"ok":true`) {
		t.Fatalf("expected ok reply after lease, got %s", r)
	}
	mu.Lock()
	if len(injected) != 1 || injected[0].Kind != "otp" || injected[0].Text != "482910" {
		t.Fatalf("unexpected injected events: %+v", injected)
	}
	mu.Unlock()

	// 3. Closing WebRTC session immediately revokes write lease!
	srv.CloseWebRTCSession("br-1")
	if _, ok := srv.BrowserManager().CanWrite("phone-br", "task-9", "win-9"); ok {
		t.Fatal("expected write lease revoked after CloseWebRTCSession")
	}
}

func TestWebRTCVoiceBidirectionalTracksAndOggOpus(t *testing.T) {
	// 1. Verify Ogg-Opus container roundtrip (zero CGO framing).
	var buf bytes.Buffer
	ow, err := voice.NewOggOpusWriter(&buf, 0x12345678, 1, 48000)
	if err != nil {
		t.Fatal(err)
	}
	want1 := []byte{0xf8, 0xff, 0xfe, 0x01, 0x02}
	want2 := []byte{0xf8, 0xff, 0xfe, 0x03, 0x04, 0x05}
	if err := ow.WritePacket(want1, 960); err != nil {
		t.Fatal(err)
	}
	if err := ow.WritePacket(want2, 960); err != nil {
		t.Fatal(err)
	}
	var gotPkts [][]byte
	if err := voice.ReadOggOpusPackets(&buf, func(p []byte) error {
		gotPkts = append(gotPkts, p)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(gotPkts) != 2 || !bytes.Equal(gotPkts[0], want1) || !bytes.Equal(gotPkts[1], want2) {
		t.Fatalf("OggOpus roundtrip mismatch: %+v", gotPkts)
	}

	// 2. Verify pa-voice binary frame codec matches transport-ws protocol.ts.
	down := make([]byte, 10+4+4)
	down[0] = 2
	binary.LittleEndian.PutUint32(down[1:5], 3)
	binary.LittleEndian.PutUint32(down[5:9], 9)
	down[9] = 4
	copy(down[10:14], "out1")
	copy(down[14:18], []byte{1, 2, 3, 4})
	decoded, err := voice.DecodeDownlinkFrame(down)
	if err != nil || decoded.Epoch != 3 || decoded.Seq != 9 || decoded.OutputID != "out1" || len(decoded.PCM) != 4 {
		t.Fatalf("DecodeDownlinkFrame failed: %+v %v", decoded, err)
	}
	up := voice.EncodeUplinkFrame([]byte{9, 8, 7, 6})
	if len(up) != 5 || up[0] != 1 {
		t.Fatalf("EncodeUplinkFrame invalid: %v", up)
	}

	// 3. Verify live WebRTC voice offer/answer with Opus AudioTrack + reserved H.264 VideoTrack + uplink RTP receipt!
	drop := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer ws.Close()
		if _, _, err := ws.ReadMessage(); err != nil {
			return
		}
		for _, frame := range []string{
			`{"type":"hello.ok","epoch":1,"outputRate":24000}`,
			`{"type":"state","connection":"live","floor":"quiet"}`,
		} {
			if err := ws.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
				return
			}
		}
		select {
		case <-drop: // No state.ended or WebSocket close frame.
		case <-time.After(8 * time.Second):
		}
	}))
	defer upstream.Close()
	srv, err := edge.New(edge.Config{StateDir: t.TempDir(), VoiceUpstreamWS: "ws" + strings.TrimPrefix(upstream.URL, "http")})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	clientPC, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer clientPC.Close()

	micTrack, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2},
		"mic", "client",
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientPC.AddTrack(micTrack); err != nil {
		t.Fatal(err)
	}
	if _, err := clientPC.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, webrtc.RTPTransceiverInit{
		Direction: webrtc.RTPTransceiverDirectionRecvonly,
	}); err != nil {
		t.Fatal(err)
	}
	dc, err := clientPC.CreateDataChannel("pa-voice-ctrl", nil)
	if err != nil {
		t.Fatal(err)
	}
	controls := make(chan string, 8)
	dc.OnMessage(func(msg webrtc.DataChannelMessage) { controls <- string(msg.Data) })
	expect := func(part string) {
		t.Helper()
		select {
		case msg := <-controls:
			if !strings.Contains(msg, part) {
				t.Fatalf("got %s, want %s", msg, part)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("missing voice control %s", part)
		}
	}

	offer, err := clientPC.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gather := webrtc.GatheringCompletePromise(clientPC)
	if err := clientPC.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	<-gather

	res, err := srv.CreateWebRTCSession(context.Background(), edge.RTCOfferRequest{
		SessionID:  "voice-1",
		DeviceID:   "phone-v",
		Kind:       "voice",
		SDP:        clientPC.LocalDescription().SDP,
		WaitGather: true,
	})
	if err != nil {
		t.Fatalf("CreateWebRTCSession voice: %v", err)
	}
	if !strings.Contains(strings.ToLower(res.SDP), "opus/48000") || !strings.Contains(res.SDP, "m=video") {
		t.Fatalf("expected opus audio and reserved video track in voice SDP answer")
	}
	if err := clientPC.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: res.SDP}); err != nil {
		t.Fatal(err)
	}

	// Send Opus RTP samples from client mic -> verify Go sidecar voice bridge receives them!
	sess := srv.VoiceBridge().GetSession("voice-1")
	if sess == nil {
		t.Fatal("voice session not registered")
	}
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		_ = micTrack.WriteSample(media.Sample{Data: want1, Duration: 20 * time.Millisecond})
		if sess.UplinkPackets() > 0 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if sess.UplinkPackets() == 0 {
		t.Fatal("Go sidecar voice bridge did not receive uplink Opus RTP packets")
	}
	expect("hello.ok")
	expect(`"connection":"live"`)
	close(drop)
	expect(`"level":"error"`)
	expect(`"connection":"ended"`)
	// Even without a second rtc.close from the phone, both halves must end.
	deadline = time.Now().Add(3 * time.Second)
	for srv.VoiceBridge().ActiveCount() != 0 || srv.Status()["activeWebRTC"] != 0 {
		if time.Now().After(deadline) {
			t.Fatal("upstream loss left an active voice session or peer")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
