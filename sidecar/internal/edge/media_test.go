package edge_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"strings"

	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/Tobi1chi/pa-remote/sidecar/internal/browser"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/edge"
	"github.com/Tobi1chi/pa-remote/sidecar/internal/voice"
)

func TestBrowserKeyFrame(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ok := false
	err := browser.StreamH264(ctx, browser.StreamConfig{TestPattern: true, Width: 320, Height: 240, FPS: 8}, func(frame []byte, key bool) error {
		if key && bytes.HasPrefix(frame, []byte{0, 0, 0, 1}) {
			ok = true
			cancel()
		}
		return ctx.Err()
	})
	if !ok {
		t.Fatalf("no Annex B keyframe: %v", err)
	}
}

func TestVoiceOpusAndUpstreamLifecycle(t *testing.T) {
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

	// 3. The upstream transport owns the call lifetime.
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

	bridge := srv.VoiceBridge()
	sess, err := bridge.Open(context.Background(), "voice-1", "phone", "", "ticket", func([]byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	controls := make(chan string, 8)
	go bridge.Run(sess, func(text string) error { controls <- text; return nil })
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

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		sess.ReceiveOpus(want1)
		if sess.UplinkPackets() > 0 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if sess.UplinkPackets() == 0 {
		t.Fatal("Go sidecar voice bridge did not receive uplink Opus packets")
	}
	expect("hello.ok")
	expect(`"connection":"live"`)
	close(drop)
	expect(`"level":"error"`)
	expect(`"connection":"ended"`)
	// Even without a second media.close from the phone, both halves must end.
	deadline = time.Now().Add(3 * time.Second)
	for srv.VoiceBridge().ActiveCount() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("upstream loss left an active voice session or peer")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
