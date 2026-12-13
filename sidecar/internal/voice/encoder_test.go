package voice

import (
	"context"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"
)

// The encoder must hand back each packet promptly: no seconds-long input
// probing and no 1 s Ogg pages. The pacer keeps feeding silence after speech,
// so a sentence's last packets must follow within a few frames.
func TestDownlinkEncoderEmitsPacketsPromptly(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ffmpeg", downlinkEncoderArgs(downRate)...)
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Wait() }()

	arrivals := make(chan time.Time, 200)
	go func() {
		_ = ReadOggOpusPackets(stdout, func([]byte) error {
			arrivals <- time.Now()
			return nil
		})
		close(arrivals)
	}()

	const frames = 25
	buf := make([]byte, (downRate / 50 * 2))
	start := time.Now()
	for i := 0; i < frames; i++ {
		if _, err := stdin.Write(buf); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	fed := time.Now()
	go func() { // trailing silence, as the pacer sends between sentences
		for i := 0; i < 15; i++ {
			if _, err := stdin.Write(buf); err != nil {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	got := 0
	var last time.Time
	timeout := time.After(250 * time.Millisecond)
loop:
	for {
		select {
		case at, ok := <-arrivals:
			if !ok {
				break loop
			}
			got++
			if got == frames {
				last = at
			}
			if got == 1 && at.Sub(start) > 200*time.Millisecond {
				t.Errorf("first packet after %v", at.Sub(start))
			}
		case <-timeout:
			break loop
		}
	}
	_ = stdin.Close()
	if got < frames {
		t.Fatalf("only %d of %d packets came out while the call stayed open", got, frames)
	}
	if last.Sub(fed) > 200*time.Millisecond {
		t.Errorf("last speech packet %v after its frame was fed", last.Sub(fed))
	}
}

// opusSilence returns real Opus packets from the downlink encoder.
func opusSilence(t *testing.T, n int) [][]byte {
	t.Helper()
	cmd := exec.Command("ffmpeg", downlinkEncoderArgs(downRate)...)
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		_, _ = stdin.Write(make([]byte, (downRate/50*2)*n))
		_ = stdin.Close()
	}()
	var pkts [][]byte
	_ = ReadOggOpusPackets(stdout, func(p []byte) error { pkts = append(pkts, p); return nil })
	_ = cmd.Wait()
	return pkts
}

// The phone's speech must reach pa-voice as it is spoken, not after ffmpeg
// has buffered seconds of it to probe the stream.
func TestUplinkDecoderEmitsPCMPromptly(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	pkts := opusSilence(t, 60)
	cmd := exec.Command("ffmpeg", uplinkDecoderArgs...)
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Wait() }()
	ow, err := NewOggOpusWriter(stdin, 1, 1, 48000)
	if err != nil {
		t.Fatal(err)
	}
	var got atomic.Int64
	go func() {
		buf := make([]byte, 640)
		for {
			n, err := stdout.Read(buf)
			got.Add(int64(n))
			if err != nil {
				return
			}
		}
	}()
	for _, p := range pkts[:50] {
		_ = ow.WritePacket(p, 960)
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(150 * time.Millisecond)
	ms := got.Load() / 32 // 16 kHz mono s16le
	_ = stdin.Close()
	if ms < 700 {
		t.Fatalf("only %d ms of 1000 ms decoded while the call was live", ms)
	}
}
