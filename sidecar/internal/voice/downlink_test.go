package voice

import (
	"encoding/binary"
	"testing"
)

const downRate = 24000
const samplesPerMs = downRate / 1000
const fadeSamples = downRate / 200

func pcmOf(samples int, value int16) []byte {
	b := make([]byte, samples*2)
	for i := 0; i < samples; i++ {
		binary.LittleEndian.PutUint16(b[i*2:], uint16(value))
	}
	return b
}

func frame(epoch, seq uint32, id string, samples int, value int16) DownlinkAudioFrame {
	return DownlinkAudioFrame{Epoch: epoch, Seq: seq, OutputID: id, PCM: pcmOf(samples, value)}
}

func render(q *playbackQueue, frames int) ([]int16, []PlaybackReport) {
	var all []int16
	var reports []PlaybackReport
	buf := make([]int16, q.rate/50)
	for i := 0; i < frames; i++ {
		reports = append(reports, q.Render(buf)...)
		all = append(all, buf...)
	}
	return all, reports
}

func TestPlaybackPlaysInRealTimeAndReportsEnd(t *testing.T) {
	q := newPlaybackQueue(downRate)
	q.Reset(3)
	q.Start(3, "a")
	// A whole second of speech arrives at once, as pa-voice sends it.
	q.Push(frame(3, 0, "a", downRate, 1000))
	q.End(3, "a")

	out, reports := render(q, 25) // 500 ms
	if out[0] != 1000 || out[len(out)-1] != 1000 {
		t.Fatalf("expected speech while queued, got %d..%d", out[0], out[len(out)-1])
	}
	for _, r := range reports {
		if r.Ended {
			t.Fatalf("ended after only 500 ms: %+v", r)
		}
	}
	if len(reports) == 0 || reports[len(reports)-1].PlayedMs != 500 {
		t.Fatalf("expected progress at 500 ms, got %+v", reports)
	}

	out, reports = render(q, 30) // the rest plus 100 ms of silence
	last := reports[len(reports)-1]
	if !last.Ended || last.PlayedMs != 1000 || last.OutputID != "a" || last.Epoch != 3 {
		t.Fatalf("expected ended at 1000 ms, got %+v", last)
	}
	if out[len(out)-1] != 0 {
		t.Fatalf("expected silence after the output, got %d", out[len(out)-1])
	}
}

func TestPlaybackBuffersBeforeStartingAndAfterUnderrun(t *testing.T) {
	q := newPlaybackQueue(downRate)
	q.Push(frame(0, 0, "a", 20*samplesPerMs, 500))
	out, _ := render(q, 1)
	if out[0] != 0 {
		t.Fatalf("should wait for %d ms of audio before playing", startBufferMs)
	}
	q.Push(frame(0, 1, "a", 60*samplesPerMs, 500))
	out, _ = render(q, 4)
	if out[0] != 500 || out[len(out)-1] != 500 {
		t.Fatalf("expected playback once buffered")
	}
	// Seq must increase: a replay of seq 1 is ignored.
	q.Push(frame(0, 1, "a", 60*samplesPerMs, 700))
	out, _ = render(q, 2)
	if out[len(out)-1] != 0 {
		t.Fatalf("expected underrun silence, duplicate seq should be dropped")
	}
}

func TestFlushDropsOldEpochAndReportsProgress(t *testing.T) {
	q := newPlaybackQueue(downRate)
	q.Push(frame(0, 0, "a", downRate, 1000))
	render(q, 10) // 200 ms heard
	reports := q.Flush(1)
	if len(reports) != 1 || reports[0].Ended || reports[0].PlayedMs != 200 || reports[0].Epoch != 0 {
		t.Fatalf("expected final old-epoch progress, got %+v", reports)
	}
	q.Push(frame(0, 1, "a", downRate, 1000)) // stale epoch
	out, _ := render(q, 5)
	if out[len(out)-1] != 0 {
		t.Fatalf("stale audio played after flush")
	}
	// The interrupted waveform fades out over 5 ms instead of clicking.
	if out[0] <= 0 || out[0] > 1000 || out[fadeSamples] != 0 {
		t.Fatalf("expected a short fade from the last level, got %d then %d", out[0], out[fadeSamples])
	}
	q.Push(frame(1, 0, "b", 100*samplesPerMs, 800))
	out, _ = render(q, 1)
	if out[len(out)-1] != 800 {
		t.Fatalf("new epoch audio should play, got %d", out[len(out)-1])
	}
}

func TestDuckRampsGainDownAndBack(t *testing.T) {
	q := newPlaybackQueue(downRate)
	q.Push(frame(0, 0, "a", downRate, 10000))
	q.End(0, "a")
	render(q, 1)
	q.Duck(true)
	out, _ := render(q, 2)
	if got := out[len(out)-1]; got != 2000 {
		t.Fatalf("ducked level = %d, want 2000", got)
	}
	q.Duck(false)
	out, _ = render(q, 2)
	if got := out[len(out)-1]; got != 10000 {
		t.Fatalf("restored level = %d, want 10000", got)
	}
}

func TestHandleVoiceTextKeepsPlaybackControlOnHost(t *testing.T) {
	s := &Session{}
	b := &Bridge{}
	cases := []struct {
		raw     string
		forward bool
	}{
		{`{"type":"hello.ok","epoch":4,"outputRate":16000}`, true},
		{`{"type":"caption","role":"assistant","text":"hi"}`, true},
		{`{"type":"state","connection":"live","floor":"user"}`, true},
		{`{"type":"output.start","epoch":4,"outputId":"o"}`, false},
		{`{"type":"output.end","epoch":4,"outputId":"o"}`, false},
		{`{"type":"duck","on":true}`, false},
		{`{"type":"flush","epoch":5}`, false},
	}
	for _, c := range cases {
		if got := b.handleVoiceText(s, []byte(c.raw)); got != c.forward {
			t.Errorf("%s: forward=%v, want %v", c.raw, got, c.forward)
		}
	}
	if s.playback.rate != 16000 {
		t.Fatalf("playback rate = %d, want 16000", s.playback.rate)
	}
	if s.playback.epoch != 5 {
		t.Fatalf("epoch = %d, want 5", s.playback.epoch)
	}
}
