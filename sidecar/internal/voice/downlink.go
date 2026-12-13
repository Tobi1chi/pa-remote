package voice

import (
	"encoding/binary"
	"sync"
)

// Downlink playback queue for pa-voice audio.
//
// pa-voice streams TTS PCM much faster than real time and expects the peer to
// buffer it, play it at the right speed, drop it on "flush", lower it on
// "duck" and report progress with "playback" events. The browser client does
// this in packages/web/lib/playback.js; this is the same logic for the
// WebRTC bridge, where the "speaker" is the Opus encoder fed every 20 ms.

const (
	startBufferMs = 60
	duckedGain    = 0.2
)

// PlaybackReport is the pa-voice "playback" peer event.
type PlaybackReport struct {
	Type     string  `json:"type"`
	Epoch    uint32  `json:"epoch"`
	OutputID string  `json:"outputId"`
	PlayedMs float64 `json:"playedMs"`
	Ended    bool    `json:"ended"`
}

type queuedOutput struct {
	id      string
	pcm     []int16
	played  int
	end     bool
	ready   bool
	lastSeq int64
}

type playbackQueue struct {
	rate        int // negotiated pa-voice PCM samples per second
	mu          sync.Mutex
	epoch       uint32
	outputs     map[string]*queuedOutput
	order       []*queuedOutput
	completed   map[string]bool
	gain        float64
	target      float64
	last        float64
	fadeFrom    float64
	fadeLeft    int
	untilReport int
}

func newPlaybackQueue(rate int) *playbackQueue {
	return &playbackQueue{
		rate:        rate,
		outputs:     map[string]*queuedOutput{},
		completed:   map[string]bool{},
		gain:        1,
		target:      1,
		untilReport: rate / 10,
	}
}

func (q *playbackQueue) outputFor(epoch uint32, id string) *queuedOutput {
	if epoch != q.epoch || id == "" || q.completed[id] {
		return nil
	}
	o := q.outputs[id]
	if o == nil {
		o = &queuedOutput{id: id, lastSeq: -1}
		q.outputs[id] = o
		q.order = append(q.order, o)
	}
	return o
}

func (q *playbackQueue) report(o *queuedOutput, ended bool) PlaybackReport {
	q.untilReport = q.rate / 10
	return PlaybackReport{
		Type: "playback", Epoch: q.epoch, OutputID: o.id,
		PlayedMs: float64(o.played) * 1000 / float64(q.rate), Ended: ended,
	}
}

// Reset adopts the epoch announced by hello.ok and drops anything queued.
func (q *playbackQueue) Reset(epoch uint32) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.epoch = epoch
	q.outputs = map[string]*queuedOutput{}
	q.order = nil
	q.completed = map[string]bool{}
}

func (q *playbackQueue) Start(epoch uint32, id string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.outputFor(epoch, id)
}

func (q *playbackQueue) Push(f DownlinkAudioFrame) {
	q.mu.Lock()
	defer q.mu.Unlock()
	o := q.outputFor(f.Epoch, f.OutputID)
	if o == nil || int64(f.Seq) <= o.lastSeq || len(f.PCM) < 2 {
		return
	}
	o.lastSeq = int64(f.Seq)
	n := len(f.PCM) / 2
	for i := 0; i < n; i++ {
		o.pcm = append(o.pcm, int16(binary.LittleEndian.Uint16(f.PCM[i*2:])))
	}
}

func (q *playbackQueue) End(epoch uint32, id string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if o := q.outputFor(epoch, id); o != nil {
		o.end = true
	}
}

// Flush drops queued audio for an older epoch. It returns the final progress
// of the output that was playing so pa-voice knows how much was heard.
func (q *playbackQueue) Flush(next uint32) []PlaybackReport {
	q.mu.Lock()
	defer q.mu.Unlock()
	if next < q.epoch {
		return nil
	}
	var out []PlaybackReport
	if len(q.order) > 0 {
		cur := q.order[0]
		out = append(out, q.report(cur, cur.end && len(cur.pcm) == 0))
	}
	q.fadeFrom = q.last
	q.fadeLeft = q.rate / 200
	q.outputs = map[string]*queuedOutput{}
	q.order = nil
	if next != q.epoch {
		q.completed = map[string]bool{}
	}
	q.epoch = next
	return out
}

func (q *playbackQueue) Duck(on bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if on {
		q.target = duckedGain
	} else {
		q.target = 1
	}
}

func (q *playbackQueue) finish(o *queuedOutput) PlaybackReport {
	q.order = q.order[1:]
	delete(q.outputs, o.id)
	q.completed[o.id] = true
	return q.report(o, true)
}

// Render fills dst with the next len(dst) samples (silence when idle) and
// returns any playback reports produced while doing so.
func (q *playbackQueue) Render(dst []int16) []PlaybackReport {
	q.mu.Lock()
	defer q.mu.Unlock()
	var reports []PlaybackReport
	fadeSamples := float64(q.rate / 200)
	gainStep := 0.8 / float64(q.rate/50)
	for i := range dst {
		if d := q.target - q.gain; d > 0 {
			q.gain += min(gainStep, d)
		} else if d < 0 {
			q.gain -= min(gainStep, -d)
		}
		if q.fadeLeft > 0 {
			q.fadeLeft--
			q.last = q.fadeFrom * float64(q.fadeLeft) / fadeSamples
			dst[i] = int16(q.last)
			continue
		}
		for len(q.order) > 0 && q.order[0].end && len(q.order[0].pcm) == 0 {
			reports = append(reports, q.finish(q.order[0]))
		}
		value := 0.0
		if len(q.order) > 0 {
			o := q.order[0]
			if o.end || len(o.pcm) >= startBufferMs*q.rate/1000 {
				o.ready = true
			}
			if o.ready && len(o.pcm) > 0 {
				value = float64(o.pcm[0])
				o.pcm = o.pcm[1:]
				o.played++
				if len(o.pcm) == 0 {
					if o.end {
						reports = append(reports, q.finish(o))
					} else {
						o.ready = false // underrun: buffer again before resuming
					}
				}
			}
			if _, live := q.outputs[o.id]; live {
				q.untilReport--
				if q.untilReport <= 0 {
					reports = append(reports, q.report(o, false))
				}
			}
		}
		q.last = value * q.gain
		dst[i] = int16(q.last)
	}
	return reports
}
