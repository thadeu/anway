package manager

import (
	"slices"
	"sync"
	"time"
)

// pushSamples is how many recent pushes the server keeps for PushStats. The
// memory is fixed, whatever the push rate.
const pushSamples = 2048

// pushWindow is the time that PushStats looks back.
const pushWindow = time.Minute

type pushSample struct {
	at    time.Time
	took  time.Duration
	bytes int
	jobs  int
	bulk  bool
}

// pushes keeps the last pushSamples pushes in a ring.
type pushes struct {
	mu      sync.Mutex
	samples [pushSamples]pushSample
	next    int
	count   int
}

// PushStats is the push latency of the last minute: the time from the read
// of the command to the synced write, for PUSH and PUSHB.
type PushStats struct {
	Commands  int     `json:"commands"`
	Jobs      int     `json:"jobs"`
	Bulk      int     `json:"bulk"`
	P50Ms     float64 `json:"p50_ms"`
	P99Ms     float64 `json:"p99_ms"`
	MaxMs     float64 `json:"max_ms"`
	AvgBytes  int     `json:"avg_bytes"`
	MaxBytes  int     `json:"max_bytes"`
	WindowSec int     `json:"window_seconds"`
}

func (p *pushes) add(sample pushSample) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.samples[p.next] = sample
	p.next = (p.next + 1) % pushSamples

	if p.count < pushSamples {
		p.count++
	}
}

func (p *pushes) stats(now time.Time) PushStats {
	p.mu.Lock()
	recent := make([]pushSample, 0, p.count)

	for i := 0; i < p.count; i++ {
		sample := p.samples[i]

		if now.Sub(sample.at) <= pushWindow {
			recent = append(recent, sample)
		}
	}

	p.mu.Unlock()

	stats := PushStats{WindowSec: int(pushWindow.Seconds())}

	if len(recent) == 0 {
		return stats
	}

	took := make([]time.Duration, len(recent))
	totalBytes := 0

	for i, sample := range recent {
		took[i] = sample.took
		stats.Jobs += sample.jobs
		totalBytes += sample.bytes
		stats.MaxBytes = max(stats.MaxBytes, sample.bytes)

		if sample.bulk {
			stats.Bulk++
		}
	}

	slices.Sort(took)

	stats.Commands = len(recent)
	stats.P50Ms = milliseconds(took[len(took)/2])
	stats.P99Ms = milliseconds(took[min(len(took)-1, len(took)*99/100)])
	stats.MaxMs = milliseconds(took[len(took)-1])
	stats.AvgBytes = totalBytes / len(recent)

	return stats
}

func milliseconds(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}

// RecordPush keeps the time of one PUSH or PUSHB, from the read of the command
// to the synced write, and the size of its payload.
func (m *Manager) RecordPush(took time.Duration, bytes, jobs int, bulk bool) {
	m.pushes.add(pushSample{at: time.Now(), took: took, bytes: bytes, jobs: jobs, bulk: bulk})
}

// PushStats returns the push latency of the last minute.
func (m *Manager) PushStats() PushStats {
	return m.pushes.stats(time.Now())
}
