package manager

import (
	"testing"
	"time"
)

func TestPushStatsLastMinute(t *testing.T) {
	var p pushes

	now := time.Now()

	p.add(pushSample{at: now.Add(-2 * time.Minute), took: time.Second, bytes: 1, jobs: 1})

	for n := 1; n <= 100; n++ {
		p.add(pushSample{at: now, took: time.Duration(n) * time.Millisecond, bytes: 1000, jobs: 2, bulk: n%2 == 0})
	}

	stats := p.stats(now)

	if stats.Commands != 100 || stats.Jobs != 200 || stats.Bulk != 50 {
		t.Fatalf("counts = %+v", stats)
	}

	if stats.P50Ms != 51 || stats.P99Ms != 100 || stats.MaxMs != 100 {
		t.Fatalf("latency = %+v", stats)
	}

	if stats.AvgBytes != 1000 {
		t.Fatalf("avg bytes = %d", stats.AvgBytes)
	}
}

func TestPushStatsRingKeepsFixedMemory(t *testing.T) {
	var p pushes

	now := time.Now()

	for range pushSamples * 3 {
		p.add(pushSample{at: now, took: time.Millisecond, jobs: 1})
	}

	if stats := p.stats(now); stats.Commands != pushSamples {
		t.Fatalf("commands = %d, want %d", stats.Commands, pushSamples)
	}
}
