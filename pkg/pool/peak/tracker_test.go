// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package peak

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeClock is monotonic time since a Tracker started, set by the test.
type fakeClock struct{ now atomic.Int64 }

func (c *fakeClock) elapsed() time.Duration { return time.Duration(c.now.Load()) }
func (c *fakeClock) set(d time.Duration)    { c.now.Store(int64(d)) }

func newTestTracker() (*Tracker, *fakeClock) {
	clock := &fakeClock{}
	return newTracker(clock.elapsed), clock
}

// connections returns n stand-ins for pgconn.CustomData maps.
func connections(n int) []map[string]any {
	conns := make([]map[string]any, n)
	for i := range conns {
		conns[i] = map[string]any{}
	}
	return conns
}

func TestNewTrackerIsEmpty(t *testing.T) {
	assert.Equal(t, Snapshot{}, New().Snapshot())
}

func TestPeakCoversBurstBetweenSnapshots(t *testing.T) {
	tracker, clock := newTestTracker()
	conns := connections(5)

	clock.set(100 * time.Millisecond)
	for _, conn := range conns {
		tracker.acquired(conn)
	}
	clock.set(300 * time.Millisecond)
	for _, conn := range conns {
		tracker.released(conn)
	}

	clock.set(2 * time.Second)
	assert.Equal(t, Snapshot{Current: 0, Peak: 5}, tracker.Snapshot())
}

func TestPeakIncludesConnectionsHeldWithoutEvents(t *testing.T) {
	tracker, clock := newTestTracker()
	for _, conn := range connections(4) {
		tracker.acquired(conn)
	}

	// No acquire or release happens for longer than the window, so no bucket
	// records the count; the live count must keep the peak.
	clock.set(16 * time.Second)
	assert.Equal(t, Snapshot{Current: 4, Peak: 4}, tracker.Snapshot())
}

func TestReleasedLongHoldStaysInPeakForWindow(t *testing.T) {
	tracker, clock := newTestTracker()
	conns := connections(6)
	for _, conn := range conns {
		tracker.acquired(conn)
	}
	clock.set(10 * time.Second)
	for _, conn := range conns {
		tracker.released(conn)
	}

	clock.set(17 * time.Second)
	assert.Equal(t, Snapshot{Current: 0, Peak: 6}, tracker.Snapshot(),
		"the release must record the count it released from")

	// The release happened in the bucket [10s, 12s); it leaves the window
	// once Buckets newer buckets have started.
	clock.set(26*time.Second - time.Nanosecond)
	assert.Equal(t, int64(6), tracker.Snapshot().Peak)
	clock.set(26 * time.Second)
	assert.Equal(t, Snapshot{}, tracker.Snapshot())
}

func TestPeakLastsAtLeastWindowAtEveryOffset(t *testing.T) {
	for _, offset := range []time.Duration{
		0, time.Nanosecond, 500 * time.Millisecond, BucketWidth / 2, BucketWidth - time.Nanosecond,
	} {
		t.Run(offset.String(), func(t *testing.T) {
			tracker, clock := newTestTracker()
			conn := map[string]any{}
			at := 40*time.Second + offset
			clock.set(at)
			tracker.acquired(conn)
			tracker.released(conn)

			clock.set(at + Window)
			assert.Equal(t, int64(1), tracker.Snapshot().Peak, "peak must cover at least Window")
			clock.set(at + Window + BucketWidth)
			assert.Equal(t, int64(0), tracker.Snapshot().Peak, "peak must not outlive Window by a full bucket")
		})
	}
}

func TestSlotReuseReplacesExpiredBucket(t *testing.T) {
	tracker, clock := newTestTracker()
	conns := connections(5)
	for _, conn := range conns {
		tracker.acquired(conn)
	}
	for _, conn := range conns {
		tracker.released(conn)
	}

	// Buckets later, the same slot holds a new epoch; its old, higher value
	// must not carry over.
	clock.set(Buckets * BucketWidth)
	tracker.acquired(conns[0])
	tracker.acquired(conns[1])
	assert.Equal(t, Snapshot{Current: 2, Peak: 2}, tracker.Snapshot())
	tracker.released(conns[0])
	tracker.released(conns[1])
	assert.Equal(t, Snapshot{Current: 0, Peak: 2}, tracker.Snapshot())
}

func TestDelayedWriteDoesNotOverwriteNewerBucket(t *testing.T) {
	tracker, clock := newTestTracker()
	now := (Buckets + 3) * BucketWidth
	clock.set(now)
	tracker.record(2)

	// A writer that read the clock Buckets epochs earlier maps to the same
	// slot. Its write is outside the window and must be dropped.
	clock.set(now - Buckets*BucketWidth)
	tracker.record(9)

	clock.set(now)
	assert.Equal(t, int64(2), tracker.Snapshot().Peak)
}

func TestReleaseOfUncountedConnectionIsIgnored(t *testing.T) {
	tracker, _ := newTestTracker()
	tracker.released(map[string]any{})
	tracker.released(nil)
	tracker.acquired(nil)
	assert.Equal(t, Snapshot{}, tracker.Snapshot())

	// A connection taken without Acquire, such as by AcquireAllIdle, is
	// returned through Release without having been counted.
	counted := map[string]any{}
	tracker.acquired(counted)
	tracker.released(map[string]any{})
	assert.Equal(t, Snapshot{Current: 1, Peak: 1}, tracker.Snapshot())
}

func TestConnectionIsCountedOnce(t *testing.T) {
	tracker, _ := newTestTracker()
	conn := map[string]any{}
	tracker.acquired(conn)
	tracker.acquired(conn)
	assert.Equal(t, int64(1), tracker.Snapshot().Current)
	tracker.released(conn)
	tracker.released(conn)
	assert.Equal(t, int64(0), tracker.Snapshot().Current)
}

func TestReacquiredConnectionIsCountedAgain(t *testing.T) {
	tracker, _ := newTestTracker()
	conn := map[string]any{"instance_id": "10.0.0.1"}
	for range 3 {
		tracker.acquired(conn)
		assert.Equal(t, int64(1), tracker.Snapshot().Current)
		tracker.released(conn)
		assert.Equal(t, int64(0), tracker.Snapshot().Current)
	}
	assert.Equal(t, "10.0.0.1", conn["instance_id"], "other connection metadata must be kept")
}

func TestConnectionCountedByAnotherTrackerIsNotReleasedHere(t *testing.T) {
	first, _ := newTestTracker()
	second, _ := newTestTracker()
	conn := map[string]any{}
	first.acquired(conn)
	second.released(conn)
	assert.Equal(t, int64(1), first.Snapshot().Current)
	assert.Equal(t, int64(0), second.Snapshot().Current)
}

func TestDelta(t *testing.T) {
	tracker := New()
	poolA, poolB := new(int), new(int)

	assert.Equal(t, int64(5), tracker.Delta(poolA, "canceled", 5), "first call returns the whole value")
	assert.Equal(t, int64(0), tracker.Delta(poolA, "canceled", 5))
	assert.Equal(t, int64(3), tracker.Delta(poolA, "canceled", 8))
	assert.Equal(t, int64(4), tracker.Delta(poolA, "waits", 4), "counters are independent")

	assert.Equal(t, int64(2), tracker.Delta(poolB, "canceled", 2), "a new source starts from zero")
	assert.Equal(t, int64(8), tracker.Delta(poolA, "canceled", 8), "a dropped source starts again from zero")
	assert.Equal(t, int64(1), tracker.Delta(poolA, "canceled", 1), "a restarted counter returns its whole value")
}

// TestConcurrentAcquireReleaseAcrossBuckets runs acquires and releases while
// the clock crosses bucket and slot-reuse boundaries. Run it with -race.
func TestConcurrentAcquireReleaseAcrossBuckets(t *testing.T) {
	tracker, clock := newTestTracker()
	const workers = 16
	const rounds = 2000

	stop := make(chan struct{})
	var clockDone sync.WaitGroup
	clockDone.Add(1)
	go func() {
		defer clockDone.Done()
		var now time.Duration
		for {
			select {
			case <-stop:
				return
			default:
			}
			now += BucketWidth / 3
			clock.set(now)
			if snapshot := tracker.Snapshot(); snapshot.Peak > workers {
				t.Errorf("snapshot out of range: %+v", snapshot)
				return
			}
		}
	}()

	var all sync.WaitGroup
	for range workers {
		all.Add(1)
		go func() {
			defer all.Done()
			conn := map[string]any{}
			for range rounds {
				tracker.acquired(conn)
				tracker.released(conn)
			}
		}()
	}
	all.Wait()
	close(stop)
	clockDone.Wait()

	assert.Equal(t, int64(0), tracker.Snapshot().Current)
}

// TestConcurrentHoldIsSeen holds every worker's connection at once, then
// releases them all; the peak must show all of them for the whole window.
func TestConcurrentHoldIsSeen(t *testing.T) {
	tracker, clock := newTestTracker()
	const workers = 32
	conns := connections(workers)

	var acquired, released sync.WaitGroup
	hold := make(chan struct{})
	for _, conn := range conns {
		acquired.Add(1)
		released.Add(1)
		go func() {
			defer released.Done()
			tracker.acquired(conn)
			acquired.Done()
			<-hold
			tracker.released(conn)
		}()
	}
	acquired.Wait()
	clock.set(3 * time.Second)
	close(hold)
	released.Wait()

	clock.set(3*time.Second + Window)
	require.Equal(t, Snapshot{Current: 0, Peak: workers}, tracker.Snapshot())
}

func TestAcquireReleaseDoesNotAllocate(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector changes allocation counts")
	}
	tracker := New()
	conn := map[string]any{"instance_id": "10.0.0.1"}
	tracker.acquired(conn) // The first acquire adds the marker's map entry.
	tracker.released(conn)
	allocs := testing.AllocsPerRun(1000, func() {
		tracker.acquired(conn)
		tracker.released(conn)
		_ = tracker.Snapshot()
	})
	assert.Zero(t, allocs)
}

func BenchmarkAcquireRelease(b *testing.B) {
	tracker := New()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		conn := map[string]any{"instance_id": "10.0.0.1"}
		for pb.Next() {
			tracker.acquired(conn)
			tracker.released(conn)
		}
	})
}

func BenchmarkSnapshot(b *testing.B) {
	tracker := New()
	b.ReportAllocs()
	for b.Loop() {
		_ = tracker.Snapshot()
	}
}
