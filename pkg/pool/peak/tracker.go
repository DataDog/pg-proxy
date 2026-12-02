// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package peak

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// BucketWidth is the span of one bucket of the trailing window.
	BucketWidth = 2 * time.Second
	// Buckets is the number of buckets in the trailing window, counting the
	// current, partly elapsed one.
	Buckets = 8
	// Window is the shortest span a peak covers: the full buckets before the
	// current one. It is longer than the 10-second flush interval of a
	// DogStatsD agent, so every flush sees each burst at least once.
	Window = (Buckets - 1) * BucketWidth
)

// countedKey marks, in a connection's pgconn.CustomData, the Tracker that
// counted it as acquired. Release decrements only connections the same
// Tracker marked, so connections the pool took without Acquire never make
// the count negative.
const countedKey = "pg-proxy.pool.peak.counted"

// Tracker counts the connections a pool has handed out and not yet taken back,
// and the highest count over the trailing [Window]. It is safe for concurrent
// use. Install it with [Tracker.Tracer].
//
// One Tracker may serve several pools, for example the pools a caller swaps
// between, as long as each connection is released to the pool that handed it
// out.
type Tracker struct {
	current atomic.Int64
	// slots is a ring of buckets. Each holds the bucket's epoch in its high
	// 32 bits and the highest count recorded in that epoch in its low 32 bits.
	// Epochs start at 1, so a zero slot was never written.
	slots   [Buckets]atomic.Uint64
	elapsed func() time.Duration

	countersMu     sync.Mutex
	countersSource any
	countersLast   map[string]int64
}

// Snapshot is a Tracker's state at one moment.
type Snapshot struct {
	// Current is the number of connections handed out and not yet released.
	Current int64
	// Peak is the highest Current over at least the trailing Window,
	// including Current itself.
	Peak int64
}

// New returns a Tracker with no connections counted.
func New() *Tracker {
	start := time.Now()
	return newTracker(func() time.Duration { return time.Since(start) })
}

// newTracker returns a Tracker that reads monotonic time since its start
// from elapsed.
func newTracker(elapsed func() time.Duration) *Tracker {
	return &Tracker{elapsed: elapsed}
}

// Snapshot returns the current count and the peak over the trailing Window.
func (t *Tracker) Snapshot() Snapshot {
	current := max(t.current.Load(), 0)
	snapshot := Snapshot{Current: current, Peak: current}
	now := t.epoch()
	for i := range t.slots {
		epoch, value := unpack(t.slots[i].Load())
		// A slot newer than now was written after this read began; its value
		// is current, so it counts.
		if epoch == 0 || epoch+Buckets-1 < now {
			continue
		}
		snapshot.Peak = max(snapshot.Peak, int64(value))
	}
	return snapshot
}

// Delta returns how much the cumulative counter name grew since the previous
// call with the same source. source identifies what the counter is read from,
// such as the pool whose statistics hold it. When source changes, the values
// stored for the previous source are dropped and the first call for the new
// source returns its whole cumulative value. A value lower than the previous
// one means the counter restarted, so Delta returns it whole.
//
// A Tracker keeps the values of one source at a time. Callers that export
// several live pools sharing a Tracker must keep their own previous values.
func (t *Tracker) Delta(source any, name string, cumulative int64) int64 {
	t.countersMu.Lock()
	defer t.countersMu.Unlock()
	if t.countersLast == nil || t.countersSource != source {
		t.countersSource = source
		t.countersLast = make(map[string]int64)
	}
	last, seen := t.countersLast[name]
	t.countersLast[name] = cumulative
	if !seen || cumulative < last {
		return cumulative
	}
	return cumulative - last
}

// acquired counts the connection whose pgconn.CustomData is data, unless this
// Tracker already counts it.
func (t *Tracker) acquired(data map[string]any) {
	if data == nil {
		return
	}
	if marker, _ := data[countedKey].(*Tracker); marker == t {
		return
	}
	data[countedKey] = t
	t.record(t.current.Add(1))
}

// released stops counting the connection whose pgconn.CustomData is data, if
// this Tracker counts it. The count before the release is recorded, so a
// connection held through several buckets stays in the peak for a full Window
// after it is released.
func (t *Tracker) released(data map[string]any) {
	if data == nil {
		return
	}
	if marker, _ := data[countedKey].(*Tracker); marker != t {
		return
	}
	// Assigning to the existing key, rather than deleting it, keeps release
	// free of map growth.
	data[countedKey] = nil
	t.record(t.current.Add(-1) + 1)
}

// record raises the current bucket's value to count.
func (t *Tracker) record(count int64) {
	value := uint32(min(max(count, 0), math.MaxUint32))
	epoch := t.epoch()
	slot := &t.slots[epoch%Buckets]
	for {
		old := slot.Load()
		oldEpoch, oldValue := unpack(old)
		switch {
		case oldEpoch > epoch:
			// A bucket at least Buckets epochs later reuses the slot, so
			// this write is already outside every reader's window.
			return
		case oldEpoch == epoch && oldValue >= value:
			return
		}
		if slot.CompareAndSwap(old, pack(epoch, value)) {
			return
		}
	}
}

func (t *Tracker) epoch() uint32 {
	return uint32(t.elapsed()/BucketWidth) + 1
}

func pack(epoch, value uint32) uint64 {
	return uint64(epoch)<<32 | uint64(value)
}

func unpack(slot uint64) (epoch, value uint32) {
	return uint32(slot >> 32), uint32(slot)
}
