// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/DataDog/pg-proxy/pkg/pool/peak"
	"github.com/DataDog/pg-proxy/pkg/pool/resizable"
)

// PoolStats is what one export reports for a pool.
type PoolStats struct {
	// Stat is pgxpool's statistics for the pool currently in use.
	Stat *pgxpool.Stat
	// Tracked is set when the pool reports to a peak.Tracker.
	Tracked *TrackedConns
	// Changes holds how much the pool's counters grew since its previous
	// export.
	Changes StatChanges
}

// TrackedConns compares a peak.Tracker's count with pgxpool's.
type TrackedConns struct {
	peak.Snapshot
	// AcquiredConns is pgxpool's count of acquired connections, summed over
	// every pool in the export that reports to the same tracker. After a
	// ReplicaPool swap these are the current pool and the replaced pools that
	// are still closing. Current minus AcquiredConns is the tracker's drift.
	AcquiredConns int32
}

// StatChanges holds counter growth since the previous export of a pool. The
// first export of a pool reports its whole count.
type StatChanges struct {
	// CanceledAcquires is the number of acquisitions that ended because their
	// context ended: pgxpool's CanceledAcquireCount plus, for a pool that
	// reports gate waits, the acquisitions canceled while waiting for
	// capacity, which pgxpool does not count.
	CanceledAcquires int64
	// GateWaits is set when a pool in the export is a resizable.GateWaitSource.
	GateWaits *GateWaitChanges
}

// GateWaitChanges is the growth of resizable.GateWaits since the previous
// export.
type GateWaitChanges struct {
	// Acquires is the number of new acquisitions that waited for capacity.
	Acquires int64
	// WaitTime is the time spent waiting, in whole milliseconds.
	WaitTime time.Duration
}

func (c *StatChanges) add(other StatChanges) {
	c.CanceledAcquires += other.CanceledAcquires
	if other.GateWaits == nil {
		return
	}
	if c.GateWaits == nil {
		c.GateWaits = &GateWaitChanges{}
	}
	c.GateWaits.Acquires += other.GateWaits.Acquires
	c.GateWaits.WaitTime += other.GateWaits.WaitTime
}

// counterReading holds one pool's cumulative counters.
type counterReading struct {
	pgxCanceled    int64
	hasGate        bool
	gateAcquires   int64
	gateCanceled   int64
	gateWaitMillis int64
}

func readCounters(pool ConnectionPool, stat *pgxpool.Stat) counterReading {
	reading := counterReading{pgxCanceled: stat.CanceledAcquireCount()}
	if source, ok := pool.(resizable.GateWaitSource); ok {
		waits := source.GateWaits()
		reading.hasGate = true
		reading.gateAcquires = waits.Acquires
		reading.gateCanceled = waits.Canceled
		// Whole milliseconds of the running total, so differences lose no
		// remainder.
		reading.gateWaitMillis = waits.WaitTime.Milliseconds()
	}
	return reading
}

// poolCounters remembers the last reading of one pool. Its zero value has
// read nothing, so the first export reports the whole count. Each
// poolCounters belongs to one pool, whose counters only grow, so a smaller
// reading can only be a read out of step and counts as no growth.
type poolCounters struct {
	last counterReading
}

func (p *poolCounters) advance(reading counterReading) StatChanges {
	changes := StatChanges{
		CanceledAcquires: growth(p.last.pgxCanceled, reading.pgxCanceled) +
			growth(p.last.gateCanceled, reading.gateCanceled),
	}
	if reading.hasGate {
		changes.GateWaits = &GateWaitChanges{
			Acquires: growth(p.last.gateAcquires, reading.gateAcquires),
			WaitTime: time.Duration(growth(p.last.gateWaitMillis, reading.gateWaitMillis)) * time.Millisecond,
		}
	}
	p.last = reading
	return changes
}

func growth(last, current int64) int64 {
	return max(current-last, 0)
}

// readPoolStats reads one pool's statistics and advances its counters. It
// also returns the pool's tracker, if any.
func readPoolStats(pool ConnectionPool, stat *pgxpool.Stat, counters *poolCounters) (PoolStats, *peak.Tracker) {
	stats := PoolStats{Stat: stat, Changes: counters.advance(readCounters(pool, stat))}
	tracker := peak.FromPool(pool)
	if tracker != nil {
		stats.Tracked = &TrackedConns{Snapshot: tracker.Snapshot(), AcquiredConns: stat.AcquiredConns()}
	}
	return stats, tracker
}
