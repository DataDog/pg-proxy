// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	pgproxy "github.com/DataDog/pg-proxy"
	"github.com/DataDog/pg-proxy/pkg/pool/peak"
)

// ExportPoolStats emits the standard connection-pool gauges for a pgxpool.Stat.
func ExportPoolStats(stats *pgxpool.Stat, tags []string, isDirectPool bool) {
	exportPoolStats(stats, tags, isDirectPool, stats.MaxConns(), nil)
}

// ExportResizablePoolStats preserves pool_max as the enforced limit, not the physical ceiling.
func ExportResizablePoolStats(stats *pgxpool.Stat, tags []string, isDirectPool bool, virtualLimit int32) {
	exportPoolStats(stats, tags, isDirectPool, virtualLimit, nil)
}

// ExportPoolStatsWithPeak emits the standard connection-pool gauges, preserving
// pool_max as enforcedLimit when positive, and when tracker is non-nil also
// emits pool_acquired_peak and pool_acquired_tracked with the same tags.
func ExportPoolStatsWithPeak(stats *pgxpool.Stat, tags []string, isDirectPool bool, enforcedLimit int32, tracker *peak.Tracker) {
	poolMax := stats.MaxConns()
	if enforcedLimit > 0 {
		poolMax = enforcedLimit
	}
	exportPoolStats(stats, tags, isDirectPool, poolMax, tracker)
}

func exportPoolStats(stats *pgxpool.Stat, tags []string, isDirectPool bool, maxConns int32, tracker *peak.Tracker) {
	tags = append(tags[:len(tags):len(tags)], fmt.Sprintf("direct_pool:%t", isDirectPool))
	metrics := pgproxy.Metrics()

	_ = metrics.Gauge("pg_proxy.connections.pool_total", float64(stats.TotalConns()), tags, 1)
	_ = metrics.Gauge("pg_proxy.connections.pool_acquired", float64(stats.AcquiredConns()), tags, 1)
	_ = metrics.Gauge("pg_proxy.connections.pool_acquired_total", float64(stats.AcquireCount()), tags, 1)
	_ = metrics.Gauge("pg_proxy.connections.pool_idle", float64(stats.IdleConns()), tags, 1)
	_ = metrics.Gauge("pg_proxy.connections.pool_constructing", float64(stats.ConstructingConns()), tags, 1)
	_ = metrics.Gauge("pg_proxy.connections.pool_max", float64(maxConns), tags, 1)
	if tracker != nil {
		// The tracker counts only connections handed out by Acquire, not pgx
		// health checks or Resizable's idle sweep (and TraceRelease runs before
		// Resizable's async AfterRelease returns the connection), so both
		// values can be below pool_acquired. pool_acquired_tracked staying
		// above pool_acquired across exports means the tracker's count leaked,
		// with one exception: a replica pool's tracker spans its swaps, while
		// stats come from the current pool only. Until a replaced pool's
		// connections are released, tracked can exceed pool_acquired, and the
		// peak can exceed pool_max for up to peak.Window longer.
		snapshot := tracker.Snapshot()
		_ = metrics.Gauge("pg_proxy.connections.pool_acquired_peak", float64(snapshot.Peak), tags, 1)
		_ = metrics.Gauge("pg_proxy.connections.pool_acquired_tracked", float64(snapshot.Current), tags, 1)
	}
}
