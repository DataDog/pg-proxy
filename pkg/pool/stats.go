// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"fmt"

	pgproxy "github.com/DataDog/pg-proxy"
)

// ExportPoolStats emits the standard connection-pool metrics for one export
// of a pool: gauges from stats.Stat, peak and drift gauges when stats.Tracked
// is set, and counts of stats.Changes.
func ExportPoolStats(stats PoolStats, tags []string, isDirectPool bool) {
	tags = append(tags, fmt.Sprintf("direct_pool:%t", isDirectPool))
	metrics := pgproxy.Metrics()
	stat := stats.Stat

	_ = metrics.Gauge("pg_proxy.connections.pool_total", float64(stat.TotalConns()), tags, 1)
	_ = metrics.Gauge("pg_proxy.connections.pool_acquired", float64(stat.AcquiredConns()), tags, 1)
	_ = metrics.Gauge("pg_proxy.connections.pool_acquired_total", float64(stat.AcquireCount()), tags, 1)
	_ = metrics.Gauge("pg_proxy.connections.pool_idle", float64(stat.IdleConns()), tags, 1)
	_ = metrics.Gauge("pg_proxy.connections.pool_constructing", float64(stat.ConstructingConns()), tags, 1)
	_ = metrics.Gauge("pg_proxy.connections.pool_max", float64(stat.MaxConns()), tags, 1)

	if tracked := stats.Tracked; tracked != nil {
		_ = metrics.Gauge("pg_proxy.connections.pool_acquired_peak", float64(tracked.Peak), tags, 1)
		drift := tracked.Current - int64(tracked.AcquiredConns)
		_ = metrics.Gauge("pg_proxy.connections.pool_acquired_tracked_drift", float64(drift), tags, 1)
	}
	_ = metrics.Count("pg_proxy.connections.pool_acquire_canceled", stats.Changes.CanceledAcquires, tags, 1)
	if waits := stats.Changes.GateWaits; waits != nil {
		_ = metrics.Count("pg_proxy.connections.pool_virtual_limit_waits", waits.Acquires, tags, 1)
		_ = metrics.Count("pg_proxy.connections.pool_virtual_limit_wait_ms", waits.WaitTime.Milliseconds(), tags, 1)
	}
}
