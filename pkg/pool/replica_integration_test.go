// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

//go:build integration

package pool

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/internal/itest"
	"github.com/DataDog/pg-proxy/pkg/pool/peak"
)

// TestReplicaPoolSwapCountsHeldConnectionsOnce swaps a replica pool whose
// pools share one tracker while connections from the replaced pool are still
// handed out.
func TestReplicaPoolSwapCountsHeldConnectionsOnce(t *testing.T) {
	ctx := context.Background()
	pg, err := itest.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate(context.Background())) })

	tracker := peak.New()
	var exports []PoolStats
	replica, err := NewReplicaPool(ReplicaPoolConfig{
		NewBasePool: func() (ConnectionPool, error) {
			config, err := pgxpool.ParseConfig(pg.URL("postgres"))
			if err != nil {
				return nil, err
			}
			config.MaxConns = 4
			config.ConnConfig.Tracer = tracker.Tracer(config.ConnConfig.Tracer)
			return pgxpool.NewWithConfig(ctx, config)
		},
		Hooks: ReplicaPoolHooks{ExportStats: func(stats PoolStats) { exports = append(exports, stats) }},
	})
	require.NoError(t, err)
	t.Cleanup(replica.ClosePools)
	export := func() PoolStats {
		replica.ExportDirectPoolStats()
		return exports[len(exports)-1]
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = replica.AcquireConnection(canceled)
	require.Error(t, err)
	old := []*pgxpool.Conn{acquireReplica(t, replica), acquireReplica(t, replica)}

	replica.Swap("test")
	current := acquireReplica(t, replica)
	stats := export()
	require.NotNil(t, stats.Tracked)
	assert.Equal(t, peak.Snapshot{Current: 3, Peak: 3}, stats.Tracked.Snapshot)
	assert.Equal(t, int32(3), stats.Tracked.AcquiredConns, "the replaced pool's connections are counted once")
	assert.Equal(t, int32(1), stats.Stat.AcquiredConns())

	for _, conn := range old {
		conn.Release()
	}
	require.Eventually(t, func() bool {
		export()
		replica.exportMu.Lock()
		defer replica.exportMu.Unlock()
		return len(replica.draining) == 0
	}, 5*time.Second, 10*time.Millisecond, "the replaced pool must close once its connections come back")
	stats = export()
	assert.Equal(t, peak.Snapshot{Current: 1, Peak: 3}, stats.Tracked.Snapshot)
	assert.Equal(t, int32(1), stats.Tracked.AcquiredConns)

	current.Release()
	stats = export()
	assert.Equal(t, peak.Snapshot{Current: 0, Peak: 3}, stats.Tracked.Snapshot)
	assert.Equal(t, int32(0), stats.Tracked.AcquiredConns)

	var canceledTotal int64
	for _, stats := range exports {
		require.GreaterOrEqual(t, stats.Changes.CanceledAcquires, int64(0))
		canceledTotal += stats.Changes.CanceledAcquires
	}
	assert.Equal(t, int64(1), canceledTotal, "the replaced pool's canceled acquire is reported once")
}

// TestReplicaPoolDriftCountsOnlyPoolsSharingTheTracker swaps between pools
// with their own trackers: connections held from the replaced pool belong to
// its tracker, not the current one.
func TestReplicaPoolDriftCountsOnlyPoolsSharingTheTracker(t *testing.T) {
	ctx := context.Background()
	pg, err := itest.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate(context.Background())) })

	var stats PoolStats
	replica, err := NewReplicaPool(ReplicaPoolConfig{
		NewBasePool: func() (ConnectionPool, error) {
			config, err := pgxpool.ParseConfig(pg.URL("postgres"))
			if err != nil {
				return nil, err
			}
			config.ConnConfig.Tracer = peak.New().Tracer(config.ConnConfig.Tracer)
			return pgxpool.NewWithConfig(ctx, config)
		},
		Hooks: ReplicaPoolHooks{ExportStats: func(exported PoolStats) { stats = exported }},
	})
	require.NoError(t, err)
	t.Cleanup(replica.ClosePools)

	old := acquireReplica(t, replica)
	t.Cleanup(old.Release)
	replica.Swap("test")
	replica.ExportDirectPoolStats()
	require.NotNil(t, stats.Tracked)
	assert.Equal(t, peak.Snapshot{}, stats.Tracked.Snapshot)
	assert.Equal(t, int32(0), stats.Tracked.AcquiredConns,
		"a replaced pool with another tracker must not count toward drift")
}

func acquireReplica(t *testing.T, replica *ReplicaPool) *pgxpool.Conn {
	t.Helper()
	conn, err := replica.AcquireConnection(context.Background())
	require.NoError(t, err)
	return conn
}
