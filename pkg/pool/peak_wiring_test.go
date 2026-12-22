// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"sync"
	"testing"

	"github.com/DataDog/datadog-go/v5/statsd"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pgproxy "github.com/DataDog/pg-proxy"
	"github.com/DataDog/pg-proxy/pkg/pool/peak"
	"github.com/DataDog/pg-proxy/pkg/pool/resizable"
)

type recordingPeakMetrics struct {
	statsd.NoOpClient
	mu     sync.Mutex
	gauges map[string][]float64
	tags   map[string][]string
}

func (m *recordingPeakMetrics) Gauge(name string, value float64, tags []string, _ float64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gauges[name] = append(m.gauges[name], value)
	m.tags[name] = append([]string(nil), tags...)
	return nil
}

func (m *recordingPeakMetrics) values(name string) []float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]float64(nil), m.gauges[name]...)
}

func (m *recordingPeakMetrics) lastTags(name string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.tags[name]...)
}

func newTestPGXPoolWithTracker(t *testing.T, tracker *peak.Tracker) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("postgres://localhost/test")
	require.NoError(t, err)
	cfg.MinConns = 0
	cfg.MinIdleConns = 0
	cfg.MaxConns = 20
	if tracker != nil {
		cfg.ConnConfig.Tracer = tracker.Tracer(cfg.ConnConfig.Tracer)
	}
	p, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	return p
}

func TestExportStats(t *testing.T) {
	metrics := &recordingPeakMetrics{
		gauges: make(map[string][]float64),
		tags:   make(map[string][]string),
	}
	t.Cleanup(pgproxy.Bootstrap(pgproxy.Dependencies{Metrics: metrics}))
	p := newTestPGXPoolWithTracker(t, nil)

	ExportStats(PoolStats{}, []string{"database:test"}, false)
	assert.Empty(t, metrics.values("datadog.pg_proxy.connections.pool_acquired"))

	baseTags := make([]string, 2, 4)
	baseTags[0] = "database:test"
	baseTags[1] = "ip:10.0.0.1"
	backing := baseTags[:3]
	backing[2] = "sentinel:keep"

	ExportStats(PoolStats{Stat: p.Stat(), EnforcedLimit: 12, Peak: peak.New()}, baseTags, true)
	assert.Equal(t, "sentinel:keep", backing[2], "ExportStats must not overwrite caller slice spare capacity")
	assert.Equal(t, []float64{12}, metrics.values("datadog.pg_proxy.connections.pool_max"))
	assert.Equal(t, []float64{0}, metrics.values("datadog.pg_proxy.connections.pool_acquired_peak"))
	assert.Equal(t, []float64{0}, metrics.values("datadog.pg_proxy.connections.pool_acquired_tracked"))
	assert.Equal(t, metrics.lastTags("datadog.pg_proxy.connections.pool_acquired"), metrics.lastTags("datadog.pg_proxy.connections.pool_acquired_peak"))
	assert.Equal(t, metrics.lastTags("datadog.pg_proxy.connections.pool_acquired"), metrics.lastTags("datadog.pg_proxy.connections.pool_acquired_tracked"))

	metricsNoTracker := &recordingPeakMetrics{
		gauges: make(map[string][]float64),
		tags:   make(map[string][]string),
	}
	t.Cleanup(pgproxy.Bootstrap(pgproxy.Dependencies{Metrics: metricsNoTracker}))
	ExportStats(PoolStats{Stat: p.Stat()}, []string{"database:test"}, false)
	assert.Equal(t, []float64{20}, metricsNoTracker.values("datadog.pg_proxy.connections.pool_max"))
	assert.Empty(t, metricsNoTracker.values("datadog.pg_proxy.connections.pool_acquired_peak"))
	assert.Empty(t, metricsNoTracker.values("datadog.pg_proxy.connections.pool_acquired_tracked"))
}

func TestInstancePeakTrackerLifecycle(t *testing.T) {
	for name, tracked := range map[string]bool{"tracked": true, "untracked": false} {
		t.Run(name, func(t *testing.T) {
			var expected *peak.Tracker
			if tracked {
				expected = peak.New()
			}
			inst := NewInstance(InstanceConfig{
				Address: "10.0.0.1",
				PoolFactory: func(context.Context, string) (ConnectionPool, error) {
					return newTestPGXPoolWithTracker(t, expected), nil
				},
			})
			assert.Nil(t, inst.PeakTracker(), "nil before EnsurePool")
			require.True(t, inst.EnsurePool(context.Background()))
			assert.Same(t, expected, inst.PeakTracker())
			inst.Close()
			assert.Nil(t, inst.PeakTracker(), "nil after Close")
		})
	}
}

func TestInstanceCloseDuringPoolFactoryClearsTracker(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	tracker := peak.New()
	inst := NewInstance(InstanceConfig{
		Address: "10.0.0.1",
		PoolFactory: func(context.Context, string) (ConnectionPool, error) {
			close(entered)
			<-release
			return newTestPGXPoolWithTracker(t, tracker), nil
		},
	})
	done := make(chan bool, 1)
	go func() {
		done <- inst.EnsurePool(context.Background())
	}()
	<-entered
	inst.Close()
	close(release)

	assert.False(t, <-done)
	assert.Nil(t, inst.PeakTracker())
}

type directTestInstance struct{ *Instance }

func (directTestInstance) HealthCheck() {}

type fallbackTrackerInstance struct {
	pool    *pgxpool.Pool
	tracker *peak.Tracker
}

func (f *fallbackTrackerInstance) AcquireConnection(ctx context.Context) (*pgxpool.Conn, error) {
	return f.pool.Acquire(ctx)
}
func (*fallbackTrackerInstance) HealthCheck()          {}
func (*fallbackTrackerInstance) IsHealthy() bool       { return true }
func (*fallbackTrackerInstance) Close()                {}
func (f *fallbackTrackerInstance) Stat() *pgxpool.Stat { return f.pool.Stat() }
func (*fallbackTrackerInstance) Reset()                {}
func (f *fallbackTrackerInstance) PoolStats() PoolStats {
	return PoolStats{Stat: f.pool.Stat(), Peak: f.tracker}
}

func TestDirectRuntimeExportsInstancePeakTracker(t *testing.T) {
	state := NewDirectState()
	expected := peak.New()
	tracked := NewInstance(InstanceConfig{
		Address: "10.0.0.1",
		PoolFactory: func(context.Context, string) (ConnectionPool, error) {
			return newTestPGXPoolWithTracker(t, expected), nil
		},
	})
	require.True(t, tracked.EnsurePool(context.Background()))
	t.Cleanup(tracked.Close)

	untracked := NewInstance(InstanceConfig{
		Address: "10.0.0.2",
		PoolFactory: func(context.Context, string) (ConnectionPool, error) {
			return newTestPGXPoolWithTracker(t, nil), nil
		},
	})
	require.True(t, untracked.EnsurePool(context.Background()))
	t.Cleanup(untracked.Close)

	fallbackTracker := peak.New()
	fallbackPool := newTestPGXPoolWithTracker(t, fallbackTracker)
	state.Store("10.0.0.1", directTestInstance{tracked})
	state.Store("10.0.0.2", directTestInstance{untracked})
	state.Store("10.0.0.3", &fallbackTrackerInstance{pool: fallbackPool, tracker: fallbackTracker})

	got := make(map[string]*peak.Tracker)
	rt := NewDirectRuntime(DirectRuntimeConfig{
		DatabaseHost: "pg.example",
		State:        state,
		Hooks: DirectRuntimeHooks{
			ExportStats: func(addr string, stats PoolStats) {
				require.NotNil(t, stats.Stat)
				got[addr] = stats.Peak
			},
		},
	})
	rt.ExportDirectPoolStats()
	assert.Len(t, got, 3)
	assert.Same(t, expected, got["10.0.0.1"])
	assert.Nil(t, got["10.0.0.2"])
	assert.Same(t, fallbackTracker, got["10.0.0.3"])
}

func TestPGXPoolCachesAndExportsPeakTracker(t *testing.T) {
	assert.Nil(t, NewPGXPool(&pgxpool.Pool{}, PGXHooks{}).PeakTracker())

	tracker := peak.New()
	p := NewPGXPool(newTestPGXPoolWithTracker(t, tracker), PGXHooks{})
	assert.Same(t, tracker, p.PeakTracker())

	metrics := &recordingPeakMetrics{
		gauges: make(map[string][]float64),
		tags:   make(map[string][]string),
	}
	t.Cleanup(pgproxy.Bootstrap(pgproxy.Dependencies{Metrics: metrics}))
	p.ExportStats([]string{"database:test"})
	assert.Equal(t, []float64{0}, metrics.values("datadog.pg_proxy.connections.pool_acquired_peak"))
	assert.Equal(t, []float64{0}, metrics.values("datadog.pg_proxy.connections.pool_acquired_tracked"))
}

func TestReplicaPoolExportsPeakTrackerAcrossSwap(t *testing.T) {
	tracker := peak.New()
	var exported []*peak.Tracker
	rp, err := NewReplicaPool(ReplicaPoolConfig{
		Context:          context.Background(),
		PhysicalMaxConns: 20,
		PeakTracker:      tracker,
		NewBasePool: func() (ConnectionPool, error) {
			return newTestPGXPoolWithTracker(t, tracker), nil
		},
		Hooks: ReplicaPoolHooks{
			ExportStats: func(stats PoolStats) {
				require.NotNil(t, stats.Stat)
				exported = append(exported, stats.Peak)
			},
		},
	})
	require.NoError(t, err)
	t.Cleanup(rp.ClosePools)

	assert.Same(t, tracker, rp.PeakTracker())
	rp.ExportDirectPoolStats()
	rp.Swap("test")
	rp.ExportDirectPoolStats()
	require.Len(t, exported, 2)
	assert.Same(t, tracker, exported[0])
	assert.Same(t, tracker, exported[1])
}

func TestReplicaPoolRefreshesPerPoolTrackerAcrossSwapWhenPeakTrackerNil(t *testing.T) {
	first := peak.New()
	second := peak.New()
	trackers := []*peak.Tracker{first, second}
	idx := 0
	var exported []*peak.Tracker
	rp, err := NewReplicaPool(ReplicaPoolConfig{
		Context:          context.Background(),
		PhysicalMaxConns: 20,
		NewBasePool: func() (ConnectionPool, error) {
			tr := trackers[idx]
			idx++
			return newTestPGXPoolWithTracker(t, tr), nil
		},
		Hooks: ReplicaPoolHooks{
			ExportStats: func(stats PoolStats) {
				require.NotNil(t, stats.Stat)
				exported = append(exported, stats.Peak)
			},
		},
	})
	require.NoError(t, err)
	t.Cleanup(rp.ClosePools)

	assert.Same(t, first, rp.PeakTracker())
	rp.ExportDirectPoolStats()
	rp.Swap("test")
	assert.Same(t, second, rp.PeakTracker())
	rp.ExportDirectPoolStats()
	require.Len(t, exported, 2)
	assert.Same(t, first, exported[0])
	assert.Same(t, second, exported[1])
}

func TestResizablePoolStatsPopulatesEnforcedLimit(t *testing.T) {
	newResizable := func(tracker *peak.Tracker, physicalMax, virtualLimit int32) (ConnectionPool, error) {
		cfg, err := pgxpool.ParseConfig("postgres://localhost/test")
		if err != nil {
			return nil, err
		}
		cfg.MinConns = 0
		cfg.MinIdleConns = 0
		cfg.MaxConns = physicalMax
		if tracker != nil {
			cfg.ConnConfig.Tracer = tracker.Tracer(cfg.ConnConfig.Tracer)
		}
		p, err := resizable.New(context.Background(), cfg, virtualLimit)
		if err != nil {
			return nil, err
		}
		t.Cleanup(p.Close)
		return p, nil
	}

	instTracker := peak.New()
	inst := NewInstance(InstanceConfig{
		Address:               "10.0.0.1",
		IsResizable:           true,
		ResizableVirtualLimit: 12,
		PhysicalMaxConns:      100,
		PoolFactory: func(context.Context, string) (ConnectionPool, error) {
			return newResizable(instTracker, 100, 12)
		},
	})
	require.True(t, inst.EnsurePool(context.Background()))
	t.Cleanup(inst.Close)
	snap := inst.PoolStats()
	require.NotNil(t, snap.Stat)
	assert.EqualValues(t, 12, snap.EnforcedLimit)
	assert.Same(t, instTracker, snap.Peak)
	require.NoError(t, inst.ResizeMaxConns(30))
	assert.EqualValues(t, 30, inst.PoolStats().EnforcedLimit)

	replicaTracker := peak.New()
	var got PoolStats
	rp, err := NewReplicaPool(ReplicaPoolConfig{
		Context:               context.Background(),
		IsResizable:           true,
		ResizableVirtualLimit: 15,
		PhysicalMaxConns:      100,
		PeakTracker:           replicaTracker,
		NewBasePool: func() (ConnectionPool, error) {
			return newResizable(replicaTracker, 100, 15)
		},
		Hooks: ReplicaPoolHooks{
			ExportStats: func(stats PoolStats) { got = stats },
		},
	})
	require.NoError(t, err)
	t.Cleanup(rp.ClosePools)
	rp.ExportDirectPoolStats()
	require.NotNil(t, got.Stat)
	assert.EqualValues(t, 15, got.EnforcedLimit)
	assert.Same(t, replicaTracker, got.Peak)
	require.NoError(t, rp.ResizeMaxConns(25))
	rp.ExportDirectPoolStats()
	assert.EqualValues(t, 25, got.EnforcedLimit)
}
