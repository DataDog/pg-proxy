// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pgproxy "github.com/DataDog/pg-proxy"
	"github.com/DataDog/pg-proxy/pkg/pool/peak"
	"github.com/DataDog/pg-proxy/pkg/pool/resizable"
)

// newIdlePGX returns a pgx pool that never connects: pgxpool connects only on
// demand, so its Stat and Config work without a server.
func newIdlePGX(t *testing.T, tracker *peak.Tracker) *pgxpool.Pool {
	t.Helper()
	config, err := pgxpool.ParseConfig("postgres://user@127.0.0.1:1/db")
	require.NoError(t, err)
	config.MaxConns = 4
	if tracker != nil {
		config.ConnConfig.Tracer = tracker.Tracer(config.ConnConfig.Tracer)
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// gateTestPool is an idle pgx pool with gate waits the test sets.
type gateTestPool struct {
	*pgxpool.Pool
	acquires, canceled, waitNanos atomic.Int64
	closing                       chan struct{}
}

func (p *gateTestPool) GateWaits() resizable.GateWaits {
	// Read Canceled first, as Resizable does, so it never exceeds Acquires.
	canceled := p.canceled.Load()
	return resizable.GateWaits{
		Acquires: p.acquires.Load(),
		Canceled: canceled,
		WaitTime: time.Duration(p.waitNanos.Load()),
	}
}

func (p *gateTestPool) set(acquires, canceled int64, wait time.Duration) {
	p.acquires.Store(acquires)
	p.canceled.Store(canceled)
	p.waitNanos.Store(int64(wait))
}

// Close blocks until closing is closed, like pgxpool's Close while
// connections are still handed out.
func (p *gateTestPool) Close() {
	if p.closing != nil {
		<-p.closing
	}
}

func newGateTestPool(t *testing.T, tracker *peak.Tracker) *gateTestPool {
	return &gateTestPool{Pool: newIdlePGX(t, tracker)}
}

type metricCall struct {
	name  string
	value float64
	tags  []string
}

type recordingMetrics struct {
	pgproxy.NoopMetrics
	mu    sync.Mutex
	calls []metricCall
}

func (m *recordingMetrics) Gauge(name string, value float64, tags []string, _ float64) error {
	m.record(name, value, tags)
	return nil
}

func (m *recordingMetrics) Count(name string, value int64, tags []string, _ float64) error {
	m.record(name, float64(value), tags)
	return nil
}

func (m *recordingMetrics) record(name string, value float64, tags []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, metricCall{name: name, value: value, tags: append([]string(nil), tags...)})
}

// values returns the last value of each metric, keyed by its name without
// the namespace and the pg_proxy.connections. prefix.
func (m *recordingMetrics) values(t *testing.T, wantTags []string) map[string]float64 {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	prefix := pgproxy.MetricName("pg_proxy.connections.")
	values := make(map[string]float64)
	for _, call := range m.calls {
		require.Equal(t, wantTags, call.tags, call.name)
		require.Greater(t, len(call.name), len(prefix))
		values[call.name[len(prefix):]] = call.value
	}
	return values
}

func useRecordingMetrics(t *testing.T) *recordingMetrics {
	t.Helper()
	metrics := &recordingMetrics{}
	t.Cleanup(pgproxy.Bootstrap(pgproxy.Dependencies{Metrics: metrics}))
	return metrics
}

func TestAdvanceReportsGrowthSincePreviousReading(t *testing.T) {
	var counters poolCounters
	first := counters.advance(counterReading{pgxCanceled: 2, hasGate: true, gateAcquires: 5, gateCanceled: 1, gateWaitMillis: 1})
	assert.Equal(t, StatChanges{CanceledAcquires: 3, GateWaits: &GateWaitChanges{Acquires: 5, WaitTime: time.Millisecond}}, first,
		"the first reading reports the whole count")

	second := counters.advance(counterReading{pgxCanceled: 4, hasGate: true, gateAcquires: 7, gateCanceled: 1, gateWaitMillis: 3})
	assert.Equal(t, StatChanges{CanceledAcquires: 2, GateWaits: &GateWaitChanges{Acquires: 2, WaitTime: 2 * time.Millisecond}}, second)

	smaller := counters.advance(counterReading{pgxCanceled: 3, hasGate: true, gateAcquires: 7, gateCanceled: 1, gateWaitMillis: 3})
	assert.Equal(t, StatChanges{GateWaits: &GateWaitChanges{}}, smaller, "a smaller reading counts as no growth")

	assert.Equal(t, StatChanges{}, (&poolCounters{}).advance(counterReading{}), "a pool without a gate reports no GateWaits")
}

func TestReadCountersKeepsSubMillisecondWaits(t *testing.T) {
	pool := newGateTestPool(t, nil)
	var counters poolCounters
	var total time.Duration
	for _, wait := range []time.Duration{600 * time.Microsecond, 1200 * time.Microsecond, 3100 * time.Microsecond} {
		pool.set(1, 0, wait)
		total += counters.advance(readCounters(pool, pool.Stat())).GateWaits.WaitTime
	}
	assert.Equal(t, 3*time.Millisecond, total, "the reported times add up to the running total's whole milliseconds")
}

func TestExportPoolStatsWithoutTrackerOrGateAddsOnlyCanceledCount(t *testing.T) {
	metrics := useRecordingMetrics(t)
	pool := newIdlePGX(t, nil)
	stats, _ := readPoolStats(pool, pool.Stat(), &poolCounters{})
	ExportPoolStats(stats, []string{"db:a"}, true)
	assert.Equal(t, map[string]float64{
		"pool_total":            0,
		"pool_acquired":         0,
		"pool_acquired_total":   0,
		"pool_idle":             0,
		"pool_constructing":     0,
		"pool_max":              4,
		"pool_acquire_canceled": 0,
	}, metrics.values(t, []string{"db:a", "direct_pool:true"}))
}

func TestExportPoolStatsWithTrackerAndGate(t *testing.T) {
	metrics := useRecordingMetrics(t)
	pool := newIdlePGX(t, nil)
	ExportPoolStats(PoolStats{
		Stat:    pool.Stat(),
		Tracked: &TrackedConns{Snapshot: peak.Snapshot{Current: 1, Peak: 6}, AcquiredConns: 3},
		Changes: StatChanges{CanceledAcquires: 4, GateWaits: &GateWaitChanges{Acquires: 7, WaitTime: 1500 * time.Millisecond}},
	}, []string{"db:a"}, false)
	values := metrics.values(t, []string{"db:a", "direct_pool:false"})
	assert.Equal(t, 6.0, values["pool_acquired_peak"])
	assert.Equal(t, -2.0, values["pool_acquired_tracked_drift"], "drift may be negative")
	assert.Equal(t, 4.0, values["pool_acquire_canceled"])
	assert.Equal(t, 7.0, values["pool_virtual_limit_waits"])
	assert.Equal(t, 1500.0, values["pool_virtual_limit_wait_ms"])
}

func TestPGXPoolExportReportsGrowthAndTracker(t *testing.T) {
	metrics := useRecordingMetrics(t)
	tracker := peak.New()
	pool := newGateTestPool(t, tracker)
	exporter := NewPGXPool(pool, PGXHooks{})

	pool.set(3, 1, 1500*time.Millisecond)
	exporter.ExportStats(nil)
	values := metrics.values(t, []string{"direct_pool:false"})
	assert.Equal(t, 3.0, values["pool_virtual_limit_waits"])
	assert.Equal(t, 1500.0, values["pool_virtual_limit_wait_ms"])
	assert.Equal(t, 1.0, values["pool_acquire_canceled"])
	assert.Equal(t, 0.0, values["pool_acquired_peak"])
	assert.Equal(t, 0.0, values["pool_acquired_tracked_drift"])

	pool.set(5, 1, 2700*time.Millisecond)
	exporter.ExportStats(nil)
	values = metrics.values(t, []string{"direct_pool:false"})
	assert.Equal(t, 2.0, values["pool_virtual_limit_waits"])
	assert.Equal(t, 1200.0, values["pool_virtual_limit_wait_ms"])
	assert.Equal(t, 0.0, values["pool_acquire_canceled"])
}

func TestPGXPoolExportCountsCanceledPGXAcquires(t *testing.T) {
	metrics := useRecordingMetrics(t)
	pool := newIdlePGX(t, nil)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := pool.Acquire(canceled)
	require.Error(t, err)

	NewPGXPool(pool, PGXHooks{}).ExportStats(nil)
	values := metrics.values(t, []string{"direct_pool:false"})
	assert.Equal(t, 1.0, values["pool_acquire_canceled"])
	assert.NotContains(t, values, "pool_acquired_peak", "an untracked pool reports no peak")
	assert.NotContains(t, values, "pool_virtual_limit_waits", "a plain pool reports no gate waits")
}

func TestReplicaPoolExportCoversReplacedPoolsUntilTheyClose(t *testing.T) {
	tracker := peak.New()
	first := newGateTestPool(t, tracker)
	first.closing = make(chan struct{})
	closeFirst := sync.OnceFunc(func() { close(first.closing) })
	t.Cleanup(closeFirst)
	second := newGateTestPool(t, tracker)
	pools := []ConnectionPool{first, second}
	var exported []PoolStats
	replica, err := NewReplicaPool(ReplicaPoolConfig{
		NewBasePool: func() (ConnectionPool, error) {
			next := pools[0]
			pools = pools[1:]
			return next, nil
		},
		Hooks: ReplicaPoolHooks{ExportStats: func(stats PoolStats) { exported = append(exported, stats) }},
	})
	require.NoError(t, err)

	first.set(4, 0, 0)
	replica.ExportDirectPoolStats()
	require.Len(t, exported, 1)
	assert.Equal(t, int64(4), exported[0].Changes.GateWaits.Acquires)

	first.set(6, 1, 0)
	replica.Swap("test")
	second.set(1, 0, 0)
	replica.ExportDirectPoolStats()
	require.Len(t, exported, 2)
	assert.Equal(t, int64(3), exported[1].Changes.GateWaits.Acquires,
		"growth of the replaced pool since its last export, plus the new pool's")
	assert.Equal(t, int64(1), exported[1].Changes.CanceledAcquires)
	require.NotNil(t, exported[1].Tracked)

	first.set(7, 1, 0)
	closeFirst()
	require.Eventually(t, func() bool {
		replica.exportMu.Lock()
		defer replica.exportMu.Unlock()
		return len(replica.draining) == 1 && closedAll(replica.draining)
	}, time.Second, time.Millisecond)
	replica.ExportDirectPoolStats()
	require.Len(t, exported, 3)
	assert.Equal(t, int64(1), exported[2].Changes.GateWaits.Acquires, "the closed pool's last growth is reported once")
	replica.exportMu.Lock()
	assert.Empty(t, replica.draining, "a closed pool is dropped after its last export")
	replica.exportMu.Unlock()

	replica.ExportDirectPoolStats()
	assert.Equal(t, int64(0), exported[3].Changes.GateWaits.Acquires)
}

func TestReplicaPoolWithoutExportHookForgetsClosedPools(t *testing.T) {
	replica, err := NewReplicaPool(ReplicaPoolConfig{
		NewBasePool: func() (ConnectionPool, error) { return &lifecycleTestPool{}, nil },
	})
	require.NoError(t, err)
	replica.Swap("test")
	require.Eventually(t, func() bool {
		replica.exportMu.Lock()
		defer replica.exportMu.Unlock()
		return len(replica.draining) == 0
	}, time.Second, time.Millisecond)
}

func closedAll(draining map[*physicalPoolRef]bool) bool {
	for _, closed := range draining {
		if !closed {
			return false
		}
	}
	return true
}

func TestConcurrentExportsReportEachIncreaseOnce(t *testing.T) {
	pool := newGateTestPool(t, nil)
	var total atomic.Int64
	replica, err := NewReplicaPool(ReplicaPoolConfig{
		NewBasePool: func() (ConnectionPool, error) { return pool, nil },
		Hooks: ReplicaPoolHooks{ExportStats: func(stats PoolStats) {
			total.Add(stats.Changes.GateWaits.Acquires)
		}},
	})
	require.NoError(t, err)

	const increments = 2000
	var exporters sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		exporters.Add(1)
		go func() {
			defer exporters.Done()
			for {
				select {
				case <-stop:
					return
				default:
					replica.ExportDirectPoolStats()
				}
			}
		}()
	}
	for range increments {
		pool.acquires.Add(1)
	}
	close(stop)
	exporters.Wait()
	replica.ExportDirectPoolStats()
	assert.Equal(t, int64(increments), total.Load())
}

// embeddingInstance embeds *Instance, as host instance types do.
type embeddingInstance struct{ *Instance }

func (embeddingInstance) HealthCheck() {}

func TestDirectRuntimeExportStartsNewInstancesFromZeroAndForgetsRemovedOnes(t *testing.T) {
	newInstance := func(pool *gateTestPool) PostgresInstance {
		instance := NewInstance(InstanceConfig{
			PoolFactory: func(context.Context, string) (ConnectionPool, error) { return pool, nil },
		})
		require.True(t, instance.EnsurePool(context.Background()))
		return embeddingInstance{instance}
	}
	exported := map[string]PoolStats{}
	state := NewDirectState()
	runtime := NewDirectRuntime(DirectRuntimeConfig{
		State: state,
		Hooks: DirectRuntimeHooks{ExportStats: func(address string, stats PoolStats) { exported[address] = stats }},
	})

	firstPool := newGateTestPool(t, nil)
	firstPool.set(5, 0, 0)
	state.Store("10.0.0.1", newInstance(firstPool))
	state.Store("10.0.0.2", embeddingInstance{NewInstance(InstanceConfig{})}) // not initialized: skipped
	runtime.ExportDirectPoolStats()
	require.Len(t, exported, 1)
	assert.Equal(t, int64(5), exported["10.0.0.1"].Changes.GateWaits.Acquires)

	replacement := newGateTestPool(t, nil)
	replacement.set(8, 0, 0)
	state.Store("10.0.0.1", newInstance(replacement))
	runtime.ExportDirectPoolStats()
	assert.Equal(t, int64(8), exported["10.0.0.1"].Changes.GateWaits.Acquires,
		"a new instance at an address reports its whole count")

	state.Delete("10.0.0.1")
	runtime.ExportDirectPoolStats()
	runtime.exportMu.Lock()
	assert.Empty(t, runtime.exported, "removed instances are forgotten")
	runtime.exportMu.Unlock()
}

func TestDirectRuntimeExportsInstancesWithoutPoolFromStat(t *testing.T) {
	state := NewDirectState()
	state.Store("10.0.0.1", NewMockInstance("10.0.0.1", nil, nil, nil))
	var exported []PoolStats
	runtime := NewDirectRuntime(DirectRuntimeConfig{
		State: state,
		Hooks: DirectRuntimeHooks{ExportStats: func(_ string, stats PoolStats) { exported = append(exported, stats) }},
	})
	runtime.ExportDirectPoolStats()
	require.Len(t, exported, 1)
	assert.Equal(t, PoolStats{Stat: exported[0].Stat}, exported[0],
		"an instance that does not expose its pool reports only its Stat")
}
