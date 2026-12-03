// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
)

// DirectAcquireRunner applies host-specific retry policy around one direct
// connection attempt.
type DirectAcquireRunner func(
	context.Context,
	func() (*pgxpool.Conn, int, error),
) (*pgxpool.Conn, int, error)

// DirectRuntimeHooks adapt direct-pool events to host telemetry and policy.
type DirectRuntimeHooks struct {
	AcquireFinished func(error, int)
	HealthyUpdated  func([]string)
	ExportStats     func(string, PoolStats)
}

// DirectRuntimeConfig configures a multi-instance direct pool.
type DirectRuntimeConfig struct {
	DatabaseHost string
	State        *DirectState
	Acquire      DirectAcquireRunner
	Hooks        DirectRuntimeHooks
}

// DirectRuntime owns the portable lifecycle and selection logic for a
// multi-instance PostgreSQL pool.
type DirectRuntime struct {
	databaseHost string
	state        *DirectState
	acquire      DirectAcquireRunner
	hooks        DirectRuntimeHooks
	done         chan struct{}
	closeOnce    sync.Once

	// exportMu serializes exports; exported holds, by address, the counters
	// of the pool last exported there.
	exportMu sync.Mutex
	exported map[string]*directExport
}

type directExport struct {
	pool     ConnectionPool
	counters poolCounters
}

type addressStats struct {
	address string
	stats   PoolStats
}

// NewDirectRuntime creates an empty direct-pool runtime.
func NewDirectRuntime(cfg DirectRuntimeConfig) *DirectRuntime {
	state := cfg.State
	if state == nil {
		state = NewDirectState()
	}
	return &DirectRuntime{
		databaseHost: cfg.DatabaseHost,
		state:        state,
		acquire:      cfg.Acquire,
		hooks:        cfg.Hooks,
		done:         make(chan struct{}),
		exported:     make(map[string]*directExport),
	}
}

// State returns the managed instance inventory.
func (r *DirectRuntime) State() *DirectState { return r.state }

// Done closes when ClosePools completes.
func (r *DirectRuntime) Done() <-chan struct{} { return r.done }

// AcquireConnection selects a healthy instance and checks out a connection.
func (r *DirectRuntime) AcquireConnection(ctx context.Context) (*pgxpool.Conn, error) {
	var conn *pgxpool.Conn
	var index int
	var err error
	if r.acquire == nil {
		conn, index, err = r.AcquireOnce(ctx)
	} else {
		conn, index, err = r.acquire(ctx, func() (*pgxpool.Conn, int, error) {
			return r.AcquireOnce(ctx)
		})
	}
	if r.hooks.AcquireFinished != nil {
		r.hooks.AcquireFinished(err, index)
	}
	return conn, err
}

// AcquireOnce performs one selection and checkout attempt without retry policy.
func (r *DirectRuntime) AcquireOnce(ctx context.Context) (*pgxpool.Conn, int, error) {
	address, index, err := r.state.NextHealthyAddress(r.databaseHost)
	if err != nil {
		return nil, index, err
	}
	instance, ok := r.state.Load(address)
	if !ok {
		return nil, index, &InstanceNotFoundError{Address: address, DatabaseHost: r.databaseHost}
	}
	conn, err := instance.AcquireConnection(ctx)
	return conn, index, err
}

// CheckHealth updates all instance health in parallel.
func (r *DirectRuntime) CheckHealth() {
	r.state.CheckAllHealth()
}

// RefreshHealthy updates selection state and notifies the host.
func (r *DirectRuntime) RefreshHealthy() []string {
	healthy := r.state.RefreshHealthy()
	if r.hooks.HealthyUpdated != nil {
		r.hooks.HealthyUpdated(healthy)
	}
	return healthy
}

// ExportDirectPoolStats exports stats for every initialized instance.
func (r *DirectRuntime) ExportDirectPoolStats() {
	if r.hooks.ExportStats == nil {
		return
	}
	for _, exported := range r.poolStats() {
		r.hooks.ExportStats(exported.address, exported.stats)
	}
}

// poolStats reads every initialized instance. Only an instance with a
// Pool() ConnectionPool method, as *Instance has, reports its tracker and
// counter changes; any other reports only its Stat. A new instance at an
// address, or an instance's new pool, starts from zero, and addresses no
// longer present are forgotten.
func (r *DirectRuntime) poolStats() []addressStats {
	r.exportMu.Lock()
	defer r.exportMu.Unlock()
	var all []addressStats
	seen := make(map[string]struct{})
	r.state.Range(func(address string, instance PostgresInstance) bool {
		withPool, ok := instance.(interface{ Pool() ConnectionPool })
		if !ok {
			if stat := instance.Stat(); stat != nil {
				all = append(all, addressStats{address: address, stats: PoolStats{Stat: stat}})
			}
			return true
		}
		pool := withPool.Pool()
		if pool == nil {
			return true
		}
		seen[address] = struct{}{}
		stat := pool.Stat()
		if stat == nil {
			return true
		}
		exported := r.exported[address]
		if exported == nil || exported.pool != pool {
			exported = &directExport{pool: pool}
			r.exported[address] = exported
		}
		stats, _ := readPoolStats(pool, stat, &exported.counters)
		all = append(all, addressStats{address: address, stats: stats})
		return true
	})
	for address := range r.exported {
		if _, ok := seen[address]; !ok {
			delete(r.exported, address)
		}
	}
	return all
}

// ClosePools closes every instance and stops background workers.
func (r *DirectRuntime) ClosePools() {
	r.closeOnce.Do(func() {
		r.state.CloseAll()
		close(r.done)
	})
}

// Reset resets every managed instance.
func (r *DirectRuntime) Reset() {
	r.state.ResetAll()
}

// InstanceNotFoundError reports inconsistent direct-pool selection state.
type InstanceNotFoundError struct {
	Address      string
	DatabaseHost string
}

func (e *InstanceNotFoundError) Error() string {
	return "healthy pool " + e.Address + " not found in pool map for db " + e.DatabaseHost
}
