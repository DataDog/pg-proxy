// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/DataDog/pg-proxy/pkg/pool/peak"
)

// PGXHooks adapt single-pool events to host telemetry.
type PGXHooks struct {
	Acquired func(error)
}

// PGXPool adapts pgxpool.Pool to the portable Pool contract.
type PGXPool struct {
	pool    ConnectionPool
	tracker *peak.Tracker
	hooks   PGXHooks
}

// NewPGXPool wraps an initialized pgx pool.
func NewPGXPool(pool ConnectionPool, hooks PGXHooks) *PGXPool {
	return &PGXPool{
		pool:    pool,
		tracker: peakTrackerFromPool(pool),
		hooks:   hooks,
	}
}

// peakTrackerFromPool reads the pool's peak tracker once at construction time,
// tolerating uninitialized zero-value *pgxpool.Pool instances used in tests.
func peakTrackerFromPool(pool ConnectionPool) (tracker *peak.Tracker) {
	if pool == nil {
		return nil
	}
	defer func() {
		if recover() != nil {
			tracker = nil
		}
	}()
	return peak.FromPool(pool)
}

// Acquire checks out a connection.
func (p *PGXPool) Acquire(ctx context.Context) (conn *pgxpool.Conn, err error) {
	// pgxpool.Pool.Acquire can panic when the pool is not initialized, such as
	// the zero-value pools currently used by tests to avoid a real connection.
	// TODO: Replace direct pgxpool.Pool usage with a mockable interface, then
	// remove this production panic recovery instead of hiding unexpected panics.
	defer func() {
		if recover() != nil {
			conn = nil
			err = fmt.Errorf("recovered from panicking: failed to acquire connection from pgxpool.Pool")
		}
	}()
	conn, err = p.pool.Acquire(ctx)
	if p.hooks.Acquired != nil {
		p.hooks.Acquired(err)
	}
	return conn, err
}

// ExportStats exports the current pgx statistics.
func (p *PGXPool) ExportStats(tags []string) {
	ExportStats(PoolStats{Stat: p.pool.Stat(), Peak: p.tracker}, tags, false)
}

// PeakTracker returns the cached peak tracker installed on the underlying pool,
// or nil if none was installed.
func (p *PGXPool) PeakTracker() *peak.Tracker { return p.tracker }

// Close closes the pgx pool.
func (p *PGXPool) Close() {
	if p.pool != nil {
		p.pool.Close()
	}
}

// Reset resets the pgx pool.
func (p *PGXPool) Reset() {
	if p.pool != nil {
		p.pool.Reset()
	}
}

// FallbackHooks adapt direct-pool fallback events to the host.
type FallbackHooks struct {
	DirectAcquireFailed func(error)
}

// FallbackPool prefers a direct multi-instance pool and falls back to a primary pool.
type FallbackPool struct {
	Primary Pool
	Direct  DirectPool
	Hooks   FallbackHooks
}

// Acquire tries the direct pool before the primary pool.
func (p *FallbackPool) Acquire(ctx context.Context) (*pgxpool.Conn, error) {
	return p.AcquireWith(ctx, func(ctx context.Context, candidate Pool) (*pgxpool.Conn, error) {
		return candidate.Acquire(ctx)
	})
}

// AcquireWith applies the checkout policy independently to each route. A
// rejected direct checkout must reach the fallback decision before returning
// to the caller, even if the underlying pool reported success.
func (p *FallbackPool) AcquireWith(ctx context.Context, acquire func(context.Context, Pool) (*pgxpool.Conn, error)) (*pgxpool.Conn, error) {
	if p.Direct != nil {
		conn, err := acquire(ctx, &DirectOnlyPool{Direct: p.Direct})
		if err == nil {
			return conn, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if p.Hooks.DirectAcquireFailed != nil {
			p.Hooks.DirectAcquireFailed(err)
		}
	}
	return acquire(ctx, p.Primary)
}

// ExportStats exports both underlying pools.
func (p *FallbackPool) ExportStats(tags []string) {
	p.Primary.ExportStats(tags)
	if p.Direct != nil {
		p.Direct.ExportDirectPoolStats()
	}
}

// Close closes both underlying pools.
func (p *FallbackPool) Close() {
	p.Primary.Close()
	if p.Direct != nil {
		p.Direct.ClosePools()
	}
}

// Reset resets both underlying pools.
func (p *FallbackPool) Reset() {
	p.Primary.Reset()
	if p.Direct != nil {
		p.Direct.Reset()
	}
}

// DirectOnlyPool adapts a direct pool to Pool.
type DirectOnlyPool struct {
	Direct DirectPool
}

func (p *DirectOnlyPool) Acquire(ctx context.Context) (*pgxpool.Conn, error) {
	return p.Direct.AcquireConnection(ctx)
}
func (p *DirectOnlyPool) ExportStats([]string) { p.Direct.ExportDirectPoolStats() }
func (p *DirectOnlyPool) Close() {
	if p.Direct != nil {
		p.Direct.ClosePools()
	}
}
func (p *DirectOnlyPool) Reset() { p.Direct.Reset() }

// ConnectionPool returns the underlying physical pool.
func (p *PGXPool) ConnectionPool() ConnectionPool { return p.pool }

// connectionPoolDialConfig extracts the underlying pgxpool.Config from connPool,
// preferring DialConfig() on resizable pools so pool-accounting hooks are not
// attached. Zero-value *pgxpool.Pool stubs used in tests panic inside Config(),
// so this mirrors Acquire's panic guard until PGXPool drops direct zero-value stubs.
func connectionPoolDialConfig(connPool ConnectionPool) (cfg *pgxpool.Config) {
	if connPool == nil {
		return nil
	}
	defer func() {
		if recover() != nil {
			cfg = nil
		}
	}()
	if dc, ok := connPool.(interface{ DialConfig() *pgxpool.Config }); ok {
		return dc.DialConfig()
	}
	return connPool.Config()
}

// PGXPoolConfig extracts the underlying pgxpool.Config from p when p wraps a
// PGXPool (directly or via FallbackPool.Primary), or returns nil.
func PGXPoolConfig(p Pool) *pgxpool.Config {
	switch p := p.(type) {
	case *PGXPool:
		if p != nil {
			return connectionPoolDialConfig(p.pool)
		}
	case *FallbackPool:
		if p != nil {
			return PGXPoolConfig(p.Primary)
		}
	}
	return nil
}

type dialConfigProvider interface {
	DialConfig() (*pgxpool.Config, error)
}

// DialConfigResolver returns a function that resolves the current primary's
// pgxpool.Config on each dial attempt, or nil when p does not expose a dialable
// configuration. It supports *PGXPool, *FallbackPool (preferring Direct when
// healthy and falling back to Primary), *DirectOnlyPool, and any Pool
// implementing DialConfig() (*pgxpool.Config, error).
func DialConfigResolver(p Pool) func() (*pgxpool.Config, error) {
	if p == nil {
		return nil
	}
	switch p := p.(type) {
	case *PGXPool:
		cfg := PGXPoolConfig(p)
		if cfg == nil {
			return nil
		}
		return func() (*pgxpool.Config, error) {
			return cfg, nil
		}
	case *DirectOnlyPool:
		if p == nil || p.Direct == nil {
			return nil
		}
		if dc, ok := p.Direct.(dialConfigProvider); ok {
			return dc.DialConfig
		}
		return nil
	case *FallbackPool:
		if p == nil {
			return nil
		}
		var directFn func() (*pgxpool.Config, error)
		if p.Direct != nil {
			if dc, ok := p.Direct.(dialConfigProvider); ok {
				directFn = dc.DialConfig
			}
		}
		primaryFn := DialConfigResolver(p.Primary)
		if directFn == nil {
			return primaryFn
		}
		if primaryFn == nil {
			return directFn
		}
		return func() (*pgxpool.Config, error) {
			if cfg, err := directFn(); err == nil && cfg != nil {
				return cfg, nil
			}
			return primaryFn()
		}
	default:
		if dc, ok := p.(dialConfigProvider); ok {
			return dc.DialConfig
		}
		return nil
	}
}
