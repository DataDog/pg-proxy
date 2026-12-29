// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/pkg/pool/resizable"
)

type stubPool struct{ acquired bool }

func (p *stubPool) Acquire(context.Context) (*pgxpool.Conn, error) {
	p.acquired = true
	return nil, nil
}
func (*stubPool) ExportStats([]string) {}
func (*stubPool) Close()               {}
func (*stubPool) Reset()               {}

type stubDirectPool struct{ err error }

func (p *stubDirectPool) AcquireConnection(context.Context) (*pgxpool.Conn, error) {
	return nil, p.err
}
func (*stubDirectPool) ClosePools()            {}
func (*stubDirectPool) ExportDirectPoolStats() {}
func (*stubDirectPool) Reset()                 {}

func TestFallbackPoolUsesPrimaryAfterDirectFailure(t *testing.T) {
	primary := &stubPool{}
	directErr := errors.New("direct unavailable")
	var observed error
	pool := &FallbackPool{
		Primary: primary,
		Direct:  &stubDirectPool{err: directErr},
		Hooks: FallbackHooks{
			DirectAcquireFailed: func(err error) { observed = err },
		},
	}

	_, err := pool.Acquire(context.Background())
	assert.NoError(t, err)
	assert.True(t, primary.acquired)
	assert.ErrorIs(t, observed, directErr)
}

func TestPGXPoolRecoversUninitializedAcquire(t *testing.T) {
	pool := NewPGXPool(&pgxpool.Pool{}, PGXHooks{})
	_, err := pool.Acquire(context.Background())
	assert.EqualError(t, err, "recovered from panicking: failed to acquire connection from pgxpool.Pool")
}

func TestPGXPoolConfigPrefersDialConfig(t *testing.T) {
	rawCfg, err := pgxpool.ParseConfig("postgres://localhost/test")
	require.NoError(t, err)
	rawCfg.MaxConns = 4
	var called int
	rawCfg.BeforeConnect = func(_ context.Context, _ *pgx.ConnConfig) error {
		called++
		return nil
	}
	res, err := resizable.New(t.Context(), rawCfg, 1)
	require.NoError(t, err)
	t.Cleanup(res.Close)

	cfg := PGXPoolConfig(NewPGXPool(res, PGXHooks{}))
	require.NotNil(t, cfg)
	require.NotNil(t, cfg.BeforeConnect)
	assert.Nil(t, cfg.AfterConnect)
	assert.Nil(t, cfg.AfterRelease)
	assert.Nil(t, cfg.BeforeClose)
	require.NoError(t, cfg.BeforeConnect(t.Context(), cfg.ConnConfig.Copy()))
	assert.Equal(t, 1, called)
	assert.Zero(t, res.TotalConnectionsOpen())
}

type stubDialPool struct {
	stubPool
	cfg *pgxpool.Config
	err error
}

func (p *stubDialPool) DialConfig() (*pgxpool.Config, error) {
	return p.cfg, p.err
}

type dialConfigTestInstance struct {
	*Instance
}

func (i *dialConfigTestInstance) HealthCheck() {}

func newTestDirectInstance(t *testing.T, addr, dsn string, healthy bool) *dialConfigTestInstance {
	t.Helper()
	rawCfg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	rawCfg.MaxConns = 4
	res, err := resizable.New(t.Context(), rawCfg, 1)
	require.NoError(t, err)
	t.Cleanup(res.Close)

	inst := NewInstance(InstanceConfig{
		Address:          addr,
		Database:         "test",
		ConnectionString: dsn,
		PoolFactory: func(context.Context, string) (ConnectionPool, error) {
			return res, nil
		},
	})
	require.True(t, inst.EnsurePool(t.Context()))
	inst.SetHealthy(healthy)
	return &dialConfigTestInstance{Instance: inst}
}

func TestDialConfigResolver(t *testing.T) {
	t.Run("nil and uninitialized pools return nil", func(t *testing.T) {
		assert.Nil(t, DialConfigResolver(nil))
		assert.Nil(t, DialConfigResolver(&stubPool{}))
		assert.Nil(t, DialConfigResolver(NewPGXPool(&pgxpool.Pool{}, PGXHooks{})))
		assert.Nil(t, DialConfigResolver(&DirectOnlyPool{Direct: &stubDirectPool{}}))
	})

	t.Run("PGXPool returns static dial config", func(t *testing.T) {
		rawCfg, err := pgxpool.ParseConfig("postgres://pgx-host:5432/app")
		require.NoError(t, err)
		res, err := resizable.New(t.Context(), rawCfg, 1)
		require.NoError(t, err)
		t.Cleanup(res.Close)

		resolve := DialConfigResolver(NewPGXPool(res, PGXHooks{}))
		require.NotNil(t, resolve)
		cfg, err := resolve()
		require.NoError(t, err)
		assert.Equal(t, "pgx-host", cfg.ConnConfig.Host)
	})

	t.Run("DirectOnlyPool with CloudPool resolves current healthy leader", func(t *testing.T) {
		inst1 := newTestDirectInstance(t, "10.0.0.1:5432", "postgres://leader1:5432/app", true)
		inst2 := newTestDirectInstance(t, "10.0.0.2:5432", "postgres://leader2:5432/app", false)

		cp := NewCloudPool(CloudPoolConfig{
			Direct: NewDirectRuntime(DirectRuntimeConfig{DatabaseHost: "cluster"}),
			Instances: map[string]PostgresInstance{
				"10.0.0.1:5432": inst1,
				"10.0.0.2:5432": inst2,
			},
		})
		t.Cleanup(cp.ClosePools)

		resolve := DialConfigResolver(&DirectOnlyPool{Direct: cp})
		require.NotNil(t, resolve)

		cfg, err := resolve()
		require.NoError(t, err)
		assert.Equal(t, "leader1", cfg.ConnConfig.Host)

		// Failover to inst2 updates subsequent dial resolution.
		inst1.SetHealthy(false)
		inst2.SetHealthy(true)
		cp.RefreshHealthy()

		cfg, err = resolve()
		require.NoError(t, err)
		assert.Equal(t, "leader2", cfg.ConnConfig.Host)

		// No healthy instances returns ErrNoHealthyInstances.
		inst2.SetHealthy(false)
		cp.RefreshHealthy()

		_, err = resolve()
		require.ErrorIs(t, err, ErrNoHealthyInstances)
	})

	t.Run("FallbackPool prefers Direct when healthy and falls back to Primary", func(t *testing.T) {
		primaryCfg, err := pgxpool.ParseConfig("postgres://primary-vip:5432/app")
		require.NoError(t, err)
		primaryRes, err := resizable.New(t.Context(), primaryCfg, 1)
		require.NoError(t, err)
		t.Cleanup(primaryRes.Close)

		inst := newTestDirectInstance(t, "10.0.0.1:5432", "postgres://direct-leader:5432/app", true)
		dr := NewDirectRuntime(DirectRuntimeConfig{DatabaseHost: "cluster"})
		dr.State().Store("10.0.0.1:5432", inst)
		dr.RefreshHealthy()
		t.Cleanup(dr.ClosePools)

		fb := &FallbackPool{
			Primary: NewPGXPool(primaryRes, PGXHooks{}),
			Direct:  dr,
		}
		resolve := DialConfigResolver(fb)
		require.NotNil(t, resolve)

		cfg, err := resolve()
		require.NoError(t, err)
		assert.Equal(t, "direct-leader", cfg.ConnConfig.Host)

		// When direct has no healthy instances, fall back to Primary.
		inst.SetHealthy(false)
		dr.RefreshHealthy()

		cfg, err = resolve()
		require.NoError(t, err)
		assert.Equal(t, "primary-vip", cfg.ConnConfig.Host)
	})

	t.Run("custom Pool implementing DialConfig", func(t *testing.T) {
		wantCfg, err := pgxpool.ParseConfig("postgres://custom:5432/app")
		require.NoError(t, err)
		resolve := DialConfigResolver(&stubDialPool{cfg: wantCfg})
		require.NotNil(t, resolve)
		cfg, err := resolve()
		require.NoError(t, err)
		assert.Equal(t, "custom", cfg.ConnConfig.Host)
	})
}

func TestFallbackPoolReportsExpiredDirectCheckout(t *testing.T) {
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	primary := &stubPool{}
	var failures int
	p := &FallbackPool{
		Primary: primary,
		Direct:  &stubDirectPool{err: context.DeadlineExceeded},
		Hooks: FallbackHooks{DirectAcquireFailed: func(err error) {
			require.ErrorIs(t, err, context.DeadlineExceeded)
			failures++
		}},
	}
	_, err := p.Acquire(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, failures)
	require.False(t, primary.acquired)
}
