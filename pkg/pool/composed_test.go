// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"errors"
	"testing"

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
