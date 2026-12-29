// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

//go:build linux

package backend

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/pkg/pool"
	"github.com/DataDog/pg-proxy/pkg/session"
)

// Linux POLLRDHUP detects a half-close even when the final error is unread.
func TestAcquireReplacesDisconnectedIdleBackend(t *testing.T) {
	for _, route := range []string{"primary", "replica", "fallback", "canceled"} {
		t.Run(route, func(t *testing.T) { checkDisconnectedBackend(t, route) })
	}
}

func disconnectedPool(t *testing.T, size int32) *pgxpool.Pool {
	t.Helper()
	return disconnectedPoolWithTLS(t, size, false)
}

func TestCheckoutReplacesDisconnectedTLSBackend(t *testing.T) {
	physical := disconnectedPoolWithTLS(t, 1, true)
	next, err := pool.AcquireLive(t.Context(), pool.NewPGXPool(physical, pool.PGXHooks{}))
	require.NoError(t, err)
	defer next.Release()
	require.IsType(t, (*tls.Conn)(nil), next.Conn().PgConn().Conn())
	require.EqualValues(t, 2, physical.Stat().NewConnsCount())
}

func disconnectedPoolWithTLS(t *testing.T, size int32, useTLS bool) *pgxpool.Pool {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	cfg, err := pgxpool.ParseConfig("postgres://test@" + ln.Addr().String() + "/test?sslmode=disable")
	if err != nil {
		_ = ln.Close()
		t.Fatal(err)
	}
	var serverTLS *tls.Config
	if useTLS {
		// Reuse the standard library's loopback certificate and trust roots.
		server := httptest.NewTLSServer(nil)
		serverTLS = server.TLS.Clone()
		cfg.ConnConfig.TLSConfig = server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
		cfg.ConnConfig.TLSConfig.ServerName = "127.0.0.1"
		server.Close()
	}
	cfg.MaxConns = size
	// Keep the test independent of pgx's one-second idle ping threshold.
	cfg.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool { return false }
	peers := make(chan net.Conn, size+1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	done := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		_ = ln.Close()
		<-done
	})
	go func() {
		defer close(done)
		for range size + 1 {
			peer, err := ln.Accept()
			if err != nil {
				return
			}
			defer peer.Close()
			_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
			be := pgproto3.NewBackend(peer, peer)
			if useTLS {
				msg, err := be.ReceiveStartupMessage()
				if err != nil {
					return
				}
				if _, ok := msg.(*pgproto3.SSLRequest); !ok {
					return
				}
				if _, err = peer.Write([]byte{'S'}); err != nil {
					return
				}
				peer = tls.Server(peer, serverTLS)
				be = pgproto3.NewBackend(peer, peer)
			}
			if _, err = be.ReceiveStartupMessage(); err != nil {
				return
			}
			be.Send(&pgproto3.AuthenticationOk{})
			be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
			if err = be.Flush(); err != nil {
				return
			}
			peers <- peer
		}
		<-ctx.Done()
	}()
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	// Hold all slots until the pool is full.
	var held []*pgxpool.Conn
	defer func() {
		for _, c := range held {
			c.Release()
		}
	}()
	for range size {
		c, err := p.Acquire(ctx)
		require.NoError(t, err)
		held = append(held, c)
	}
	for _, c := range held {
		probe := session.NewTCPLivenessProbe(c.Conn().PgConn().Conn())
		require.NotNil(t, probe)
		c.Release()
		var peer net.Conn
		select {
		case peer = <-peers:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		be := pgproto3.NewBackend(peer, peer)
		be.Send(&pgproto3.ErrorResponse{Severity: "FATAL", Code: "57P01", Message: "terminating connection"})
		require.NoError(t, be.Flush())
		if encrypted, ok := peer.(*tls.Conn); ok {
			peer = encrypted.NetConn()
		}
		require.NoError(t, peer.(*net.TCPConn).CloseWrite())
		require.Eventually(t, probe.IsDisconnected, time.Second, time.Millisecond)
	}

	return p
}

func checkDisconnectedBackend(t *testing.T, route string) {
	const size = 3
	p := disconnectedPool(t, size)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	checkout, stop := context.WithCancel(ctx)
	defer stop()
	target := pool.NewPGXPool(p, pool.PGXHooks{Acquired: func(error) {
		if route == "canceled" {
			stop()
		}
	}})
	unavailable := &fakePool{acquire: func(context.Context) (*pgxpool.Conn, error) {
		return nil, errors.New("unavailable")
	}}
	var primary interfacePool = target
	var replicas []interfacePool
	switch route {
	case "replica":
		primary, replicas = unavailable, []interfacePool{target}
	case "fallback":
		replicas = []interfacePool{unavailable}
	}
	runtime := newTestRuntimeWithPools(primary, replicas)
	runtime.selector.randomIntFn = func(int) int { return 25 }
	next, rerouted, err := runtime.AcquireConnection(checkout, len(replicas) > 0, time.Time{})
	if next != nil {
		defer next.Release()
	}
	if route == "canceled" {
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, next)
		// pgxpool destroys discarded connections asynchronously.
		require.Eventually(t, func() bool { return p.Stat().AcquiredConns() == 0 }, time.Second, time.Millisecond)
		return
	}
	require.NoError(t, err)
	require.Equal(t, route == "replica", rerouted)
	require.EqualValues(t, size+1, p.Stat().NewConnsCount())
	healthy := next.Conn()
	next.Release()
	reused, err := pool.AcquireLive(ctx, target)
	require.NoError(t, err)
	defer reused.Release()
	require.Same(t, healthy, reused.Conn())
	reused.Release()
	// pgxpool destroys discarded connections asynchronously.
	require.Eventually(t, func() bool { return p.Stat().AcquiredConns() == 0 }, time.Second, time.Millisecond)
}

type checkoutDirect struct {
	pool.DirectPool
	acquire func(context.Context) (*pgxpool.Conn, error)
}

func (d checkoutDirect) AcquireConnection(ctx context.Context) (*pgxpool.Conn, error) {
	return d.acquire(ctx)
}

// A host may embed the fallback pool to attach database metadata.
type wrappedFallback struct{ *pool.FallbackPool }

func TestDisconnectedDirectCheckoutFallsBackToHealthyPrimary(t *testing.T) {
	direct := disconnectedPool(t, 2)
	cfg := direct.Config()
	cfg.MaxConns = 1
	primary, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	defer primary.Close()
	// Use the fixture's last healthy socket for the primary only.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	ready, err := primary.Acquire(ctx)
	require.NoError(t, err)
	healthy := ready.Conn()
	ready.Release()
	var calls, failures int
	p := &pool.FallbackPool{
		Primary: pool.NewPGXPool(primary, pool.PGXHooks{}),
		Direct: checkoutDirect{acquire: func(ctx context.Context) (*pgxpool.Conn, error) {
			calls++
			return direct.Acquire(ctx)
		}},
		Hooks: pool.FallbackHooks{DirectAcquireFailed: func(err error) {
			require.Error(t, err)
			failures++
		}},
	}
	next, err := pool.AcquireLive(ctx, wrappedFallback{p})
	if next != nil {
		defer next.Release()
	}
	require.NoError(t, err)
	require.Same(t, healthy, next.Conn())
	require.Equal(t, 2, calls)
	require.Equal(t, 1, failures)
}

type sizedCheckoutDirect struct{ checkoutDirect }

func (sizedCheckoutDirect) MaxConns() int32 { return 2 }

func TestDirectRetryUsesOwnCapacity(t *testing.T) {
	direct := disconnectedPool(t, 2)
	p := &pool.FallbackPool{
		Primary: &fakePool{acquire: func(context.Context) (*pgxpool.Conn, error) {
			t.Fatal("primary used before exhausting direct retries")
			return nil, nil
		}},
		Direct: sizedCheckoutDirect{checkoutDirect{acquire: direct.Acquire}},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	next, err := pool.AcquireLive(ctx, p)
	require.NoError(t, err)
	defer next.Release()
	require.EqualValues(t, 3, direct.Stat().NewConnsCount())
}

func TestDirectExhaustionLeavesPrimaryRetryBudgetIntact(t *testing.T) {
	direct := disconnectedPool(t, 2)
	primary := disconnectedPool(t, 1)
	p := &pool.FallbackPool{
		Primary: pool.NewPGXPool(primary, pool.PGXHooks{}),
		Direct:  checkoutDirect{acquire: direct.Acquire},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	next, err := pool.AcquireLive(ctx, p)
	require.NoError(t, err)
	defer next.Release()
	require.EqualValues(t, 2, primary.Stat().NewConnsCount())
	require.EqualValues(t, 2, direct.Stat().NewConnsCount())
}

func TestCanceledDirectRetrySkipsPrimary(t *testing.T) {
	direct := disconnectedPool(t, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p := &pool.FallbackPool{
		Primary: &fakePool{acquire: func(context.Context) (*pgxpool.Conn, error) {
			t.Fatal("primary used after cancellation")
			return nil, nil
		}},
		Hooks: pool.FallbackHooks{DirectAcquireFailed: func(error) { t.Fatal("reported caller cancellation as a direct failure") }},
		Direct: checkoutDirect{acquire: func(ctx context.Context) (*pgxpool.Conn, error) {
			c, err := direct.Acquire(ctx)
			cancel()
			return c, err
		}},
	}
	next, err := pool.AcquireLive(ctx, p)
	if next != nil {
		defer next.Release()
	}
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, next)
}

type guardedFallback struct {
	*pool.FallbackPool
	denied error
}

func (p guardedFallback) Acquire(context.Context) (*pgxpool.Conn, error) {
	return nil, p.denied
}

func TestCheckoutPreservesWrapperAdmission(t *testing.T) {
	denied := errors.New("denied by wrapper")
	fallback := &pool.FallbackPool{Primary: &fakePool{acquire: func(context.Context) (*pgxpool.Conn, error) {
		return nil, errors.New("unexpected primary checkout")
	}}}
	runtime := newTestRuntimeWithPools(guardedFallback{fallback, denied}, nil)
	_, _, err := runtime.AcquireConnection(t.Context(), false, time.Time{})
	require.ErrorIs(t, err, denied)
}

type checkoutInstance struct {
	pool.PostgresInstance
	physical *pgxpool.Pool
}

func (i checkoutInstance) AcquireConnection(ctx context.Context) (*pgxpool.Conn, error) {
	return i.physical.Acquire(ctx)
}
func (i checkoutInstance) Stat() *pgxpool.Stat { return i.physical.Stat() }

func TestCheckoutFixedReplicaCapacity(t *testing.T) {
	physical := disconnectedPool(t, 3)
	replica, err := pool.NewReplicaPool(pool.ReplicaPoolConfig{
		PhysicalMaxConns: 3,
		NewBasePool:      func() (pool.ConnectionPool, error) { return physical, nil },
	})
	require.NoError(t, err)
	defer replica.ClosePools()
	p := &pool.FallbackPool{Direct: replica, Primary: &fakePool{acquire: func(context.Context) (*pgxpool.Conn, error) {
		return nil, errors.New("premature primary fallback")
	}}}
	next, err := pool.AcquireLive(t.Context(), p)
	require.NoError(t, err)
	defer next.Release()
	require.EqualValues(t, 4, physical.Stat().NewConnsCount())
}

func TestCheckoutDirectRuntimeCapacity(t *testing.T) {
	physical := disconnectedPool(t, 3)
	direct := pool.NewDirectRuntime(pool.DirectRuntimeConfig{})
	other := disconnectedPool(t, 3)
	direct.State().Store("db", checkoutInstance{physical: physical})
	direct.State().Store("other", checkoutInstance{physical: other})
	direct.State().Store("unhealthy", checkoutInstance{physical: other})
	direct.State().SetHealthyAddresses([]string{"db", "other"})
	require.EqualValues(t, 6, direct.PhysicalMaxConns())
	p := &pool.DirectOnlyPool{Direct: direct}
	next, err := pool.AcquireLive(t.Context(), p)
	require.NoError(t, err)
	defer next.Release()
	require.EqualValues(t, 7, physical.Stat().NewConnsCount()+other.Stat().NewConnsCount())
}
