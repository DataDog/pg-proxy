// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

//go:build integration

package peak_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/internal/itest"
	"github.com/DataDog/pg-proxy/pkg/pool/peak"
	"github.com/DataDog/pg-proxy/pkg/pool/resizable"
)

// TestTrackerAgainstPostgres checks the counts a Tracker installed in real
// pools reports. The subtests share one PostgreSQL container.
func TestTrackerAgainstPostgres(t *testing.T) {
	ctx := context.Background()
	pg, err := itest.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate(context.Background())) })
	url := pg.URL("postgres")

	t.Run("acquire and release", func(t *testing.T) {
		pool, tracker := newTrackedPool(t, url, nil)
		conns := acquireN(t, pool, 3)
		assert.Equal(t, peak.Snapshot{Current: 3, Peak: 3}, tracker.Snapshot())
		assert.Equal(t, int32(3), pool.Stat().AcquiredConns())
		releaseAll(conns)
		assert.Equal(t, peak.Snapshot{Current: 0, Peak: 3}, tracker.Snapshot())
		assert.Equal(t, int32(0), pool.Stat().AcquiredConns())
	})

	t.Run("pool queries are counted", func(t *testing.T) {
		pool, tracker := newTrackedPool(t, url, nil)
		_, err := pool.Exec(ctx, "SELECT 1")
		require.NoError(t, err)
		var one int
		require.NoError(t, pool.QueryRow(ctx, "SELECT 1").Scan(&one))
		assert.Equal(t, peak.Snapshot{Current: 0, Peak: 1}, tracker.Snapshot())
	})

	t.Run("housekeeping acquisitions are not counted", func(t *testing.T) {
		pool, tracker := newTrackedPool(t, url, func(config *pgxpool.Config) {
			// Run pgx's background health check, which takes idle connections
			// with AcquireAllIdle, often during the test.
			config.HealthCheckPeriod = 10 * time.Millisecond
		})
		releaseAll(acquireN(t, pool, 2))

		// The health check may hold the idle connections for a moment.
		var idle []*pgxpool.Conn
		require.Eventually(t, func() bool {
			if idle = pool.AcquireAllIdle(ctx); len(idle) == 2 {
				return true
			}
			releaseAll(idle)
			return false
		}, 5*time.Second, time.Millisecond)
		assert.Equal(t, int32(2), pool.Stat().AcquiredConns())
		assert.Equal(t, peak.Snapshot{Current: 0, Peak: 2}, tracker.Snapshot())
		releaseAll(idle)

		time.Sleep(100 * time.Millisecond)
		assert.Equal(t, peak.Snapshot{Current: 0, Peak: 2}, tracker.Snapshot(),
			"connections returned without Acquire must not change the count")
	})

	t.Run("failed acquire is not counted", func(t *testing.T) {
		pool, tracker := newTrackedPool(t, url, func(config *pgxpool.Config) { config.MaxConns = 1 })
		held := acquireN(t, pool, 1)

		timeout, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		_, err := pool.Acquire(timeout)
		require.Error(t, err)
		assert.Equal(t, peak.Snapshot{Current: 1, Peak: 1}, tracker.Snapshot())

		releaseAll(held)
		assert.Equal(t, int64(0), tracker.Snapshot().Current)
	})

	t.Run("connect failure is not counted", func(t *testing.T) {
		pool, tracker := newTrackedPool(t, url, func(config *pgxpool.Config) {
			config.ConnConfig.Password = "wrong"
			config.ConnConfig.User = "nobody"
		})
		_, err := pool.Acquire(ctx)
		require.Error(t, err)
		assert.Equal(t, peak.Snapshot{}, tracker.Snapshot())
		assert.Equal(t, int32(0), pool.Stat().AcquiredConns())
	})

	t.Run("expired connection release is counted", func(t *testing.T) {
		pool, tracker := newTrackedPool(t, url, func(config *pgxpool.Config) {
			config.MaxConnLifetime = 50 * time.Millisecond
			config.MaxConnLifetimeJitter = 0
		})
		conn := acquireN(t, pool, 1)[0]
		time.Sleep(100 * time.Millisecond)
		conn.Release()
		assert.Equal(t, peak.Snapshot{Current: 0, Peak: 1}, tracker.Snapshot())
		require.Eventually(t, func() bool { return pool.Stat().TotalConns() == 0 },
			5*time.Second, 10*time.Millisecond, "pgx must have destroyed the expired connection")
		assert.Equal(t, int32(0), pool.Stat().AcquiredConns())
	})

	t.Run("reset while handed out", func(t *testing.T) {
		pool, tracker := newTrackedPool(t, url, nil)
		conns := acquireN(t, pool, 2)
		pool.Reset()
		releaseAll(conns)
		assert.Equal(t, peak.Snapshot{Current: 0, Peak: 2}, tracker.Snapshot())
		require.Eventually(t, func() bool { return pool.Stat().TotalConns() == 0 },
			5*time.Second, 10*time.Millisecond, "pgx must have destroyed the reset connections")
		assert.Equal(t, int32(0), pool.Stat().AcquiredConns())
	})

	t.Run("close while handed out", func(t *testing.T) {
		pool, tracker := newTrackedPool(t, url, nil)
		conn := acquireN(t, pool, 1)[0]
		closed := make(chan struct{})
		go func() { pool.Close(); close(closed) }()
		conn.Release()
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatal("Close must return once the connection comes back")
		}
		assert.Equal(t, peak.Snapshot{Current: 0, Peak: 1}, tracker.Snapshot())
		assert.Equal(t, int32(0), pool.Stat().AcquiredConns())
	})

	t.Run("broken connection release is counted", func(t *testing.T) {
		pool, tracker := newTrackedPool(t, url, nil)
		conn := acquireN(t, pool, 1)[0]
		require.NoError(t, conn.Conn().Close(ctx))
		conn.Release()
		assert.Equal(t, int64(0), tracker.Snapshot().Current)
		// pgx destroys a closed connection instead of returning it to the
		// pool; the destruction finishes in the background.
		require.Eventually(t, func() bool { return pool.Stat().TotalConns() == 0 },
			5*time.Second, 10*time.Millisecond, "pgx must have destroyed the closed connection")
	})

	t.Run("resizable pool", func(t *testing.T) {
		tracker := peak.New()
		config := newConfig(t, url, tracker, func(config *pgxpool.Config) { config.MaxConns = 4 })
		pool, err := resizable.New(ctx, config, 3)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		assert.Same(t, tracker, peak.FromPool(pool))

		conns := make([]*pgxpool.Conn, 0, 3)
		for range 3 {
			conn, err := pool.Acquire(ctx)
			require.NoError(t, err)
			conns = append(conns, conn)
		}
		assert.Equal(t, peak.Snapshot{Current: 3, Peak: 3}, tracker.Snapshot())

		// Shrinking retires the extra connections as they come back; the
		// retirement sweep takes idle connections without Acquire.
		require.NoError(t, pool.Resize(1))
		releaseAll(conns)
		assert.Equal(t, peak.Snapshot{Current: 0, Peak: 3}, tracker.Snapshot())
		require.Eventually(t, func() bool { return pool.Stat().AcquiredConns() == 0 },
			5*time.Second, 10*time.Millisecond, "Resizable must finish returning connections")
		require.NoError(t, pool.Ping(ctx))
		assert.Equal(t, peak.Snapshot{Current: 0, Peak: 3}, tracker.Snapshot())
	})
}

// BenchmarkAcquireQueryRelease measures what a Tracker adds to an acquire,
// a query and a release from a real pool.
func BenchmarkAcquireQueryRelease(b *testing.B) {
	ctx := context.Background()
	pg, err := itest.StartPostgres(ctx)
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, pg.Terminate(context.Background())) })
	url := pg.URL("postgres")

	for _, tracked := range []bool{false, true} {
		name := "untracked"
		if tracked {
			name = "tracked"
		}
		b.Run(name, func(b *testing.B) {
			config, err := pgxpool.ParseConfig(url)
			require.NoError(b, err)
			config.MaxConns = 16
			if tracked {
				config.ConnConfig.Tracer = peak.New().Tracer(config.ConnConfig.Tracer)
			}
			pool, err := pgxpool.NewWithConfig(ctx, config)
			require.NoError(b, err)
			defer pool.Close()

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					conn, err := pool.Acquire(ctx)
					if err != nil {
						b.Error(err)
						return
					}
					if _, err := conn.Exec(ctx, ";"); err != nil {
						b.Error(err)
					}
					conn.Release()
				}
			})
		})
	}
}

func newConfig(t *testing.T, url string, tracker *peak.Tracker, configure func(*pgxpool.Config)) *pgxpool.Config {
	t.Helper()
	config, err := pgxpool.ParseConfig(url)
	require.NoError(t, err)
	config.MaxConns = 4
	if configure != nil {
		configure(config)
	}
	config.ConnConfig.Tracer = tracker.Tracer(config.ConnConfig.Tracer)
	return config
}

func newTrackedPool(t *testing.T, url string, configure func(*pgxpool.Config)) (*pgxpool.Pool, *peak.Tracker) {
	t.Helper()
	tracker := peak.New()
	pool, err := pgxpool.NewWithConfig(context.Background(), newConfig(t, url, tracker, configure))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.Same(t, tracker, peak.FromPool(pool))
	return pool, tracker
}

func acquireN(t *testing.T, pool *pgxpool.Pool, n int) []*pgxpool.Conn {
	t.Helper()
	conns := make([]*pgxpool.Conn, 0, n)
	for range n {
		conn, err := pool.Acquire(context.Background())
		require.NoError(t, err)
		conns = append(conns, conn)
	}
	return conns
}

func releaseAll(conns []*pgxpool.Conn) {
	for _, conn := range conns {
		conn.Release()
	}
}
