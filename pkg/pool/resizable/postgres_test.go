// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

//go:build integration

package resizable

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/puddle/v2"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/internal/itest"
)

func TestBackendSocketLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	dsn := os.Getenv("PG_PROXY_TEST_DATABASE_URL")
	if dsn == "" {
		pg, err := itest.StartPostgres(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = pg.Terminate(context.Background()) })
		dsn = pg.URL("postgres")
	}
	pool := func(t *testing.T, setup func(*pgxpool.Config)) *Resizable {
		t.Helper()
		cfg, err := pgxpool.ParseConfig(dsn)
		require.NoError(t, err)
		cfg.MaxConns = 4
		if setup != nil {
			setup(cfg)
		}
		p, err := New(ctx, cfg, 1)
		require.NoError(t, err)
		t.Cleanup(p.Close)
		return p
	}
	for _, mode := range []string{"force_close", "release_veto"} {
		t.Run(mode, func(t *testing.T) {
			entered, permit := make(chan struct{}), make(chan struct{})
			var unblock sync.Once
			var dials atomic.Int32
			p := pool(t, func(c *pgxpool.Config) {
				dial := c.ConnConfig.DialFunc
				c.ConnConfig.DialFunc = func(ctx context.Context, n, a string) (net.Conn, error) {
					conn, err := dial(ctx, n, a)
					if err == nil && dials.Add(1) == 1 {
						return &blockedClose{conn, entered, permit}, nil
					}
					return conn, err
				}
				if mode == "release_veto" {
					c.AfterRelease = func(*pgx.Conn) bool { return false }
				}
			})
			defer unblock.Do(func() { close(permit) })
			first, err := p.Acquire(ctx)
			require.NoError(t, err)
			defer first.Release()
			pid := first.Conn().PgConn().PID()
			result := make(chan error, 1)
			go func() {
				conn, err := p.Acquire(ctx)
				if err == nil {
					if conn.Conn().PgConn().PID() == pid {
						err = errors.New("reused a closed backend")
					}
					conn.Release()
				}
				result <- err
			}()
			waitQueue(t, p.gate, 1)
			if mode == "release_veto" {
				first.Release()
			} else {
				go first.Conn().PgConn().Conn().Close()
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.EqualValues(t, 1, p.TotalConnectionsOpen())
			require.EqualValues(t, 1, dials.Load())
			unblock.Do(func() { close(permit) })
			require.NoError(t, <-result)
			require.EqualValues(t, 2, dials.Load())
		})
	}
	t.Run("canceled_constructor_publishes_idle", func(t *testing.T) {
		entered, permit := make(chan struct{}), make(chan struct{})
		var once sync.Once
		p := pool(t, func(c *pgxpool.Config) {
			c.AfterConnect = func(context.Context, *pgx.Conn) error { close(entered); <-permit; return nil }
		})
		defer once.Do(func() { close(permit) })
		short, stop := context.WithCancel(ctx)
		defer stop()
		result := make(chan error, 1)
		go func() {
			conn, err := p.Acquire(short)
			if conn != nil {
				conn.Release()
			}
			result <- err
		}()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		stop()
		require.ErrorIs(t, <-result, context.Canceled)
		require.EqualValues(t, 1, p.TotalConnectionsOpen())
		go func() {
			conn, err := p.Acquire(ctx)
			if conn != nil {
				conn.Release()
			}
			result <- err
		}()
		waitQueue(t, p.gate, 1)
		once.Do(func() { close(permit) })
		require.NoError(t, <-result)
	})
	t.Run("idle_reuse_during_dial_then_quiet_shrink", func(t *testing.T) {
		entered, permit := make(chan struct{}), make(chan struct{})
		var dials atomic.Int32
		var unblock sync.Once
		p := pool(t, func(c *pgxpool.Config) {
			dial := c.ConnConfig.DialFunc
			c.ConnConfig.DialFunc = func(ctx context.Context, n, a string) (net.Conn, error) {
				if dials.Add(1) == 2 {
					close(entered)
					<-permit
				}
				return dial(ctx, n, a)
			}
		})
		defer unblock.Do(func() { close(permit) })
		require.NoError(t, p.Resize(2))
		first, err := p.Acquire(ctx)
		require.NoError(t, err)
		defer first.Release()
		pid := first.Conn().PgConn().PID()
		done := make(chan error, 1)
		go func() {
			second, err := p.Acquire(ctx)
			if second != nil {
				second.Release()
			}
			done <- err
		}()
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("second dial did not start")
		}
		first.Release()
		short, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		reused, err := p.Acquire(short)
		require.NoError(t, err)
		defer reused.Release()
		require.Equal(t, pid, reused.Conn().PgConn().PID())
		reused.Release()
		unblock.Do(func() { close(permit) })
		require.NoError(t, <-done)
		require.EqualValues(t, 2, p.TotalConnectionsOpen())
		require.NoError(t, p.Resize(1))
		require.Eventually(t, func() bool { return p.TotalConnectionsOpen() == 1 && p.Stat().IdleConns() == 1 }, time.Second, time.Millisecond)
	})
	t.Run("idle_checkout_validation_at_limit", func(t *testing.T) {
		entered, permit := make(chan struct{}), make(chan struct{})
		var armed atomic.Bool
		var unblock sync.Once
		p := pool(t, func(c *pgxpool.Config) {
			c.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool {
				if armed.CompareAndSwap(true, false) {
					close(entered)
					<-permit
				}
				return false
			}
		})
		defer unblock.Do(func() { close(permit) })
		require.NoError(t, p.Resize(2))
		a, err := p.Acquire(ctx)
		require.NoError(t, err)
		b, err := p.Acquire(ctx)
		require.NoError(t, err)
		a.Release()
		b.Release()
		require.Eventually(t, func() bool { return p.Stat().IdleConns() == 2 }, time.Second, time.Millisecond)
		armed.Store(true)
		done := make(chan error, 1)
		go func() {
			c, err := p.Acquire(ctx)
			if c != nil {
				c.Release()
			}
			done <- err
		}()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		short, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		other, err := p.Acquire(short)
		require.NoError(t, err, "the other idle backend must stay available while the first checkout validates")
		other.Release()
		unblock.Do(func() { close(permit) })
		require.NoError(t, <-done)
		require.EqualValues(t, 2, p.TotalConnectionsOpen())
	})
	t.Run("cancel_in_startup_hook_at_limit", func(t *testing.T) {
		var validations atomic.Int32
		p := pool(t, func(c *pgxpool.Config) {
			c.ConnConfig.ValidateConnect = func(ctx context.Context, backend *pgconn.PgConn) error {
				validations.Add(1)
				return backend.CancelRequest(ctx)
			}
		})
		require.NoError(t, p.Ping(ctx))
		require.EqualValues(t, 1, validations.Load())
		require.EqualValues(t, 1, p.TotalConnectionsOpen())
	})
	t.Run("cancel_query_at_limit", func(t *testing.T) {
		p := pool(t, nil)
		conn, err := p.Acquire(ctx)
		require.NoError(t, err)
		defer conn.Release()
		observer, err := pgx.Connect(ctx, dsn)
		require.NoError(t, err)
		defer observer.Close(ctx)
		backend := conn.Conn().PgConn()
		pid := backend.PID()
		done := make(chan error, 1)
		go func() { _, err := conn.Exec(ctx, "select pg_sleep(5)"); done <- err }()
		require.Eventually(t, func() bool {
			var active bool
			return observer.QueryRow(ctx, "select state='active' and wait_event='PgSleep' from pg_stat_activity where pid=$1", pid).Scan(&active) == nil && active
		}, 3*time.Second, time.Millisecond)
		require.NoError(t, backend.CancelRequest(ctx))
		var pgErr *pgconn.PgError
		require.ErrorAs(t, <-done, &pgErr)
		require.Equal(t, "57014", pgErr.Code)
		require.EqualValues(t, 1, p.TotalConnectionsOpen())
	})
	t.Run("close_wakes_before_drain", func(t *testing.T) {
		p := pool(t, nil)
		conn, err := p.Acquire(ctx)
		require.NoError(t, err)
		defer conn.Release()
		done := make(chan error, 3)
		for range cap(done) {
			go func() {
				c, err := p.Acquire(ctx)
				if c != nil {
					c.Release()
				}
				done <- err
			}()
		}
		waitQueue(t, p.gate, cap(done))
		go p.Close()
		for range cap(done) {
			select {
			case err := <-done:
				require.ErrorIs(t, err, puddle.ErrClosedPool)
			case <-time.After(time.Second):
				t.Fatal("waiter blocked on checked-out connection")
			}
		}
	})
	t.Run("mixed_fallback_error", func(t *testing.T) {
		want := errors.New("backend dial failed")
		var p *Resizable
		var attempts atomic.Int32
		p = pool(t, func(c *pgxpool.Config) {
			cfg := c.ConnConfig
			cfg.Fallbacks = []*pgconn.FallbackConfig{{Host: cfg.Host, Port: cfg.Port, TLSConfig: cfg.TLSConfig}}
			dial := cfg.DialFunc
			cfg.DialFunc = func(ctx context.Context, n, a string) (net.Conn, error) {
				if attempts.Add(1) == 2 {
					// The primary fails for a real reason; the fallback then hits capacity.
					if err := p.Resize(1); err != nil {
						return nil, err
					}
					return nil, want
				}
				return dial(ctx, n, a)
			}
		})
		require.NoError(t, p.Resize(2))
		held, err := p.Acquire(ctx)
		require.NoError(t, err)
		defer held.Release()
		short, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		_, err = p.Acquire(short)
		require.ErrorIs(t, err, want)
		require.ErrorIs(t, err, errVirtualConnectionLimit)
		require.EqualValues(t, 2, attempts.Load())
	})
	t.Run("after_net_connect_replacement", func(t *testing.T) {
		var dials atomic.Int32
		p := pool(t, func(c *pgxpool.Config) {
			host, port := c.ConnConfig.Host, c.ConnConfig.Port
			dial := c.ConnConfig.DialFunc
			c.ConnConfig.DialFunc = func(ctx context.Context, n, a string) (net.Conn, error) {
				dials.Add(1)
				return dial(ctx, n, a)
			}
			c.ConnConfig.Config.AfterNetConnect = func(ctx context.Context, _ *pgconn.Config, conn net.Conn) (net.Conn, error) {
				// Close the dialed transport and hand back one opened outside
				// the wrapped dialer, as a tunneling hook would.
				_ = conn.Close()
				var d net.Dialer
				return d.DialContext(ctx, "tcp", net.JoinHostPort(host, strconv.Itoa(int(port))))
			}
		})
		first, err := p.Acquire(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 1, dials.Load())
		require.EqualValues(t, 1, p.TotalConnectionsOpen())
		pid := first.Conn().PgConn().PID()

		// The replacement stays counted: at a limit of one, a second caller
		// queues instead of dialing.
		done := make(chan error, 1)
		go func() {
			conn, err := p.Acquire(ctx)
			if conn != nil {
				if conn.Conn().PgConn().PID() != pid {
					err = errors.New("replacement backend was discarded on release")
				}
				conn.Release()
			}
			done <- err
		}()
		waitQueue(t, p.gate, 1)

		first.Release()
		require.NoError(t, <-done)
		require.EqualValues(t, 1, dials.Load(), "release must reuse the registered replacement, not dial again")
		require.EqualValues(t, 1, p.TotalConnectionsOpen())
	})
	t.Run("expired_idle_destroy_keeps_idle_visible", func(t *testing.T) {
		closeEntered, closePermit := make(chan struct{}), make(chan struct{})
		connectEntered, connectPermit := make(chan struct{}), make(chan struct{})
		var unblockClose, unblockConnect sync.Once
		var dials, connects atomic.Int32
		p := pool(t, func(c *pgxpool.Config) {
			c.MaxConnLifetime = 100 * time.Millisecond
			dial := c.ConnConfig.DialFunc
			c.ConnConfig.DialFunc = func(ctx context.Context, n, a string) (net.Conn, error) {
				conn, err := dial(ctx, n, a)
				if err == nil && dials.Add(1) == 1 {
					return &blockedClose{conn, closeEntered, closePermit}, nil
				}
				return conn, err
			}
			before := c.BeforeConnect
			c.BeforeConnect = func(ctx context.Context, cc *pgx.ConnConfig) error {
				if before != nil {
					if err := before(ctx, cc); err != nil {
						return err
					}
				}
				if connects.Add(1) == 2 {
					// The retry after the expired destroy stalls here, before
					// its dial, holding its grant.
					close(connectEntered)
					<-connectPermit
				}
				return nil
			}
		})
		defer unblockClose.Do(func() { close(closePermit) })
		defer unblockConnect.Do(func() { close(connectPermit) })
		require.NoError(t, p.Resize(2))

		// One connection ages out while idle; its transport close then sticks.
		expiring, err := p.Acquire(ctx)
		require.NoError(t, err)
		expiring.Release()
		require.Eventually(t, func() bool { return p.Stat().IdleConns() == 1 }, time.Second, time.Millisecond)
		time.Sleep(150 * time.Millisecond)

		// A waiter takes the expired idle connection; its close sticks and
		// the retry stalls before dialing, holding its grant.
		retry := make(chan error, 1)
		go func() {
			conn, err := p.Acquire(ctx)
			if conn != nil {
				conn.Release()
			}
			retry <- err
		}()
		select {
		case <-closeEntered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		select {
		case <-connectEntered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}

		// While the expired socket is still closing, a fresh backend is held
		// and then released: another waiter must be able to reuse it.
		held := make(chan *pgxpool.Conn, 1)
		go func() {
			conn, err := p.Acquire(ctx)
			if err != nil {
				retry <- err
				return
			}
			held <- conn
		}()
		fresh, ok := <-held
		require.True(t, ok, "fresh backend never acquired")
		heldPid := fresh.Conn().PgConn().PID()
		fresh.Release()
		require.Eventually(t, func() bool { return p.Stat().IdleConns() == 1 }, time.Second, time.Millisecond)

		short, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		other, err := p.Acquire(short)
		require.NoError(t, err, "healthy idle backend hidden behind a pending retry grant")
		require.Equal(t, heldPid, other.Conn().PgConn().PID())
		other.Release()

		unblockConnect.Do(func() { close(connectPermit) })
		require.NoError(t, <-retry)
		unblockClose.Do(func() { close(closePermit) })
		// The stalled retry settles on the released backend instead of dialing.
		require.EqualValues(t, 2, dials.Load())
	})
	t.Run("standalone_config_dials_beyond_pool_limit", func(t *testing.T) {
		p := pool(t, nil)
		held, err := p.Acquire(ctx)
		require.NoError(t, err)
		copies := [2]*pgx.ConnConfig{held.Conn().Config(), held.Conn().Config()}

		standalone, err := pgx.ConnectConfig(ctx, copies[0])
		require.NoError(t, err, "copied config must dial while the source pool is at its limit")
		require.EqualValues(t, 1, p.TotalConnectionsOpen())
		var one int
		require.NoError(t, standalone.QueryRow(ctx, "select 1").Scan(&one))
		require.Equal(t, 1, one)
		standalone.Close(ctx)
		require.EqualValues(t, 1, p.TotalConnectionsOpen())

		held.Release()
		p.Close()
		afterClose, err := pgx.ConnectConfig(ctx, copies[1])
		require.NoError(t, err, "copied config must dial after the source pool closes")
		afterClose.Close(ctx)
	})
	t.Run("reject_after_connect_and_reset", func(t *testing.T) {
		want := errors.New("reject backend")
		var attempts atomic.Int32
		p := pool(t, func(c *pgxpool.Config) {
			c.AfterConnect = func(context.Context, *pgx.Conn) error {
				if attempts.Add(1) == 1 {
					return want
				}
				return nil
			}
		})
		_, err := p.Acquire(ctx)
		require.ErrorIs(t, err, want)
		require.Zero(t, p.TotalConnectionsOpen())
		require.NoError(t, p.Ping(ctx))
		p.Reset()
		require.Eventually(t, func() bool { return p.TotalConnectionsOpen() == 0 }, time.Second, time.Millisecond)
		require.NoError(t, p.Ping(ctx))
	})
}
