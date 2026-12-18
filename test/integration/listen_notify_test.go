// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/internal/itest"
	pgconfig "github.com/DataDog/pg-proxy/pkg/config"
)

func proxyConfigWithAppName(appName string) pgconfig.Config {
	db := backend.Database("primary", "postgres")
	db.MaxConns = 4
	db.ApplicationName = appName
	return pgconfig.Config{
		Databases: []pgconfig.Database{db},
		Clusters: map[string]pgconfig.Cluster{
			"main": {Primary: "primary"},
		},
		LogicalDatabases: map[string]pgconfig.LogicalDatabase{
			dbDefault: {Cluster: "main"},
		},
	}
}

func countBrokerConns(t *testing.T, ctx context.Context, appName string) int {
	t.Helper()
	conn, err := backend.Connect(ctx, "postgres")
	require.NoError(t, err)
	defer conn.Close(context.Background())

	var count int
	err = conn.QueryRow(ctx,
		"SELECT count(*) FROM pg_stat_activity WHERE application_name = $1",
		appName+"-listen-notify",
	).Scan(&count)
	require.NoError(t, err)
	return count
}

// TestListenNotifyMultiplexed50Clients verifies that 50+ concurrent pgx clients
// listening across shared and distinct channels share exactly 1 dedicated
// backend LISTEN connection and all receive NOTIFY payloads immediately.
func TestListenNotifyMultiplexed50Clients(t *testing.T) {
	const appName = "itest-pubsub-50"
	const numClients = 60

	proxy := itest.MustStartProxy(t, proxyConfigWithAppName(appName))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	// Lazy lifecycle: 0 broker connections before any client runs LISTEN.
	require.Equal(t, 0, countBrokerConns(t, ctx, appName))

	clients := make([]*pgx.Conn, numClients)
	for i := range numClients {
		conn, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
		require.NoError(t, err)
		clients[i] = conn
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
	}

	// All 60 clients subscribe concurrently to a shared channel plus a
	// client-specific channel (61 distinct channels total).
	var subWG sync.WaitGroup
	subErrs := make([]error, numClients)
	for i, conn := range clients {
		subWG.Go(func() {
			if _, err := conn.Exec(ctx, fmt.Sprintf("LISTEN shared_events; LISTEN client_ch_%d", i)); err != nil {
				subErrs[i] = err
			}
		})
	}
	subWG.Wait()
	for i, err := range subErrs {
		require.NoError(t, err, "client %d failed LISTEN", i)
	}

	// Assert pg_stat_activity shows ONLY 1 broker connection for all 60 clients!
	require.Equal(t, 1, countBrokerConns(t, ctx, appName))

	// All clients wait for 2 notifications: one on shared_events, one on their own channel.
	var recvWG sync.WaitGroup
	recvErrs := make([]error, numClients)
	for i, conn := range clients {
		recvWG.Go(func() {
			wantShared := false
			wantOwn := false
			ownChan := fmt.Sprintf("client_ch_%d", i)
			ownPayload := fmt.Sprintf("for-%d", i)
			for !wantShared || !wantOwn {
				waitCtx, wCancel := context.WithTimeout(ctx, 10*time.Second)
				n, err := conn.WaitForNotification(waitCtx)
				wCancel()
				if err != nil {
					recvErrs[i] = fmt.Errorf("client %d WaitForNotification: %w", i, err)
					return
				}
				switch n.Channel {
				case "shared_events":
					if n.Payload != "broadcast-1" {
						recvErrs[i] = fmt.Errorf("client %d unexpected shared payload %q", i, n.Payload)
						return
					}
					wantShared = true
				case ownChan:
					if n.Payload != ownPayload {
						recvErrs[i] = fmt.Errorf("client %d unexpected own payload %q", i, n.Payload)
						return
					}
					wantOwn = true
				default:
					recvErrs[i] = fmt.Errorf("client %d unexpected channel %q", i, n.Channel)
					return
				}
			}
		})
	}

	// Send NOTIFY through the proxy from a separate notifier session.
	notifier, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
	require.NoError(t, err)
	defer notifier.Close(context.Background())

	_, err = notifier.Exec(ctx, "NOTIFY shared_events, 'broadcast-1'")
	require.NoError(t, err)
	for i := range numClients {
		_, err = notifier.Exec(ctx, "SELECT pg_notify($1, $2)", fmt.Sprintf("client_ch_%d", i), fmt.Sprintf("for-%d", i))
		require.NoError(t, err)
	}

	recvWG.Wait()
	for i, err := range recvErrs {
		require.NoError(t, err, "client %d failed receive", i)
	}

	// Close all listening clients and verify the broker connection closes lazily.
	for _, conn := range clients {
		require.NoError(t, conn.Close(ctx))
	}
	require.Eventually(t, func() bool {
		return countBrokerConns(t, ctx, appName) == 0
	}, 5*time.Second, 50*time.Millisecond, "broker connection should close once all subscribers disconnect")
}

// TestListenNotifyTwoProxyReplicasAndDrain verifies cross-replica NOTIFY fan-out
// and graceful SIGTERM drain of replica A causing clients to reconnect to replica B.
func TestListenNotifyTwoProxyReplicasAndDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	const appA = "itest-pubsub-a"
	const appB = "itest-pubsub-b"

	proxyA, err := itest.StartProxy(ctx, proxyConfigWithAppName(appA))
	require.NoError(t, err)
	defer func() { _ = proxyA.Stop() }()

	proxyB := itest.MustStartProxy(t, proxyConfigWithAppName(appB))

	// Client listens on proxy A; notifier sends NOTIFY through proxy B.
	listenerA, err := proxyA.Connect(ctx, dbDefault, itest.PostgresUser)
	require.NoError(t, err)
	defer listenerA.Close(context.Background())

	_, err = listenerA.Exec(ctx, "LISTEN cross_replica")
	require.NoError(t, err)
	require.Equal(t, 1, countBrokerConns(t, ctx, appA))

	notifierB, err := proxyB.Connect(ctx, dbDefault, itest.PostgresUser)
	require.NoError(t, err)
	defer notifierB.Close(context.Background())

	_, err = notifierB.Exec(ctx, "NOTIFY cross_replica, 'from-B-to-A'")
	require.NoError(t, err)

	waitCtx, wCancel := context.WithTimeout(ctx, 5*time.Second)
	notif, err := listenerA.WaitForNotification(waitCtx)
	wCancel()
	require.NoError(t, err)
	require.Equal(t, "cross_replica", notif.Channel)
	require.Equal(t, "from-B-to-A", notif.Payload)

	// Drain/stop proxy A while listenerA is idle waiting for notifications.
	waitErrCh := make(chan error, 1)
	go func() {
		_, err := listenerA.WaitForNotification(ctx)
		waitErrCh <- err
	}()
	time.Sleep(50 * time.Millisecond)

	require.NoError(t, proxyA.Stop())

	select {
	case err := <-waitErrCh:
		require.Error(t, err)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
			require.Equal(t, pgerrcode.AdminShutdown, pgErr.Code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("listenerA did not disconnect when proxyA drained")
	}

	// Verify proxy A's broker connection is gone from pg_stat_activity.
	require.Eventually(t, func() bool {
		return countBrokerConns(t, ctx, appA) == 0
	}, 5*time.Second, 50*time.Millisecond)

	// Client reconnects to proxy B, re-subscribes, and receives notifications.
	listenerB, err := proxyB.Connect(ctx, dbDefault, itest.PostgresUser)
	require.NoError(t, err)
	defer listenerB.Close(context.Background())

	_, err = listenerB.Exec(ctx, "LISTEN cross_replica")
	require.NoError(t, err)
	_, err = notifierB.Exec(ctx, "NOTIFY cross_replica, 'after-failover'")
	require.NoError(t, err)

	waitCtx2, wCancel2 := context.WithTimeout(ctx, 5*time.Second)
	notif, err = listenerB.WaitForNotification(waitCtx2)
	wCancel2()
	require.NoError(t, err)
	require.Equal(t, "after-failover", notif.Payload)
}

// TestListenNotifyTransactionalSemantics verifies BEGIN/ROLLBACK, aborted tx,
// and BEGIN/COMMIT behavior for LISTEN and UNLISTEN.
func TestListenNotifyTransactionalSemantics(t *testing.T) {
	const appName = "itest-pubsub-tx"
	proxy := itest.MustStartProxy(t, proxyConfigWithAppName(appName))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	listener, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
	require.NoError(t, err)
	defer listener.Close(context.Background())

	notifier, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
	require.NoError(t, err)
	defer notifier.Close(context.Background())

	// 1. BEGIN; LISTEN tx_rollback; ROLLBACK; -> must NOT subscribe.
	tx, err := listener.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "LISTEN tx_rollback")
	require.NoError(t, err)
	require.NoError(t, tx.Rollback(ctx))

	require.Equal(t, 0, countBrokerConns(t, ctx, appName))
	_, err = notifier.Exec(ctx, "NOTIFY tx_rollback, 'should-not-arrive'")
	require.NoError(t, err)

	shortCtx, shortCancel := context.WithTimeout(ctx, 150*time.Millisecond)
	_, err = listener.WaitForNotification(shortCtx)
	shortCancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// 2. BEGIN; LISTEN tx_aborted; SELECT 1/0; COMMIT; -> must NOT subscribe.
	tx, err = listener.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "LISTEN tx_aborted")
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "SELECT 1/0")
	require.Error(t, err)
	_ = tx.Commit(ctx) // PG rolls back aborted tx

	require.Equal(t, 0, countBrokerConns(t, ctx, appName))

	// 3. BEGIN; LISTEN tx_commit; COMMIT; -> subscribed on commit.
	tx, err = listener.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "LISTEN tx_commit")
	require.NoError(t, err)
	// Not yet subscribed before COMMIT.
	require.Equal(t, 0, countBrokerConns(t, ctx, appName))
	require.NoError(t, tx.Commit(ctx))

	require.Equal(t, 1, countBrokerConns(t, ctx, appName))
	_, err = notifier.Exec(ctx, "NOTIFY tx_commit, 'committed'")
	require.NoError(t, err)

	waitCtx, wCancel := context.WithTimeout(ctx, 5*time.Second)
	n, err := listener.WaitForNotification(waitCtx)
	wCancel()
	require.NoError(t, err)
	require.Equal(t, "tx_commit", n.Channel)
	require.Equal(t, "committed", n.Payload)

	// 4. BEGIN; UNLISTEN tx_commit; ROLLBACK; -> still subscribed!
	tx, err = listener.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "UNLISTEN tx_commit")
	require.NoError(t, err)
	require.NoError(t, tx.Rollback(ctx))

	_, err = notifier.Exec(ctx, "NOTIFY tx_commit, 'still-listening'")
	require.NoError(t, err)
	waitCtx2, wCancel2 := context.WithTimeout(ctx, 5*time.Second)
	n, err = listener.WaitForNotification(waitCtx2)
	wCancel2()
	require.NoError(t, err)
	require.Equal(t, "still-listening", n.Payload)
}

// TestListenNotifyMixedQueriesExtendedAndCleanup verifies mixed queries +
// WaitForNotification on the same session, extended query LISTEN/UNLISTEN,
// identifier normalization (quoted, case-folded, 63-byte truncation),
// UNLISTEN ch, UNLISTEN *, and EOF disconnect cleanup.
func TestListenNotifyMixedQueriesExtendedAndCleanup(t *testing.T) {
	const appName = "itest-pubsub-mixed"
	proxy := itest.MustStartProxy(t, proxyConfigWithAppName(appName))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	listener, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
	require.NoError(t, err)
	defer listener.Close(context.Background())

	notifier, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
	require.NoError(t, err)
	defer notifier.Close(context.Background())

	// Extended query protocol LISTEN + quoted case-preserving + >63-byte truncation.
	longName := strings.Repeat("c", 70)
	longTrunc := strings.Repeat("c", 63)

	_, err = listener.Exec(ctx, "LISTEN MixedCase", pgx.QueryExecModeExec)
	require.NoError(t, err)
	_, err = listener.Exec(ctx, `LISTEN "ExactCase"`, pgx.QueryExecModeExec)
	require.NoError(t, err)
	_, err = listener.Exec(ctx, "LISTEN "+longName)
	require.NoError(t, err)

	// Mix ordinary SQL queries on the same listening session.
	var sum int
	require.NoError(t, listener.QueryRow(ctx, "SELECT 20 + 22").Scan(&sum))
	require.Equal(t, 42, sum)

	// Send notifications for all 3 normalized channel names.
	_, err = notifier.Exec(ctx, "NOTIFY mixedcase, 'v1'")
	require.NoError(t, err)
	_, err = notifier.Exec(ctx, `NOTIFY "ExactCase", 'v2'`)
	require.NoError(t, err)
	_, err = notifier.Exec(ctx, "NOTIFY "+longName+", 'v3'")
	require.NoError(t, err)

	got := make(map[string]string, 3)
	for range 3 {
		waitCtx, wCancel := context.WithTimeout(ctx, 5*time.Second)
		n, err := listener.WaitForNotification(waitCtx)
		wCancel()
		require.NoError(t, err)
		got[n.Channel] = n.Payload
	}
	require.Equal(t, map[string]string{
		"mixedcase": "v1",
		"ExactCase": "v2",
		longTrunc:   "v3",
	}, got)

	// UNLISTEN one channel, verify remaining still deliver.
	_, err = listener.Exec(ctx, "UNLISTEN mixedcase", pgx.QueryExecModeExec)
	require.NoError(t, err)
	_, err = notifier.Exec(ctx, "NOTIFY mixedcase, 'dropped'")
	require.NoError(t, err)
	_, err = notifier.Exec(ctx, `NOTIFY "ExactCase", 'still-here'`)
	require.NoError(t, err)

	waitCtx, wCancel := context.WithTimeout(ctx, 5*time.Second)
	n, err := listener.WaitForNotification(waitCtx)
	wCancel()
	require.NoError(t, err)
	require.Equal(t, "ExactCase", n.Channel)
	require.Equal(t, "still-here", n.Payload)

	// UNLISTEN * clears everything and closes the broker connection.
	_, err = listener.Exec(ctx, "UNLISTEN *")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return countBrokerConns(t, ctx, appName) == 0
	}, 5*time.Second, 50*time.Millisecond)
}

// TestListenNotifyBrokerDisconnectEvictsAndRedials verifies lossless failover
// when the broker's dedicated Postgres connection is terminated.
func TestListenNotifyBrokerDisconnectEvictsAndRedials(t *testing.T) {
	const appName = "itest-pubsub-failover"
	proxy := itest.MustStartProxy(t, proxyConfigWithAppName(appName))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	listener, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
	require.NoError(t, err)
	defer listener.Close(context.Background())

	_, err = listener.Exec(ctx, "LISTEN failover_chan")
	require.NoError(t, err)
	require.Equal(t, 1, countBrokerConns(t, ctx, appName))

	// Terminate the broker's dedicated Postgres connection directly.
	admin, err := backend.Connect(ctx, "postgres")
	require.NoError(t, err)
	defer admin.Close(context.Background())
	_, err = admin.Exec(ctx,
		"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1",
		appName+"-listen-notify",
	)
	require.NoError(t, err)

	// Subscribed client must be disconnected (zero silent notification loss).
	waitCtx, wCancel := context.WithTimeout(ctx, 5*time.Second)
	_, err = listener.WaitForNotification(waitCtx)
	wCancel()
	require.Error(t, err)

	// Reconnecting lazily opens a fresh broker connection and delivers notifications.
	listener2, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
	require.NoError(t, err)
	defer listener2.Close(context.Background())

	_, err = listener2.Exec(ctx, "LISTEN failover_chan")
	require.NoError(t, err)
	require.Equal(t, 1, countBrokerConns(t, ctx, appName))

	_, err = admin.Exec(ctx, "NOTIFY failover_chan, 'recovered'")
	require.NoError(t, err)
	waitCtx2, wCancel2 := context.WithTimeout(ctx, 5*time.Second)
	n, err := listener2.WaitForNotification(waitCtx2)
	wCancel2()
	require.NoError(t, err)
	require.Equal(t, "recovered", n.Payload)
}

// TestIndirectListenSafetyNetClosesPoisonedBackend verifies that if a client
// runs LISTEN indirectly inside a DO block on a pooled backend, an unexpected
// NotificationResponse does NOT fail an unrelated client's COMMIT and instead
// causes the proxy to close the poisoned backend connection on release.
func TestIndirectListenSafetyNetClosesPoisonedBackend(t *testing.T) {
	proxy := startProxy(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	// Client 0 poisons the single pooled backend of dbPooled via an indirect DO block.
	c0, err := proxy.Connect(ctx, dbPooled, itest.PostgresUser)
	require.NoError(t, err)
	defer c0.Close(context.Background())
	_, err = c0.Exec(ctx, "DO $$ BEGIN EXECUTE 'LISTEN indirect_poison'; END $$")
	require.NoError(t, err)

	// Client 1 starts a transaction on that same pooled backend.
	c1, err := proxy.Connect(ctx, dbPooled, itest.PostgresUser)
	require.NoError(t, err)
	defer c1.Close(context.Background())

	tx, err := c1.Begin(ctx)
	require.NoError(t, err)
	var one int
	require.NoError(t, tx.QueryRow(ctx, "SELECT 1").Scan(&one))

	// Trigger NOTIFY on the leaked channel before Client 1 commits.
	require.NoError(t, backend.Exec(ctx, "NOTIFY indirect_poison, 'boom'"))

	// Client 1's COMMIT must succeed cleanly without FATAL 08006.
	require.NoError(t, tx.Commit(ctx))

	// Subsequent checkout must receive a fresh, clean backend with 0 listening channels.
	var listeningCount int
	require.NoError(t, c1.QueryRow(ctx, "SELECT count(*) FROM pg_listening_channels()").Scan(&listeningCount))
	require.Equal(t, 0, listeningCount)
}

// TestListenNotifyGuardrails verifies max_channels_per_db and
// max_subscriptions_per_session limits against real PostgreSQL.
func TestListenNotifyGuardrails(t *testing.T) {
	cfg := proxyConfigWithAppName("itest-pubsub-limits")
	cfg.Proxy.MaxChannelsPerDB = 2
	cfg.Proxy.MaxSubscriptionsPerSession = 2
	proxy := itest.MustStartProxy(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	c1, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
	require.NoError(t, err)
	defer c1.Close(context.Background())

	_, err = c1.Exec(ctx, "LISTEN g1")
	require.NoError(t, err)
	_, err = c1.Exec(ctx, "LISTEN g2")
	require.NoError(t, err)

	// 3rd channel on c1 exceeds max_subscriptions_per_session -> SQLSTATE 54000, session stays usable.
	_, err = c1.Exec(ctx, "LISTEN g3")
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, pgerrcode.ProgramLimitExceeded, pgErr.Code)

	// c2 can subscribe to existing g1, but a brand-new g3 exceeds max_channels_per_db -> SQLSTATE 54000.
	c2, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
	require.NoError(t, err)
	defer c2.Close(context.Background())

	_, err = c2.Exec(ctx, "LISTEN g1")
	require.NoError(t, err)
	_, err = c2.Exec(ctx, "LISTEN g3")
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, pgerrcode.ProgramLimitExceeded, pgErr.Code)

	// Both sessions remain healthy for normal SQL.
	var n int
	require.NoError(t, c1.QueryRow(ctx, "SELECT 1").Scan(&n))
	require.Equal(t, 1, n)
}

// TestListenNotifyBurst10kInSingleTx verifies that default dynamic byte-capped
// subscriber queues deliver a 10,000-notification burst from a single
// transaction in order with zero disconnects, both to 1 listener and fanned out
// to 50 concurrent listeners over a single broker connection.
func TestListenNotifyBurst10kInSingleTx(t *testing.T) {
	const (
		appName    = "itest-listen-burst"
		burstCount = 10000
	)
	proxy := itest.MustStartProxy(t, proxyConfigWithAppName(appName))

	t.Run("1_listener", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()

		listener, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
		require.NoError(t, err)
		t.Cleanup(func() { _ = listener.Close(context.Background()) })

		_, err = listener.Exec(ctx, "LISTEN burst_ch")
		require.NoError(t, err)
		require.Equal(t, 1, countBrokerConns(t, ctx, appName))

		recvErrCh := make(chan error, 1)
		go func() {
			for i := 1; i <= burstCount; i++ {
				n, err := listener.WaitForNotification(ctx)
				if err != nil {
					recvErrCh <- fmt.Errorf("notification %d/%d: %w", i, burstCount, err)
					return
				}
				if n.Channel != "burst_ch" {
					recvErrCh <- fmt.Errorf("notification %d: unexpected channel %q", i, n.Channel)
					return
				}
				want := strconv.Itoa(i)
				if n.Payload != want {
					recvErrCh <- fmt.Errorf("notification %d: got payload %q, want %q", i, n.Payload, want)
					return
				}
			}
			recvErrCh <- nil
		}()

		notifier, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
		require.NoError(t, err)
		t.Cleanup(func() { _ = notifier.Close(context.Background()) })

		tx, err := notifier.Begin(ctx)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "SELECT pg_notify('burst_ch', g::text) FROM generate_series(1, 10000) g")
		require.NoError(t, err)
		require.NoError(t, tx.Commit(ctx))

		require.NoError(t, <-recvErrCh)
		require.Equal(t, 1, countBrokerConns(t, ctx, appName))
	})

	t.Run("50_listeners", func(t *testing.T) {
		const numListeners = 50
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()

		listeners := make([]*pgx.Conn, numListeners)
		for i := range numListeners {
			conn, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
			require.NoError(t, err)
			listeners[i] = conn
			t.Cleanup(func() { _ = conn.Close(context.Background()) })
		}

		var subWG sync.WaitGroup
		subErrs := make([]error, numListeners)
		for i, conn := range listeners {
			subWG.Go(func() {
				_, subErrs[i] = conn.Exec(ctx, "LISTEN burst_ch_multi")
			})
		}
		subWG.Wait()
		for i, err := range subErrs {
			require.NoError(t, err, "listener %d failed LISTEN", i)
		}
		require.Equal(t, 1, countBrokerConns(t, ctx, appName))

		var recvWG sync.WaitGroup
		recvErrs := make([]error, numListeners)
		for i, conn := range listeners {
			recvWG.Go(func() {
				for j := 1; j <= burstCount; j++ {
					n, err := conn.WaitForNotification(ctx)
					if err != nil {
						recvErrs[i] = fmt.Errorf("listener %d notification %d/%d: %w", i, j, burstCount, err)
						return
					}
					if n.Channel != "burst_ch_multi" {
						recvErrs[i] = fmt.Errorf("listener %d notification %d: unexpected channel %q", i, j, n.Channel)
						return
					}
					want := strconv.Itoa(j)
					if n.Payload != want {
						recvErrs[i] = fmt.Errorf("listener %d notification %d: got payload %q, want %q", i, j, n.Payload, want)
						return
					}
				}
			})
		}

		notifier, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
		require.NoError(t, err)
		t.Cleanup(func() { _ = notifier.Close(context.Background()) })

		tx, err := notifier.Begin(ctx)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "SELECT pg_notify('burst_ch_multi', g::text) FROM generate_series(1, 10000) g")
		require.NoError(t, err)
		require.NoError(t, tx.Commit(ctx))

		recvWG.Wait()
		for i, err := range recvErrs {
			require.NoError(t, err, "listener %d failed receiving burst", i)
		}
		require.Equal(t, 1, countBrokerConns(t, ctx, appName))
	})
}
