// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

//go:build integration

package backend

import (
	"context"
	"io"
	"maps"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"

	"github.com/DataDog/pg-proxy/internal/itest"
	"github.com/DataDog/pg-proxy/pkg/link"
	"github.com/DataDog/pg-proxy/pkg/pool"
	"github.com/DataDog/pg-proxy/pkg/query"
	"github.com/DataDog/pg-proxy/pkg/session"
)

func TestSyncStandbyContinuousReadsAndPromotion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	primary, err := itest.StartPostgres(ctx, itest.WithContainerOptions(testcontainers.WithExposedPorts("5432/tcp", "5433/tcp")))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, primary.Terminate(context.Background())) })
	require.NoError(t, primary.Exec(ctx,
		"CREATE TABLE fallback_records (id integer)", "INSERT INTO fallback_records VALUES (1)",
		"SELECT pg_create_physical_replication_slot('standby_b')"))
	run := func(args ...string) {
		t.Helper()
		code, output, err := primary.Container().Exec(ctx, args, tcexec.WithUser("postgres"))
		require.NoError(t, err)
		message, err := io.ReadAll(output)
		require.NoError(t, err)
		require.Zerof(t, code, "standby setup: %s", message)
	}
	run("pg_basebackup", "-d", "host=127.0.0.1 user=postgres password=postgres application_name=standby_b",
		"-D", "/tmp/read-standby", "-R", "-S", "standby_b", "-X", "stream", "--checkpoint=fast")
	run("pg_ctl", "-D", "/tmp/read-standby", "-l", "/tmp/read-standby.log", "-o",
		"-p 5433 -c unix_socket_directories=/tmp -c listen_addresses=* -c synchronous_commit=remote_apply", "-w", "start")
	port, err := primary.Container().MappedPort(ctx, "5433/tcp")
	require.NoError(t, err)
	standbyURL, err := url.Parse(primary.URL("postgres"))
	require.NoError(t, err)
	standbyURL.Host = net.JoinHostPort(primary.Host, port.Port())
	standbyAdmin, err := pgx.Connect(ctx, standbyURL.String())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, standbyAdmin.Close(context.Background())) })
	require.NoError(t, primary.Exec(ctx,
		"ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (standby_b)'",
		"ALTER SYSTEM SET synchronous_commit = 'remote_apply'", "SELECT pg_reload_conf()"))

	checker := pool.NewSQLHealthChecker(ctx, pool.SQLHealthCheckPoolsConfig{}, pool.SQLHealthCheckerConfig{})
	t.Cleanup(checker.Close)
	probe := func(address, connString string) pool.SQLHealthCheckResult {
		t.Helper()
		outcome := checker.Check(ctx, []string{address}, func(string) string { return connString }, nil, nil, nil)
		require.Len(t, outcome.Results, 1)
		require.NoError(t, outcome.Results[0].Err)
		return outcome.Results[0]
	}
	leader := probe("192.0.2.1", primary.URL("postgres"))
	require.Equal(t, "remote_apply", leader.Metadata.SynchronousCommit)
	var standby pool.SQLHealthCheckResult
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		standby = probe("192.0.2.2", standbyURL.String())
		assert.True(c, standby.HasReplayedPrimaryWAL(leader))
	}, 10*time.Second, 50*time.Millisecond)

	_, err = standbyAdmin.Exec(ctx, "SELECT pg_wal_replay_pause()")
	require.NoError(t, err)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var state string
		if assert.NoError(c, standbyAdmin.QueryRow(ctx, "SELECT pg_get_wal_replay_pause_state()").Scan(&state)) {
			assert.Equal(c, "paused", state)
		}
	}, 10*time.Second, 50*time.Millisecond)
	admin, err := primary.Connect(ctx, "postgres")
	require.NoError(t, err)
	_, err = admin.Exec(ctx, "SET synchronous_commit = local; INSERT INTO fallback_records VALUES (2)")
	require.NoError(t, err)
	require.NoError(t, admin.Close(ctx))
	leader = probe("192.0.2.1", primary.URL("postgres"))
	standby = probe("192.0.2.2", standbyURL.String())
	require.False(t, standby.HasReplayedPrimaryWAL(leader))

	var mu sync.Mutex
	snapshot := pool.HealthStateSnapshot{
		Resolved: []string{leader.IP, standby.IP},
		Health:   map[string]pool.InstanceHealth{leader.IP: {Healthy: true, SQLResult: leader}, standby.IP: {SQLResult: standby}},
	}
	var physicalStandby *pgxpool.Pool
	var recoverDuringAcquire atomic.Bool
	pgk := pool.NewPGKPool(pool.PGKPoolConfig{
		Direct: pool.NewDirectRuntime(pool.DirectRuntimeConfig{}), Discover: func() []string { return nil }, Initialize: true,
		SyncStandby: &pool.SyncStandbyConfig{
			Health: func() pool.HealthStateSnapshot {
				mu.Lock()
				defer mu.Unlock()
				return pool.HealthStateSnapshot{Health: maps.Clone(snapshot.Health), Resolved: append([]string(nil), snapshot.Resolved...)}
			},
			NewPool: func(address string) pool.Pool {
				require.Equal(t, standby.IP, address)
				physicalStandby, err = pgxpool.New(ctx, standbyURL.String())
				require.NoError(t, err)
				return &standbyAcquireHookPool{
					Pool: pool.NewPGXPool(physicalStandby, pool.PGXHooks{}),
					afterAcquire: func() {
						if recoverDuringAcquire.Swap(false) {
							mu.Lock()
							snapshot.Health[leader.IP] = pool.InstanceHealth{Healthy: true, SQLResult: leader}
							mu.Unlock()
						}
					},
				}
			},
		},
	})
	physicalPrimary, err := pgxpool.New(ctx, primary.URL("postgres"))
	require.NoError(t, err)
	runtime := New(Config{Primary: &pool.FallbackPool{Direct: pgk, Primary: pool.NewPGXPool(physicalPrimary, pool.PGXHooks{})}})
	t.Cleanup(runtime.Close)
	require.True(t, runtime.ReadFallbackRequired(), "classify reads while the primary is healthy")
	readRequest := session.LinkRequest{ForReadQuery: true, ForReadFallback: true}
	lagging, err := runtime.Checkout(ctx, readRequest)
	require.NoError(t, err)
	require.False(t, lagging.Meta.Rerouted, "a lagging standby leaves reads on the healthy primary")
	require.Equal(t, [][]string{{"off"}}, queryFallbackLink(t, lagging.Link, "SHOW in_hot_standby"))
	require.NoError(t, lagging.Link.Release())
	mu.Lock()
	snapshot.Health[leader.IP] = pool.InstanceHealth{}
	mu.Unlock()
	require.True(t, runtime.ReadFallbackRequired(), "reads still need classification when the standby is lagging")
	selected, reason := runtime.selector.selectSyncStandby()
	require.Nil(t, selected)
	require.Equal(t, "standby_wal_behind", reason)
	_, err = standbyAdmin.Exec(ctx, "SELECT pg_wal_replay_resume()")
	require.NoError(t, err)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		standby = probe("192.0.2.2", standbyURL.String())
		assert.True(c, standby.HasReplayedPrimaryWAL(leader))
	}, 10*time.Second, 50*time.Millisecond)
	mu.Lock()
	snapshot.Health[standby.IP] = pool.InstanceHealth{SQLResult: standby}
	snapshot.Health[leader.IP] = pool.InstanceHealth{Healthy: true, SQLResult: leader}
	mu.Unlock()
	require.True(t, runtime.ReadFallbackRequired())
	writeCheckout, err := runtime.Checkout(ctx, session.LinkRequest{})
	require.NoError(t, err)
	require.False(t, writeCheckout.Meta.Rerouted, "unclassified traffic still targets primary")
	require.Equal(t, [][]string{{"off"}}, queryFallbackLink(t, writeCheckout.Link, "SHOW in_hot_standby"))
	require.NoError(t, writeCheckout.Link.Release())

	acquired, err := runtime.Checkout(ctx, readRequest)
	require.NoError(t, err)
	require.True(t, acquired.Meta.Rerouted, "reads use the standby while the primary is healthy")
	require.Equal(t, [][]string{{"on"}}, queryFallbackLink(t, acquired.Link, "SHOW in_hot_standby"))
	queryFallbackLink(t, acquired.Link, "BEGIN READ ONLY")
	require.Equal(t, [][]string{{"1"}, {"2"}}, queryFallbackLink(t, acquired.Link, "SELECT id FROM fallback_records ORDER BY id"))
	mu.Lock()
	snapshot.Health[leader.IP] = pool.InstanceHealth{}
	mu.Unlock()
	require.Equal(t, [][]string{{"1"}, {"2"}}, queryFallbackLink(t, acquired.Link, "SELECT id FROM fallback_records ORDER BY id"), "primary unavailability keeps the active transaction alive")
	mu.Lock()
	snapshot.Health[leader.IP] = pool.InstanceHealth{Healthy: true, SQLResult: leader}
	mu.Unlock()
	_ = pgk.Setup()
	require.True(t, runtime.ReadFallbackRequired())
	require.Equal(t, [][]string{{"1"}, {"2"}}, queryFallbackLink(t, acquired.Link, "SELECT id FROM fallback_records ORDER BY id"), "recovery keeps the active transaction alive")
	queryFallbackLink(t, acquired.Link, "COMMIT")
	require.NoError(t, acquired.Link.Release())
	retained, err := physicalStandby.Acquire(ctx)
	require.NoError(t, err, "leader recovery keeps the standby pool open")
	retained.Release()
	recovered, err := runtime.Checkout(ctx, readRequest)
	require.NoError(t, err)
	require.True(t, recovered.Meta.Rerouted, "primary recovery keeps reads on the standby")
	require.Equal(t, [][]string{{"on"}}, queryFallbackLink(t, recovered.Link, "SHOW in_hot_standby"))
	require.NoError(t, recovered.Link.Release())

	mu.Lock()
	snapshot.Health[leader.IP] = pool.InstanceHealth{}
	mu.Unlock()
	recoverDuringAcquire.Store(true)
	racing, err := runtime.Checkout(ctx, readRequest)
	require.NoError(t, err)
	require.True(t, racing.Meta.Rerouted, "primary recovery during acquisition keeps an eligible standby")
	require.Equal(t, [][]string{{"on"}}, queryFallbackLink(t, racing.Link, "SHOW in_hot_standby"))
	require.NoError(t, racing.Link.Release())
	retained, err = physicalStandby.Acquire(ctx)
	require.NoError(t, err, "recovery during acquisition keeps the standby pool open")
	retained.Release()

	for _, test := range []struct {
		name, statement string
		autoCached      bool
	}{
		{name: "named", statement: "client_stmt"},
		{name: "unnamed"},
		{name: "auto cached unnamed", autoCached: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, server := net.Pipe()
			frontend := pgproto3.NewFrontend(client, client)
			s := session.New(session.Config{
				Context: ctx, User: "postgres", Database: "postgres", Client: pgproto3.NewBackend(server, server),
				ClientConn: server, Backend: runtime, AutoPreparedStmtsEnabled: test.autoCached, PostgresMsgBufferSize: 8192,
			})
			done := make(chan error, 1)
			go func() { done <- s.Run() }()
			t.Cleanup(func() {
				_ = client.Close()
				_ = server.Close()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("session did not stop")
				}
			})
			cycle := func(messages ...pgproto3.FrontendMessage) []string {
				t.Helper()
				require.NoError(t, client.SetDeadline(time.Now().Add(10*time.Second)))
				for _, message := range messages {
					frontend.Send(message)
				}
				require.NoError(t, frontend.Flush())
				var values []string
				for {
					message, err := frontend.Receive()
					require.NoError(t, err)
					switch m := message.(type) {
					case *pgproto3.ErrorResponse:
						t.Fatalf("prepared statement failed: %s", m.Message)
					case *pgproto3.DataRow:
						for _, value := range m.Values {
							values = append(values, string(value))
						}
					case *pgproto3.ReadyForQuery:
						require.Equal(t, byte('I'), m.TxStatus)
						return values
					}
				}
			}
			mu.Lock()
			snapshot.Health[standby.IP] = pool.InstanceHealth{}
			mu.Unlock()
			cycle(&pgproto3.Parse{Name: test.statement, Query: "SELECT id FROM fallback_records WHERE id = $1", ParameterOIDs: []uint32{23}}, &pgproto3.Sync{})
			mu.Lock()
			snapshot.Health[standby.IP] = pool.InstanceHealth{SQLResult: standby}
			mu.Unlock()
			read := func() {
				t.Helper()
				standbyAcquires, primaryAcquires := physicalStandby.Stat().AcquireCount(), physicalPrimary.Stat().AcquireCount()
				require.Equal(t, []string{"2"}, cycle(&pgproto3.Bind{PreparedStatement: test.statement, Parameters: [][]byte{[]byte("2")}}, &pgproto3.Execute{}, &pgproto3.Sync{}))
				require.Greater(t, physicalStandby.Stat().AcquireCount(), standbyAcquires, "prepared reads acquire from standby")
				require.Equal(t, primaryAcquires, physicalPrimary.Stat().AcquireCount(), "prepared reads do not acquire from primary")
			}
			read()
			mu.Lock()
			snapshot.Health[leader.IP] = pool.InstanceHealth{}
			mu.Unlock()
			read()
			mu.Lock()
			snapshot.Health[leader.IP] = pool.InstanceHealth{Healthy: true, SQLResult: leader}
			mu.Unlock()
			_ = pgk.Setup()
			read()
		})
	}
	retained, err = physicalStandby.Acquire(ctx)
	require.NoError(t, err)
	pid := retained.Conn().PgConn().PID()
	_, err = standbyAdmin.Exec(ctx, "SELECT pg_promote()")
	require.NoError(t, err)
	promoted := probe(standby.IP, standbyURL.String())
	require.False(t, promoted.InRecovery)
	mu.Lock()
	snapshot.Health[leader.IP] = pool.InstanceHealth{}
	snapshot.Health[standby.IP] = pool.InstanceHealth{Healthy: true, SQLResult: promoted}
	mu.Unlock()
	_ = pgk.Setup()
	require.True(t, runtime.ReadFallbackRequired())
	selected, _ = runtime.selector.selectSyncStandby()
	require.Nil(t, selected, "the promoted primary is no longer selected as a standby")
	var inRecovery bool
	require.NoError(t, retained.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery))
	require.False(t, inRecovery)
	retained.Release()
	retained, err = physicalStandby.Acquire(ctx)
	require.NoError(t, err, "promotion keeps the standby pool open")
	require.Equal(t, pid, retained.Conn().PgConn().PID(), "promotion retains the physical connection")
	retained.Release()
	pgk.ClosePools()
	require.Eventually(t, func() bool { return physicalStandby.Stat().TotalConns() == 0 }, 5*time.Second, 10*time.Millisecond)
}

type standbyAcquireHookPool struct {
	pool.Pool
	afterAcquire func()
}

func (p *standbyAcquireHookPool) Acquire(ctx context.Context) (*pgxpool.Conn, error) {
	conn, err := p.Pool.Acquire(ctx)
	if err == nil {
		p.afterAcquire()
	}
	return conn, err
}

func queryFallbackLink(t *testing.T, l link.Link, sql string) [][]string {
	t.Helper()
	l.Send(&pgproto3.Query{String: sql}, query.QueryReply)
	require.NoError(t, l.Flush())
	var rows [][]string
	for {
		msg, err := l.Receive()
		require.NoError(t, err)
		switch m := msg.(type) {
		case *pgproto3.ErrorResponse:
			t.Fatalf("query %q failed: %s", sql, m.Message)
		case *pgproto3.DataRow:
			row := make([]string, len(m.Values))
			for i, v := range m.Values {
				row[i] = string(v)
			}
			rows = append(rows, row)
		case *pgproto3.ReadyForQuery:
			l.HandleReadyForQuery(query.TxStatus(m.TxStatus))
			l.ResolveNextExpectation()
			return rows
		}
	}
}
