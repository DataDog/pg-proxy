// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

//go:build integration

package pool

import (
	"context"
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/puddle/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/DataDog/pg-proxy/internal/itest"
)

type integrationHealthProber struct {
	mu  sync.Mutex
	ips []string
}

func (p *integrationHealthProber) Lookup(string, []string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.ips...)
}

func (*integrationHealthProber) Probe(string, string, string, bool, []string) (bool, string, error) {
	return true, "", nil
}

func (p *integrationHealthProber) setIPs(ips ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ips = append([]string(nil), ips...)
}

type delayedIntegrationSQLHealthProber struct {
	inner SQLHealthProber

	mu           sync.Mutex
	blockNextIP  string
	standbyIP    string
	blockStarted chan struct{}
	releaseBlock chan struct{}
}

func (p *delayedIntegrationSQLHealthProber) Probe(
	ctx context.Context,
	ip string,
	connString string,
	tags []string,
) (bool, error) {
	inRecovery, err := p.inner.Probe(ctx, ip, connString, tags)

	p.mu.Lock()
	shouldBlock := p.blockNextIP == ip
	if err == nil && p.standbyIP == ip {
		inRecovery = true
	}
	if shouldBlock {
		p.blockNextIP = ""
	}
	p.mu.Unlock()
	if shouldBlock {
		close(p.blockStarted)
		<-p.releaseBlock
	}
	return inRecovery, err
}

func (p *delayedIntegrationSQLHealthProber) blockNext(ip string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.blockNextIP = ip
}

func (p *delayedIntegrationSQLHealthProber) demote(ip string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.standbyIP = ip
}

func startSQLHealthCheckIntegrationPostgres(t *testing.T) (context.Context, string, *pgx.ConnConfig) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)

	postgresContainer, err := postgres.Run(ctx, itest.PostgresImage(),
		postgres.WithDatabase("sql_health_check_integration"),
		postgres.WithUsername("postgres"),
		postgres.WithPassword("postgres"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(time.Minute),
		),
	)
	require.NoError(t, err, "start Postgres container")
	t.Cleanup(func() { require.NoError(t, postgresContainer.Terminate(context.Background())) })

	connString, err := postgresContainer.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	connConfig, err := pgx.ParseConfig(connString)
	require.NoError(t, err)
	return ctx, connString, connConfig
}

func TestSQLHealthCheckPoolAgainstPostgres(t *testing.T) {
	ctx, connString, connConfig := startSQLHealthCheckIntegrationPostgres(t)

	healthCheckPools := NewSQLHealthCheckPools(context.Background(), SQLHealthCheckPoolsConfig{})
	t.Cleanup(healthCheckPools.Close)

	pool, err := healthCheckPools.GetOrAdd(connConfig.Host, connString)
	require.NoError(t, err)
	samePool, err := healthCheckPools.GetOrAdd(connConfig.Host, connString)
	require.NoError(t, err)
	assert.Same(t, pool, samePool)
	assert.Equal(t, 1, healthCheckPools.Len())

	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)

	var inRecovery bool
	require.NoError(t, conn.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery))
	assert.False(t, inRecovery)
	conn.Release()

	prober := registrySQLHealthProber{pools: healthCheckPools}
	for attempt := 1; attempt <= 2; attempt++ {
		result := prober.ProbeResult(ctx, connConfig.Host, connString, nil)
		require.NoError(t, result.Err, "SQL health probe attempt %d", attempt)
		assert.False(t, result.InRecovery, "Postgres should report itself as primary")
		require.True(t, result.Metadata.Valid)
		assert.Empty(t, result.Metadata.SynchronousStandbyNames)
		assert.Empty(t, result.Metadata.PrimarySlotName)
		assert.Equal(t, "on", result.Metadata.SynchronousCommit)
		assert.NotEmpty(t, result.Metadata.ServerAddr)
		require.True(t, result.Metadata.WALPositionValid)
		assert.Positive(t, result.Metadata.WALPosition)
		conn, err := pool.Acquire(ctx)
		require.NoError(t, err)
		assert.Equal(t, byte('I'), conn.Conn().PgConn().TxStatus(), "probe must finish its transaction")
		var serverAddr string
		require.NoError(t, conn.QueryRow(ctx, "SELECT inet_server_addr()::text").Scan(&serverAddr))
		assert.Equal(t, serverAddr, result.Metadata.ServerAddr)
		var flushPosition uint64
		require.NoError(t, conn.QueryRow(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_flush_lsn(), '0/0')").Scan(&flushPosition))
		assert.GreaterOrEqual(t, flushPosition, result.Metadata.WALPosition)
		conn.Release()
		assert.EqualValues(t, 0, pool.Stat().AcquiredConns(), "probe attempt %d should release its connection", attempt)
	}
	assert.EqualValues(t, 1, pool.Stat().TotalConns(), "both probes should reuse the single health-check connection")

	admin, err := pgx.Connect(ctx, connString)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close(context.Background())) })

	var healthCheckConnections int
	err = admin.QueryRow(ctx, `
		SELECT count(*)
		FROM pg_stat_activity
		WHERE datname = current_database()
		  AND application_name = $1
	`, DefaultSQLHealthCheckApplicationName).Scan(&healthCheckConnections)
	require.NoError(t, err)
	assert.Equal(t, 1, healthCheckConnections)

	_, err = admin.Exec(ctx, "CREATE ROLE health_reader LOGIN PASSWORD 'health-reader-password'")
	require.NoError(t, err)
	_, err = admin.Exec(ctx, "ALTER ROLE health_reader SET synchronous_commit = 'remote_apply'")
	require.NoError(t, err)
	readerURL, err := url.Parse(connString)
	require.NoError(t, err)
	readerURL.User = url.UserPassword("health_reader", "health-reader-password")
	checker := NewSQLHealthChecker(ctx, SQLHealthCheckPoolsConfig{}, SQLHealthCheckerConfig{})
	t.Cleanup(checker.Close)
	outcome := checker.Check(ctx, []string{connConfig.Host}, func(string) string { return readerURL.String() }, nil, nil, nil)
	require.Len(t, outcome.Results, 1)
	require.NoError(t, outcome.Results[0].Err, "metadata must be readable without elevated privileges")
	require.True(t, outcome.Results[0].Metadata.Valid)
	require.True(t, outcome.Results[0].Metadata.WALPositionValid)
	assert.Positive(t, outcome.Results[0].Metadata.WALPosition)
	assert.Equal(t, "remote_apply", outcome.Results[0].Metadata.SynchronousCommit, "settings reflect the probing credential")
}

func TestSQLHealthWorkerIndependentCredentialsHandleDNSReplacement(t *testing.T) {
	ctx, connString, connConfig := startSQLHealthCheckIntegrationPostgres(t)
	oldIP := connConfig.Host
	replacementIP := "127.0.0.1"
	if oldIP == replacementIP {
		replacementIP = "localhost"
	}
	if oldIP != "localhost" && oldIP != "127.0.0.1" {
		t.Skipf("integration test requires a local Docker endpoint, got %q", oldIP)
	}

	// Prove both independently tracked address strings reach the real PostgreSQL server before
	// relying on them for the simulated DNS replacement.
	replacementConfig := connConfig.Copy()
	replacementConfig.Host = replacementIP
	replacementConn, err := pgx.ConnectConfig(ctx, replacementConfig)
	require.NoError(t, err, "connect to replacement address")
	require.NoError(t, replacementConn.Close(ctx))

	patroniProber := &integrationHealthProber{ips: []string{oldIP}}
	slowPools := NewSQLHealthCheckPools(context.Background(), SQLHealthCheckPoolsConfig{})
	fastPools := NewSQLHealthCheckPools(context.Background(), SQLHealthCheckPoolsConfig{})
	t.Cleanup(slowPools.Close)
	t.Cleanup(fastPools.Close)
	slowProber := &delayedIntegrationSQLHealthProber{
		inner:        registrySQLHealthProber{pools: slowPools},
		blockStarted: make(chan struct{}),
		releaseBlock: make(chan struct{}),
	}
	fastProber := &delayedIntegrationSQLHealthProber{
		inner: registrySQLHealthProber{pools: fastPools},
	}
	checkers := []*SQLHealthChecker{
		NewSQLHealthChecker(context.Background(), SQLHealthCheckPoolsConfig{}, SQLHealthCheckerConfig{
			Pools: slowPools, Prober: slowProber,
		}),
		NewSQLHealthChecker(context.Background(), SQLHealthCheckPoolsConfig{}, SQLHealthCheckerConfig{
			Pools: fastPools, Prober: fastProber,
		}),
	}
	nextChecker := 0
	w := NewHealthWorker(HealthWorkerConfig{
		Interval:         time.Second,
		AbsenceThreshold: 1,
		Prober:           patroniProber,
		NewSQLChecker: func(context.Context) *SQLHealthChecker {
			checker := checkers[nextChecker]
			nextChecker++
			return checker
		},
	})

	// Different application_name values make these separate credential targets while preserving
	// the same real PostgreSQL credentials and database.
	slowConnString := connString + "&application_name=slow-credential"
	fastConnString := connString + "&application_name=fast-credential"
	slowUpdates := w.Subscribe("primary.local", false, "slow", nil, &SQLHealthConfig{
		ConnStringForIP: func(string) string { return slowConnString },
	})
	health := <-slowUpdates
	fastUpdates := w.Subscribe("primary.local", false, "fast", nil, &SQLHealthConfig{
		ConnStringForIP: func(string) string { return fastConnString },
	})
	<-fastUpdates
	t.Cleanup(func() {
		w.Unsubscribe(slowUpdates)
		w.Unsubscribe(fastUpdates)
	})

	// Establish the old address with real pg_is_in_recovery() queries and capture both warm pools.
	w.RefreshSQL()
	require.Equal(t, 1, slowPools.Len())
	require.Equal(t, 1, fastPools.Len())
	slowPools.mu.Lock()
	slowOldPool := slowPools.pools[oldIP].pool
	slowPools.mu.Unlock()
	fastPools.mu.Lock()
	fastOldPool := fastPools.pools[oldIP].pool
	fastPools.mu.Unlock()
	require.EqualValues(t, 1, slowOldPool.Stat().TotalConns())
	require.EqualValues(t, 1, fastOldPool.Stat().TotalConns())

	// The slow credential completes a real writable query against the old address, then delays
	// returning that result to the worker.
	slowProber.blockNext(oldIP)
	oldRoundDone := make(chan struct{})
	go func() {
		w.RefreshSQL()
		close(oldRoundDone)
	}()
	var releaseOnce sync.Once
	releaseSlow := func() { releaseOnce.Do(func() { close(slowProber.releaseBlock) }) }
	t.Cleanup(releaseSlow)
	select {
	case <-slowProber.blockStarted:
	case <-time.After(time.Second):
		t.Fatal("slow credential did not finish and block its old-address query")
	}
	health.sqlMu.RLock()
	fastTarget := health.subscriptionTargets[fastUpdates]
	health.sqlMu.RUnlock()
	require.Eventually(t, func() bool {
		return !fastTarget.sqlRoundRunning()
	}, time.Second, time.Millisecond, "fast credential did not finish the old round")

	// DNS changes while the slow credential is still finishing its older round. The next refresh
	// independently restarts the fast credential and records the replacement in the new snapshot.
	patroniProber.setIPs(replacementIP)
	w.RefreshSQL()
	fastPools.mu.Lock()
	_, fastReplacementCreated := fastPools.pools[replacementIP]
	fastPools.mu.Unlock()
	assert.True(t, fastReplacementCreated,
		"an idle credential should probe the replacement without waiting for another credential")

	releaseSlow()
	select {
	case <-oldRoundDone:
	case <-time.After(time.Second):
		t.Fatal("old SQL round did not finish after releasing the slow credential")
	}
	for _, target := range health.sqlTargetValues() {
		assert.False(t, target.sqlRoundRunning())
	}

	// Both aliases still reach the writable server, so DNS absence alone must not
	// evict the old address, even after both credentials confirm the replacement.
	w.RefreshSQL()
	w.RefreshSQL()
	assert.ElementsMatch(t, []string{oldIP, replacementIP}, health.sqlHealthState.Snapshot().Resolved)
	assert.Equal(t, 2, slowPools.Len())
	assert.Equal(t, 2, fastPools.Len())

	// Simulate demotion only for the old alias after each real database query.
	// One round records standby results from both credentials; the next applies
	// DNS absence cleanup and closes both old probe pools.
	slowProber.demote(oldIP)
	fastProber.demote(oldIP)
	w.RefreshSQL()
	w.RefreshSQL()
	assert.Equal(t, []string{replacementIP}, health.sqlHealthState.Snapshot().Resolved)
	assert.Equal(t, 1, slowPools.Len())
	assert.Equal(t, 1, fastPools.Len())
	for _, oldPool := range []*pgxpool.Pool{slowOldPool, fastOldPool} {
		conn, acquireErr := oldPool.Acquire(context.Background())
		if acquireErr == nil {
			conn.Release()
		}
		assert.ErrorIs(t, acquireErr, puddle.ErrClosedPool)
	}

	for _, pools := range []*SQLHealthCheckPools{slowPools, fastPools} {
		pools.mu.Lock()
		replacementPool, ok := pools.pools[replacementIP]
		pools.mu.Unlock()
		require.True(t, ok, "replacement pool was not retained")
		conn, acquireErr := replacementPool.pool.Acquire(ctx)
		require.NoError(t, acquireErr)
		var inRecovery bool
		require.NoError(t, conn.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery))
		assert.False(t, inRecovery)
		conn.Release()
	}
}

// Terminate one real backend while leaving the PostgreSQL server available.
type terminatingIntegrationSQLHealthProber struct {
	admin      *pgx.Conn
	attempts   int
	firstError error
}

func (p *terminatingIntegrationSQLHealthProber) Probe(ctx context.Context, _ string, connString string, _ []string) (bool, error) {
	p.attempts++
	conn, err := pgx.Connect(ctx, connString)
	if err != nil {
		return false, err
	}
	defer conn.Close(ctx)
	if p.attempts == 1 {
		if _, err := p.admin.Exec(ctx, "SELECT pg_terminate_backend($1, 1000)", conn.PgConn().PID()); err != nil {
			return false, err
		}
	}
	var inRecovery bool
	err = conn.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery)
	if p.attempts == 1 {
		p.firstError = err
	}
	return inRecovery, err
}

func TestSQLHealthCheckDoesNotRetryTerminatedSessionAgainstPostgres(t *testing.T) {
	ctx, connString, config := startSQLHealthCheckIntegrationPostgres(t)
	admin, err := pgx.Connect(ctx, connString)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close(context.Background())) })
	prober := &terminatingIntegrationSQLHealthProber{admin: admin}
	checker := newTestSQLHealthChecker(t, prober, 2, SQLHealthCheckHooks{})
	outcome := checker.Check(ctx, []string{config.Host}, func(string) string { return connString }, nil, nil, nil)
	var postgresErr *pgconn.PgError
	require.ErrorAs(t, prober.firstError, &postgresErr)
	assert.Equal(t, "57P01", postgresErr.Code)
	assert.Equal(t, 1, prober.attempts)
	require.Len(t, outcome.Results, 1)
	assert.ErrorIs(t, outcome.Results[0].Err, prober.firstError)
	assert.False(t, outcome.Results[0].HealthyPrimary())
	var inRecovery bool
	require.NoError(t, admin.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery))
	assert.False(t, inRecovery, "the server remains primary; banning session termination is intentional")
	bans := make(sqlRoutingBanlist)
	bans.update([]string{config.Host}, SQLHealthResultsSnapshot{ScheduledAt: outcome.StartedAt, ObservedAt: time.Now(), Results: outcome.Results})
	assert.Contains(t, bans, config.Host)
}

func TestSQLHealthCheckWALPositionUsesStandbyReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	primary, err := itest.StartPostgres(ctx, itest.WithContainerOptions(
		testcontainers.WithExposedPorts("5432/tcp", "5433/tcp"),
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, primary.Terminate(context.Background())) })
	run := func(args ...string) {
		t.Helper()
		code, output, err := primary.Container().Exec(ctx, args, tcexec.WithUser("postgres"))
		require.NoError(t, err)
		message, err := io.ReadAll(output)
		require.NoError(t, err)
		require.Zerof(t, code, "standby setup: %s", message)
	}
	run("env", "PGPASSWORD=postgres", "pg_basebackup", "-h", "127.0.0.1", "-U", "postgres",
		"-D", "/tmp/probe-standby", "-R", "-X", "stream", "--checkpoint=fast")
	run("pg_ctl", "-D", "/tmp/probe-standby", "-l", "/tmp/probe-standby.log",
		"-o", "-p 5433 -c unix_socket_directories=/tmp -c listen_addresses=*", "-w", "start")
	port, err := primary.Container().MappedPort(ctx, "5433/tcp")
	require.NoError(t, err)
	standbyURL, err := url.Parse(primary.URL("postgres"))
	require.NoError(t, err)
	standbyURL.Host = net.JoinHostPort(primary.Host, port.Port())
	standby, err := pgx.Connect(ctx, standbyURL.String())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, standby.Close(context.Background())) })
	_, err = standby.Exec(ctx, "SELECT pg_wal_replay_pause()")
	require.NoError(t, err)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var state string
		if assert.NoError(c, standby.QueryRow(ctx, "SELECT pg_get_wal_replay_pause_state()").Scan(&state)) {
			assert.Equal(c, "paused", state)
		}
	}, 10*time.Second, 50*time.Millisecond)

	require.NoError(t, primary.Exec(ctx, "CREATE TABLE wal_probe (id integer)", "INSERT INTO wal_probe VALUES (1)"))
	pools := NewSQLHealthCheckPools(ctx, SQLHealthCheckPoolsConfig{})
	t.Cleanup(pools.Close)
	prober := registrySQLHealthProber{pools: pools}
	leaderResult := prober.ProbeResult(ctx, primary.Host, primary.URL("postgres"), nil)
	require.NoError(t, leaderResult.Err)
	require.False(t, leaderResult.InRecovery)
	require.True(t, leaderResult.Metadata.WALPositionValid)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var received uint64
		if assert.NoError(c, standby.QueryRow(ctx, "SELECT pg_wal_lsn_diff(pg_last_wal_receive_lsn(), '0/0')").Scan(&received)) {
			assert.GreaterOrEqual(c, received, leaderResult.Metadata.WALPosition)
		}
	}, 10*time.Second, 50*time.Millisecond)
	standbyResult := prober.ProbeResult(ctx, primary.Host, standbyURL.String(), nil)
	require.NoError(t, standbyResult.Err)
	require.True(t, standbyResult.InRecovery)
	require.True(t, standbyResult.Metadata.WALPositionValid)
	require.Less(t, standbyResult.Metadata.WALPosition, leaderResult.Metadata.WALPosition,
		"a queryable standby can receive the leader's WAL without having replayed it")
	assert.False(t, standbyResult.HasReplayedPrimaryWAL(leaderResult))

	_, err = standby.Exec(ctx, "SELECT pg_wal_replay_resume()")
	require.NoError(t, err)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		result := prober.ProbeResult(ctx, primary.Host, standbyURL.String(), nil)
		if assert.NoError(c, result.Err) && assert.True(c, result.Metadata.WALPositionValid) {
			assert.True(c, result.HasReplayedPrimaryWAL(leaderResult))
		}
	}, 10*time.Second, 50*time.Millisecond)
}
