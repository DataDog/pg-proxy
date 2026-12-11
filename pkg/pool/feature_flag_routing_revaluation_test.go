// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newDynamicRoutingHealth(t *testing.T) (*HealthWorker, *PoolHealth, *atomic.Bool) {
	t.Helper()
	s := newTestPoolHealth("A", "B")
	s.sqlHealthState = NewHealthState()
	s.sqlHealthState.Track([]string{"A", "B"})
	s.hybridPolicy = newHybridHealthPolicy(true)
	s.routingRequested = true
	flag := &atomic.Bool{}
	flag.Store(true)
	s.routingFlag = newSQLFlagReader(func(context.Context) SQLHealthFeatureFlagEvaluation { return validSQLHealthFeatureFlag(flag.Load()) })
	w := newTestWorker(nil)
	w.applyPatroniHealth(s, map[string]bool{"A": true, "B": false}, nil, []string{"A", "B"}, time.Now())
	return w, s, flag
}

func TestBackgroundFlagReadsDoNotBlockHealthChecks(t *testing.T) {
	const host, a, b = "db.example.com", "192.0.2.1", "192.0.2.2"
	patroni := newMockProber(map[string][]string{host: {a, b}}, a)
	w := newTestWorker(patroni)
	probe := &credentialSQLHealthProber{responses: map[string]fakeSQLHealthProbeResponse{
		a: {inRecovery: true},
		b: {},
	}}
	w.newSQLChecker = func(context.Context) *SQLHealthChecker {
		return newTestSQLHealthChecker(t, probe, 1, SQLHealthCheckHooks{})
	}

	var routingReads atomic.Int32
	var checksEnabled atomic.Bool
	checksEnabled.Store(true)
	started, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(release) }) }
	defer unblock()
	updates := w.Subscribe(host, false, "app_db", nil, &SQLHealthConfig{
		ConnStringForIP: func(ip string) string { return ip },
		RoutingEnabled: func(context.Context) SQLHealthFeatureFlagEvaluation {
			if routingReads.Add(1) == 2 {
				close(started)
				<-release
				close(returned)
			}
			return validSQLHealthFeatureFlag(false)
		},
		ChecksEnabled: func(context.Context) SQLHealthFeatureFlagEvaluation {
			return validSQLHealthFeatureFlag(checksEnabled.Load())
		},
	})
	defer w.Unsubscribe(updates)
	health := receivePoolHealth(t, updates)
	sqlUpdates, err := health.SubscribeSQLHealth(updates)
	require.NoError(t, err)
	defer sqlUpdates.Close()

	group := w.sqlHealthGroups()[0]
	w.running.Store(true)
	w.refreshSQLFlags(group, true)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("background routing flag read did not start")
	}
	target := group.targets[0]
	require.Eventually(t, func() bool {
		health.sqlComparisonMu.Lock()
		defer health.sqlComparisonMu.Unlock()
		return target.sqlProbeEnabled
	}, time.Second, time.Millisecond, "checks flag must apply independently")

	w.scheduleSQLRefresh(time.Now())
	require.True(t, receiveSQLHealthObservation(t, sqlUpdates).Writable)
	patroni.mu.Lock()
	patroni.healthyIPs[a], patroni.healthyIPs[b] = false, true
	patroni.mu.Unlock()
	w.Refresh()
	require.True(t, health.IsHealthy(b))

	checksEnabled.Store(false)
	require.Eventually(t, func() bool {
		w.refreshSQLFlags(group, true)
		health.sqlComparisonMu.Lock()
		defer health.sqlComparisonMu.Unlock()
		return !target.sqlProbeEnabled
	}, time.Second, time.Millisecond)
	w.scheduleSQLRefresh(time.Now())
	require.True(t, receiveSQLHealthObservation(t, sqlUpdates).Disabled)
	require.EqualValues(t, 2, routingReads.Load(), "later ticks must not start a second in-flight read")
	unblock()
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("background routing flag read did not return")
	}
}

func TestStartupRoutingFlagReadLeavesPatroniReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const host, ip = "db.example.com", "192.0.2.1"
		w := newTestWorker(newMockProber(map[string][]string{host: {ip}}, ip))
		w.newSQLChecker = func(context.Context) *SQLHealthChecker {
			return newTestSQLHealthChecker(t, &credentialSQLHealthProber{}, 1, SQLHealthCheckHooks{})
		}

		started, release := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		var reads atomic.Int32
		sql := &SQLHealthConfig{
			ConnStringForIP: func(ip string) string { return ip },
			RoutingEnabled: func(context.Context) SQLHealthFeatureFlagEvaluation {
				if reads.Add(1) == 1 {
					close(started)
				}
				<-release
				return validSQLHealthFeatureFlag(true)
			},
		}
		firstSQL := make(chan HealthUpdates, 1)
		go func() { firstSQL <- w.Subscribe(host, false, "app_db", nil, sql) }()
		<-started

		patroni := make(chan HealthUpdates, 1)
		go func() { patroni <- w.Subscribe(host, false, "app_db", nil, nil) }()
		synctest.Wait()
		require.Len(t, patroni, 1, "the startup routing read must not hold up the Patroni subscription")
		patroniUpdates := <-patroni
		defer w.Unsubscribe(patroniUpdates)
		health := receivePoolHealth(t, patroniUpdates)
		require.True(t, health.IsHealthy(ip))
		require.Empty(t, firstSQL)

		unblock()
		firstUpdates := <-firstSQL
		defer w.Unsubscribe(firstUpdates)
		require.Same(t, health, receivePoolHealth(t, firstUpdates))
		require.True(t, health.routingRequested)

		added := w.Subscribe(host, false, "app_db", nil, sql)
		defer w.Unsubscribe(added)
		require.Same(t, health, receivePoolHealth(t, added))
		require.EqualValues(t, 1, reads.Load())
	})
}

func TestRoutingFlagReadWaitsForReplacedReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const host, ip = "db.example.com", "192.0.2.1"
		w := newTestWorker(newMockProber(map[string][]string{host: {ip}}, ip))
		w.newSQLChecker = func(context.Context) *SQLHealthChecker {
			return newTestSQLHealthChecker(t, &credentialSQLHealthProber{}, 1, SQLHealthCheckHooks{})
		}
		w.running.Store(true)
		patroni := w.Subscribe(host, false, "app_db", nil, nil)
		defer w.Unsubscribe(patroni)
		health := receivePoolHealth(t, patroni)

		firstStarted, firstRelease := make(chan struct{}), make(chan struct{})
		releaseFirst := sync.OnceFunc(func() { close(firstRelease) })
		first := w.Subscribe(host, false, "app_db", nil, &SQLHealthConfig{
			ConnStringForIP: func(string) string { return "first" },
			RoutingEnabled: func(context.Context) SQLHealthFeatureFlagEvaluation {
				close(firstStarted)
				<-firstRelease
				return validSQLHealthFeatureFlag(true)
			},
		})
		defer w.Unsubscribe(first)
		defer releaseFirst()
		require.Same(t, health, receivePoolHealth(t, first))
		w.refreshRoutingFlag(health, true)
		<-firstStarted

		w.Unsubscribe(first)
		var replacementReads int
		replacement := w.Subscribe(host, false, "app_db", nil, &SQLHealthConfig{
			ConnStringForIP: func(string) string { return "replacement" },
			RoutingEnabled: func(context.Context) SQLHealthFeatureFlagEvaluation {
				replacementReads++
				return validSQLHealthFeatureFlag(true)
			},
		})
		defer w.Unsubscribe(replacement)
		require.Same(t, health, receivePoolHealth(t, replacement))
		w.refreshRoutingFlag(health, true)
		synctest.Wait()
		require.Zero(t, replacementReads, "the replaced reader still owns the host's read slot")

		releaseFirst()
		synctest.Wait()
		require.False(t, health.routingRequested, "a replaced reader must not apply its result")
		w.refreshRoutingFlag(health, true)
		synctest.Wait()
		require.Equal(t, 1, replacementReads)
		require.True(t, health.routingRequested)
	})
}

func TestDynamicRoutingRequiresEnabledChecks(t *testing.T) {
	w := newTestWorker(newMockProber(map[string][]string{"db.example.com": {"A", "B"}}, "A"))
	w.newSQLChecker = func(context.Context) *SQLHealthChecker {
		return newTestSQLHealthChecker(t, &fakeSQLHealthProber{
			responses: map[string][]fakeSQLHealthProbeResponse{
				"firstA": {{inRecovery: true}}, "firstB": {{}},
				"secondA": {{inRecovery: true}}, "secondB": {{}},
			},
			calls: make(map[string]int),
		}, 1, SQLHealthCheckHooks{})
	}
	var checks [2]atomic.Bool
	var health *PoolHealth
	var first HealthUpdates
	var earlyGroup sqlHealthGroup
	for i, credential := range []string{"first", "second"} {
		checks[i].Store(true)
		sub := w.Subscribe("db.example.com", false, "db", nil, &SQLHealthConfig{
			ConnStringForIP: func(ip string) string { return credential + ip },
			ChecksEnabled: func(context.Context) SQLHealthFeatureFlagEvaluation {
				return validSQLHealthFeatureFlag(checks[i].Load())
			},
			RoutingEnabled: func(context.Context) SQLHealthFeatureFlagEvaluation { return validSQLHealthFeatureFlag(true) },
		})
		health = receivePoolHealth(t, sub)
		if i == 0 {
			first = sub
			earlyGroup = w.sqlHealthGroups()[0]
		}
		t.Cleanup(func() { w.Unsubscribe(sub) })
	}
	w.RefreshSQL()
	require.True(t, health.IsHealthy("B"))
	checks[0].Store(false)
	w.RefreshSQL()
	assert.True(t, health.sqlRoutingActive, "another enabled credential can continue routing")
	modeChangedAt := health.routingModeChangedAt
	w.checkSQLHealthGroup(earlyGroup, time.Now())
	assert.True(t, health.IsHealthy("B"), "an older group cannot disable its enabled sibling")
	assert.Equal(t, modeChangedAt, health.routingModeChangedAt)
	checks[1].Store(false)
	w.RefreshSQL()
	assert.True(t, health.IsHealthy("A"), "no enabled checks restores Patroni")
	assert.False(t, health.hybridPolicy.isRoutingEnabled())
	checks[0].Store(true)
	w.RefreshSQL()
	assert.True(t, health.IsHealthy("B"), "fresh enabled checks can restore SQL ownership")
	w.Unsubscribe(first)
	assert.True(t, health.IsHealthy("A"), "retiring the only enabled target immediately restores Patroni")
	assert.False(t, health.IsHealthy("B"))
}

func TestDynamicRoutingKeepsRouteAcrossAlwaysEnabledCredentialRotation(t *testing.T) {
	w := newTestWorker(newMockProber(map[string][]string{"db.example.com": {"A", "B"}}, "A"))
	probe := &fakeSQLHealthProber{
		responses: map[string][]fakeSQLHealthProbeResponse{
			"oldA": {{inRecovery: true}}, "oldB": {{}},
			"newA": {{inRecovery: true}}, "newB": {{}},
		},
		calls: make(map[string]int),
	}
	w.newSQLChecker = func(context.Context) *SQLHealthChecker {
		return newTestSQLHealthChecker(t, probe, 1, SQLHealthCheckHooks{})
	}
	routingEnabled := func(context.Context) SQLHealthFeatureFlagEvaluation { return validSQLHealthFeatureFlag(true) }
	old := w.Subscribe("db.example.com", false, "db", nil, &SQLHealthConfig{
		ConnStringForIP: func(ip string) string { return "old" + ip },
		RoutingEnabled:  routingEnabled,
	})
	t.Cleanup(func() { w.Unsubscribe(old) })
	health := receivePoolHealth(t, old)
	w.RefreshSQL()
	require.True(t, health.IsHealthy("B"))
	modeChangedAt := health.routingModeChangedAt

	replacement := w.Subscribe("db.example.com", false, "db", nil, &SQLHealthConfig{
		ConnStringForIP: func(ip string) string { return "new" + ip },
		RoutingEnabled:  routingEnabled,
	})
	t.Cleanup(func() { w.Unsubscribe(replacement) })
	require.Same(t, health, receivePoolHealth(t, replacement))
	w.Unsubscribe(old)

	require.Zero(t, probe.callCount("newB"), "the replacement has not had its first tick")
	assert.True(t, health.IsHealthy("B"), "the replacement keeps the current SQL route")
	assert.False(t, health.IsHealthy("A"), "credential rotation must not restore the old Patroni route")
	assert.Equal(t, modeChangedAt, health.routingModeChangedAt)

	w.RefreshSQL()
	require.Equal(t, 1, probe.callCount("newB"))
	assert.True(t, health.IsHealthy("B"))
}

func TestDynamicRoutingIgnoresCredentialWithoutChecker(t *testing.T) {
	w := newTestWorker(newMockProber(map[string][]string{"db.example.com": {"A", "B"}}, "A"))
	calls := 0
	w.newSQLChecker = func(context.Context) *SQLHealthChecker {
		calls++
		if calls == 2 {
			return nil
		}
		return newTestSQLHealthChecker(t, &fakeSQLHealthProber{
			responses: map[string][]fakeSQLHealthProbeResponse{"A": {{inRecovery: true}}, "B": {{}}},
			calls:     make(map[string]int),
		}, 1, SQLHealthCheckHooks{})
	}
	enabled := true
	routing := func(context.Context) SQLHealthFeatureFlagEvaluation { return validSQLHealthFeatureFlag(true) }
	runnable := w.Subscribe("db.example.com", false, "db", nil, &SQLHealthConfig{
		ConnStringForIP: func(ip string) string { return ip },
		ChecksEnabled:   func(context.Context) SQLHealthFeatureFlagEvaluation { return validSQLHealthFeatureFlag(enabled) },
		RoutingEnabled:  routing,
	})
	defer w.Unsubscribe(runnable)
	health := receivePoolHealth(t, runnable)
	w.RefreshSQL()
	require.True(t, health.IsHealthy("B"))
	skipped := w.Subscribe("db.example.com", false, "db", nil, &SQLHealthConfig{
		ConnStringForIP: func(ip string) string { return "skipped" + ip },
		RoutingEnabled:  routing,
	})
	defer w.Unsubscribe(skipped)
	require.Same(t, health, receivePoolHealth(t, skipped))
	require.Len(t, w.sqlHealthGroups()[0].targets, 1)
	enabled = false
	w.RefreshSQL()
	assert.True(t, health.IsHealthy("A"), "disabling the last runnable credential restores Patroni")
	assert.False(t, health.IsHealthy("B"))
}

func TestDynamicRoutingAcceptsNewerChecksEnableAfterDisable(t *testing.T) {
	w, s, _ := newDynamicRoutingHealth(t)
	target := &sqlHealthTarget{poolHealth: s}
	s.subscriptionTargets = map[HealthUpdates]*sqlHealthTarget{make(chan *PoolHealth): target}
	at := time.Now()
	ips := []string{"A", "B"}
	w.completeSQLHealthCheck(target, 0, at, ips, nil, SQLHealthCheckOutcome{
		StartedAt: at,
		Results:   []SQLHealthCheckResult{{IP: "A", Err: &pgconn.PgError{Code: "57P01"}}, {IP: "B"}},
	})
	require.True(t, s.IsHealthy("B"))
	require.Contains(t, s.hybridPolicy.routingBanSnapshot(), "A")

	s.applySQLChecksFlag(target, validSQLHealthFeatureFlag(true))
	oldPlan, started := s.reserveSQLComparisonPoll(target, at)
	require.True(t, started)
	s.applySQLChecksFlag(target, validSQLHealthFeatureFlag(false))
	disablePlan, started := s.reserveSQLComparisonPoll(target, at)
	require.Same(t, target, disablePlan.target)
	require.False(t, started)
	require.True(t, s.IsHealthy("A"), "accepting the disable must immediately restore Patroni")
	require.False(t, s.IsHealthy("B"))
	require.False(t, s.hybridPolicy.isRoutingEnabled())
	require.Empty(t, s.hybridPolicy.routingBanSnapshot())
	disabledAt := s.routingModeChangedAt
	require.False(t, disabledAt.Before(at))

	s.applySQLChecksFlag(target, validSQLHealthFeatureFlag(true))
	enablePlan, started := s.reserveSQLComparisonPoll(target, at)
	require.Same(t, target, enablePlan.target)
	assert.False(t, started, "the old probe is still running")
	assert.NotEqual(t, oldPlan.generation, enablePlan.generation)
	require.True(t, s.hybridPolicy.isRoutingEnabled())
	require.False(t, s.routingModeChangedAt.Before(disabledAt))
	require.True(t, s.IsHealthy("A"), "re-enabling must wait for a fresh SQL decision")
	assert.Nil(t, s.recordSQLComparisonPoll(false, target, oldPlan.generation, at, at, nil, SQLHealthCheckOutcome{}))
	target.finishSQLRound(at)

	freshAt := at.Add(time.Second)
	freshPlan, started := s.reserveSQLComparisonPoll(target, freshAt)
	require.True(t, started)
	w.completeSQLHealthCheck(target, freshPlan.generation, freshAt, ips, nil, SQLHealthCheckOutcome{
		StartedAt: freshAt,
		Results:   []SQLHealthCheckResult{{IP: "A", InRecovery: true}, {IP: "B"}},
	})
	target.finishSQLRound(freshAt)
	assert.True(t, s.IsHealthy("B"), "a fresh SQL decision can take over")
	assert.False(t, s.IsHealthy("A"))
}

func TestDynamicRoutingPreservesAcceptedChecksOnError(t *testing.T) {
	w := newTestWorker(newMockProber(map[string][]string{"db.example.com": {"A", "B"}}, "A"))
	probe := &fakeSQLHealthProber{
		responses: map[string][]fakeSQLHealthProbeResponse{
			"A": {{inRecovery: true}, {err: &pgconn.PgError{Code: "57P01"}}},
			"B": {{}},
		},
		calls: make(map[string]int),
	}
	w.newSQLChecker = func(context.Context) *SQLHealthChecker {
		return newTestSQLHealthChecker(t, probe, 1, SQLHealthCheckHooks{})
	}
	evaluation := validSQLHealthFeatureFlag(true)
	sub := w.Subscribe("db.example.com", false, "db", nil, &SQLHealthConfig{
		ConnStringForIP: func(ip string) string { return ip },
		ChecksEnabled:   func(context.Context) SQLHealthFeatureFlagEvaluation { return evaluation },
		RoutingEnabled:  func(context.Context) SQLHealthFeatureFlagEvaluation { return validSQLHealthFeatureFlag(true) },
	})
	t.Cleanup(func() { w.Unsubscribe(sub) })
	health := receivePoolHealth(t, sub)
	target := health.sqlTargetValues()[0]

	w.RefreshSQL()
	require.True(t, health.IsHealthy("B"))
	enabledAt := health.routingModeChangedAt
	enabledComparisonGeneration := health.currentSQLComparisonGeneration(target)
	evaluation = SQLHealthFeatureFlagEvaluation{Enabled: false}
	w.RefreshSQL()
	assert.Equal(t, 1, probe.callCount("B"), "a cached disable skips the probe")
	assert.True(t, health.IsHealthy("B"), "a cached disable leaves the accepted SQL route in place")
	assert.Equal(t, enabledAt, health.routingModeChangedAt)
	assert.Equal(t, enabledComparisonGeneration, health.currentSQLComparisonGeneration(target))

	evaluation = validSQLHealthFeatureFlag(false)
	w.RefreshSQL()
	require.True(t, health.IsHealthy("A"))
	disabledAt := health.routingModeChangedAt
	evaluation = SQLHealthFeatureFlagEvaluation{Enabled: true}
	w.RefreshSQL()
	assert.Equal(t, 2, probe.callCount("B"), "a cached enable still runs the probe")
	assert.Contains(t, health.sqlComparisonLatest, target)
	assert.True(t, health.IsHealthy("A"), "a cached enable leaves Patroni in charge")
	assert.Equal(t, disabledAt, health.routingModeChangedAt)
	assert.Empty(t, health.hybridPolicy.routingBanSnapshot())

	evaluation = validSQLHealthFeatureFlag(true)
	w.RefreshSQL()
	assert.True(t, health.IsHealthy("B"), "a valid enable lets a fresh probe take over")
}

func TestDiagnosticSQLPollProtectsPrimaryAbsentFromDNS(t *testing.T) {
	const host = "db.example.com"
	patroni := newMockProber(map[string][]string{host: {"A", "B"}}, "B")
	w := newTestWorker(patroni)
	probe := &fakeSQLHealthProber{
		responses: map[string][]fakeSQLHealthProbeResponse{
			"A": {{inRecovery: true}, {}},
			"B": {{}, {err: &pgconn.PgError{Code: "57P01"}}},
		},
		calls: make(map[string]int),
	}
	w.newSQLChecker = func(context.Context) *SQLHealthChecker {
		return newTestSQLHealthChecker(t, probe, 1, SQLHealthCheckHooks{})
	}
	evaluation := validSQLHealthFeatureFlag(true)
	sub := w.Subscribe(host, false, "db", nil, &SQLHealthConfig{
		ConnStringForIP: func(ip string) string { return ip },
		ChecksEnabled:   func(context.Context) SQLHealthFeatureFlagEvaluation { return evaluation },
		RoutingEnabled:  func(context.Context) SQLHealthFeatureFlagEvaluation { return validSQLHealthFeatureFlag(true) },
	})
	t.Cleanup(func() { w.Unsubscribe(sub) })
	health := receivePoolHealth(t, sub)
	w.RefreshSQL()
	require.Contains(t, health.sqlHealthState.lastKnownHealthy, "B")
	require.NotContains(t, health.sqlHealthState.lastKnownHealthy, "A")

	evaluation = validSQLHealthFeatureFlag(false)
	w.RefreshSQL()
	patroni.mu.Lock()
	patroni.ipsByHost[host] = []string{"B"}
	patroni.mu.Unlock()

	evaluation = SQLHealthFeatureFlagEvaluation{Enabled: true}
	for range maxFailedHostLookups {
		w.RefreshSQL()
	}
	assert.Equal(t, maxFailedHostLookups+1, probe.callCount("A"), "the diagnostic primary must survive the DNS absence threshold")
	assert.Contains(t, health.sqlHealthState.Snapshot().Resolved, "A")
	assert.True(t, health.IsHealthy("B"), "Patroni still owns the client route")
	assert.False(t, health.IsHealthy("A"))
	assert.False(t, health.hybridPolicy.routingBannedIPs.isBanned("B"), "diagnostic errors cannot create routing bans")

	evaluation = validSQLHealthFeatureFlag(true)
	w.RefreshSQL()
	assert.True(t, health.IsHealthy("A"), "a fresh routing poll can still find A")
}

func TestDelayedDiagnosticSQLPollProtectsPrimaryWithoutReplacingComparison(t *testing.T) {
	w, health, flag := newDynamicRoutingHealth(t)
	flag.Store(false)
	w.refreshRoutingFlag(health, false)
	target := &sqlHealthTarget{poolHealth: health}
	candidates := []string{"A", "B"}
	retained := map[string]struct{}{"A": {}, "B": {}}
	earlierTick := time.Now()
	laterTick := earlierTick.Add(time.Second)
	w.completeSQLHealthCheckMode(target, 0, laterTick, candidates, retained, SQLHealthCheckOutcome{
		StartedAt: laterTick,
		Results:   []SQLHealthCheckResult{{IP: "A", InRecovery: true}, {IP: "B", InRecovery: true}},
	}, sqlDiagnosticPoll, nil)
	require.Empty(t, health.sqlHealthState.lastKnownHealthy)

	// The earlier tick starts probing after the later tick has finished.
	w.completeSQLHealthCheckMode(target, 0, earlierTick, candidates, retained, SQLHealthCheckOutcome{
		StartedAt: laterTick.Add(time.Second),
		Results:   []SQLHealthCheckResult{{IP: "A"}, {IP: "B", InRecovery: true}},
	}, sqlDiagnosticPoll, nil)
	assert.Equal(t, laterTick, health.sqlComparisonLatest[target].ScheduledAt)
	assert.Contains(t, health.sqlHealthState.lastKnownHealthy, "A")
	for range maxFailedHostLookups {
		health.refreshSQLResolved(false, []string{"B"}, maxFailedHostLookups)
	}
	assert.Contains(t, health.sqlHealthState.Snapshot().Resolved, "A")
}

func TestDynamicRoutingKeepsDelayedFallbackProbeDiagnostic(t *testing.T) {
	w := newTestWorker(newMockProber(map[string][]string{"db.example.com": {"A", "B"}}, "A"))
	probe := &fakeSQLHealthProber{
		responses: map[string][]fakeSQLHealthProbeResponse{
			"activeA": {{}}, "activeB": {{inRecovery: true}},
			"fallbackA": {{err: &pgconn.PgError{Code: "57P01"}}}, "fallbackB": {{}},
		},
		calls: make(map[string]int),
	}
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var block atomic.Bool
	w.newSQLChecker = func(context.Context) *SQLHealthChecker {
		return newTestSQLHealthChecker(t, probe, 1, SQLHealthCheckHooks{
			ProbeFinished: func(result SQLHealthCheckResult, _ bool, _ time.Duration, _ []string) {
				if result.IP == "B" && block.CompareAndSwap(true, false) {
					close(started)
					<-release
				}
			},
		})
	}
	routingEnabled := func(context.Context) SQLHealthFeatureFlagEvaluation { return validSQLHealthFeatureFlag(true) }
	active := w.Subscribe("db.example.com", false, "active", nil, &SQLHealthConfig{
		ConnStringForIP: func(ip string) string { return "active" + ip },
		RoutingEnabled:  routingEnabled,
	})
	t.Cleanup(func() { w.Unsubscribe(active) })
	health := receivePoolHealth(t, active)
	w.RefreshSQL()
	require.True(t, health.IsHealthy("A"))

	evaluation := validSQLHealthFeatureFlag(false)
	fallback := w.Subscribe("db.example.com", false, "fallback", nil, &SQLHealthConfig{
		ConnStringForIP: func(ip string) string { return "fallback" + ip },
		ChecksEnabled:   func(context.Context) SQLHealthFeatureFlagEvaluation { return evaluation },
		RoutingEnabled:  routingEnabled,
	})
	t.Cleanup(func() { w.Unsubscribe(fallback) })
	require.Same(t, health, receivePoolHealth(t, fallback))
	target := health.subscriptionTargets[fallback]
	group := sqlHealthGroup{poolHealth: health, targets: []*sqlHealthTarget{target}}
	w.checkSQLHealthGroup(group, time.Now())
	modeChangedAt := health.routingModeChangedAt

	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(func() {
		unblock()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("fallback probe did not finish after release")
		}
	})
	evaluation = SQLHealthFeatureFlagEvaluation{Enabled: true}
	block.Store(true)
	go func() {
		defer close(done)
		w.checkSQLHealthGroup(group, time.Now())
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("fallback probe did not start")
	}
	evaluation = validSQLHealthFeatureFlag(true)
	w.checkSQLHealthGroup(group, time.Now())
	require.Equal(t, modeChangedAt, health.routingModeChangedAt, "the active sibling keeps routing enabled")
	unblock()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("fallback probe did not finish")
	}

	assert.True(t, health.IsHealthy("A"))
	assert.False(t, health.IsHealthy("B"))
	assert.Empty(t, health.hybridPolicy.routingBanSnapshot())
	assert.Contains(t, health.sqlComparisonLatest, target, "the fallback probe remains available for diagnostics")
	_, recorded := health.sqlRoutingLatest[target]
	assert.False(t, recorded, "a later enable cannot grant routing permission to a running probe")
}

func TestSQLTargetRegisteredBeforeSubscriberNotification(t *testing.T) {
	w := newTestWorker(newMockProber(map[string][]string{"db.example.com": {"A"}}, "A"))
	created := make(chan struct{})
	w.newSQLChecker = func(context.Context) *SQLHealthChecker {
		close(created)
		return newTestSQLHealthChecker(t, &fakeSQLHealthProber{}, 1, SQLHealthCheckHooks{})
	}
	patroni := w.Subscribe("db.example.com", false, "db", nil, nil)
	defer w.Unsubscribe(patroni)
	s := receivePoolHealth(t, patroni)
	result := make(chan HealthUpdates, 1)
	// A concurrent retirement must see the new target even if subscriber
	// registration is blocked.
	s.mu.Lock()
	go func() {
		result <- w.Subscribe("db.example.com", false, "db", nil, &SQLHealthConfig{
			ConnStringForIP: func(ip string) string { return ip },
		})
	}()
	<-created
	targets := s.sqlTargetValues()
	s.mu.Unlock()
	defer w.Unsubscribe(<-result)
	require.Len(t, targets, 1)
}

func TestDynamicRoutingFiltersCachedAndInFlightEvidence(t *testing.T) {
	w, s, flag := newDynamicRoutingHealth(t)
	old := &sqlHealthTarget{poolHealth: s}
	late := &sqlHealthTarget{poolHealth: s}
	fresh := &sqlHealthTarget{poolHealth: s}
	oldRoles := []SQLHealthCheckResult{{IP: "A", Err: &pgconn.PgError{Code: "57P02"}}, {IP: "B"}}
	ips := []string{"A", "B"}
	w.applyPatroniHealth(s, map[string]bool{"A": false, "B": true}, nil, ips, time.Now())
	w.applyPatroniHealth(s, map[string]bool{"A": true, "B": false}, nil, ips, time.Now())
	patroniLeaderChangedAt := s.hybridPolicy.patroniLeaderChangedAt
	require.False(t, patroniLeaderChangedAt.IsZero())
	at := time.Now()
	w.completeSQLHealthCheck(old, 0, at, []string{"A", "B"}, map[string]struct{}{"A": {}, "B": {}}, SQLHealthCheckOutcome{StartedAt: at, Results: oldRoles})
	require.Contains(t, s.hybridPolicy.routingBannedIPs, "A")
	for range 2 { // Include rapid on/off/on, not only one transition.
		flag.Store(false)
		w.refreshRoutingFlag(s, false)
		flag.Store(true)
		w.refreshRoutingFlag(s, false)
	}
	require.True(t, s.routingModeChangedAt.After(at))
	require.Equal(t, patroniLeaderChangedAt, s.hybridPolicy.patroniLeaderChangedAt)
	w.completeSQLHealthCheck(late, 0, at, []string{"A", "B"}, map[string]struct{}{"A": {}, "B": {}}, SQLHealthCheckOutcome{
		StartedAt: at, Results: []SQLHealthCheckResult{{IP: "A", InRecovery: true}, {IP: "B"}},
	})
	require.True(t, s.IsHealthy("A"), "an old B result must not take over while Patroni still reports A")
	require.True(t, s.awaitingSQLDecision, "the handoff still needs a current SQL decision")
	_, recorded := s.sqlRoutingLatest[late]
	require.False(t, recorded, "old results must stay out of the routing cache")
	w.completeSQLHealthCheck(fresh, 0, time.Now(), []string{"A", "B"}, map[string]struct{}{"A": {}, "B": {}}, SQLHealthCheckOutcome{
		StartedAt: time.Now(), Results: []SQLHealthCheckResult{{IP: "A"}, {IP: "B", InRecovery: true}},
	})
	assert.True(t, s.sqlRoutingActive, "old cached B must not conflict with fresh A")
	assert.True(t, s.IsHealthy("A"))
	assert.Empty(t, s.hybridPolicy.routingBannedIPs, "cached shutdowns from a previous period cannot re-ban A")
	assert.Len(t, s.sqlComparisonLatest, 3, "raw shadow evidence remains available")
	// An obsolete empty completion cannot restore Patroni over a newer SQL route.
	s.publishRoutingSnapshot(map[string]bool{"B": true}, []string{"B"})
	s.sqlHealthState = NewHealthState()
	w.completeSQLHealthCheck(late, 0, at, nil, nil, SQLHealthCheckOutcome{})
	assert.True(t, s.IsHealthy("B"))
	assert.True(t, s.sqlRoutingActive)
}

func TestDynamicRoutingKeepsPatroniThroughPartialPollsAfterEnable(t *testing.T) {
	w, health, flag := newDynamicRoutingHealth(t)
	target := &sqlHealthTarget{poolHealth: health}
	flag.Store(false)
	w.refreshRoutingFlag(health, false)
	flag.Store(true)
	w.refreshRoutingFlag(health, false)

	pollStartedAt := time.Now()
	health.sqlHealthState.Track([]string{"C"})
	shutdown := &pgconn.PgError{Code: "57P01"}
	w.completeSQLHealthCheck(target, 0, pollStartedAt, []string{"A", "B"}, nil, SQLHealthCheckOutcome{
		StartedAt: pollStartedAt,
		Results:   []SQLHealthCheckResult{{IP: "A", Err: shutdown}, {IP: "B"}},
	})
	require.Contains(t, health.hybridPolicy.routingBanSnapshot(), "A")
	assert.True(t, health.IsHealthy("A"), "a partial poll cannot remove the Patroni route during handoff")
	assert.False(t, health.IsHealthy("B"), "a partial poll cannot select a SQL route")

	ips := []string{"A", "B", "C"}
	health.trackNewIPs(ips)
	w.applyPatroniHealth(health, map[string]bool{"A": true, "B": false, "C": false}, nil, ips, pollStartedAt.Add(time.Second))
	assert.True(t, health.IsHealthy("A"), "Patroni refreshes must also publish unfiltered health during handoff")
	assert.ElementsMatch(t, ips, health.Snapshot().Resolved)

	freshAt := pollStartedAt.Add(2 * time.Second)
	w.completeSQLHealthCheckMode(target, 0, freshAt, ips, nil, SQLHealthCheckOutcome{
		StartedAt: freshAt,
		Results:   []SQLHealthCheckResult{{IP: "B", InRecovery: true}, {IP: "C"}},
	}, sqlRoutingPoll, []string{"A"})
	require.True(t, health.IsHealthy("C"), "a complete poll of the eligible IPs can take over")
	assert.False(t, health.IsHealthy("A"))

	laterAt := freshAt.Add(time.Second)
	health.sqlHealthState.Track([]string{"D"})
	w.completeSQLHealthCheckMode(target, 0, laterAt, ips, nil, SQLHealthCheckOutcome{
		StartedAt: laterAt,
		Results:   []SQLHealthCheckResult{{IP: "B", InRecovery: true}, {IP: "C", Err: shutdown}},
	}, sqlRoutingPoll, []string{"A"})
	assert.False(t, health.IsHealthy("C"), "shutdown bans take effect after the handoff")
}

func TestDynamicRoutingKeepsPatroniThroughEmptyRoutingPollAfterEnable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const a, b = "192.0.2.1", "192.0.2.2"
		w, health, probe, _ := newSQLRecoveryWorker(t, a)
		var enabled atomic.Bool
		health.routingFlag = newSQLFlagReader(func(context.Context) SQLHealthFeatureFlagEvaluation {
			return validSQLHealthFeatureFlag(enabled.Load())
		})
		w.refreshRoutingFlag(health, false)
		enabled.Store(true)
		w.refreshRoutingFlag(health, false)

		target := health.sqlTargetValues()[0]
		startedAt := time.Now()
		// DNS adds B while the first SQL round only covers A.
		health.refreshSQLResolved(false, []string{a, b}, w.absenceThreshold)
		w.completeSQLHealthCheck(target, health.currentSQLComparisonGeneration(target), startedAt, []string{a}, nil, SQLHealthCheckOutcome{
			StartedAt: startedAt,
			Results:   []SQLHealthCheckResult{{IP: a, Err: &pgconn.PgError{Code: "57P01"}}},
		})
		require.True(t, health.awaitingSQLDecision)
		require.Contains(t, health.hybridPolicy.routingBanSnapshot(), a)

		for range w.absenceThreshold - 1 {
			health.refreshSQLResolved(false, []string{a}, w.absenceThreshold)
		}
		probeRelease := make(chan struct{})
		releaseProbe := sync.OnceFunc(func() { close(probeRelease) })
		defer releaseProbe()
		probe.mu.Lock()
		probe.release = map[string]chan struct{}{a: probeRelease}
		probe.mu.Unlock()

		time.Sleep(time.Nanosecond)
		w.runSQLHealthGroup(w.sqlHealthGroups()[0], time.Now(), false)
		synctest.Wait()
		require.Equal(t, []string{a}, health.sqlHealthState.Snapshot().Resolved)
		require.True(t, health.awaitingSQLDecision, "the empty routing half cannot complete the handoff")
		require.True(t, health.IsHealthy(a), "Patroni still supplies the route")

		releaseProbe()
		synctest.Wait()
		require.Empty(t, health.hybridPolicy.routingBanSnapshot())
		require.True(t, health.awaitingSQLDecision, "recovery only updates the ban list")

		time.Sleep(time.Nanosecond)
		w.RefreshSQL()
		require.False(t, health.awaitingSQLDecision)
		require.True(t, health.sqlRoutingActive, "a fresh routing probe can take over")
		require.True(t, health.IsHealthy(a))
	})
}

func TestDynamicRoutingKeepsPatroniWhenDNSDiscardsOnlyRoutingResult(t *testing.T) {
	const a, b = "A", "B"
	w, health, flag := newDynamicRoutingHealth(t)
	target := &sqlHealthTarget{poolHealth: health}
	flag.Store(false)
	w.refreshRoutingFlag(health, false)
	flag.Store(true)
	w.refreshRoutingFlag(health, false)

	startedAt := time.Now()
	w.completeSQLHealthCheck(target, 0, startedAt, []string{a}, nil, SQLHealthCheckOutcome{
		StartedAt: startedAt,
		Results:   []SQLHealthCheckResult{{IP: a, Err: &pgconn.PgError{Code: "57P01"}}},
	})
	require.Contains(t, health.hybridPolicy.routingBanSnapshot(), a)
	require.True(t, health.awaitingSQLDecision)

	// DNS evicts B while the routing half is checking it.
	splitStartedAt := startedAt.Add(time.Second)
	for range w.absenceThreshold {
		health.refreshSQLResolved(false, []string{a}, w.absenceThreshold)
	}
	require.Equal(t, []string{a}, health.sqlHealthState.Snapshot().Resolved)

	w.completeSQLHealthCheckMode(target, 0, splitStartedAt, []string{a, b}, nil, SQLHealthCheckOutcome{
		StartedAt: splitStartedAt,
		Results:   []SQLHealthCheckResult{{IP: b, InRecovery: true}},
	}, sqlRoutingPoll, []string{a})
	require.True(t, health.awaitingSQLDecision)
	require.True(t, health.IsHealthy(a), "Patroni keeps its route while A is still banned")
}

func TestDynamicRoutingKeepsPatroniThroughEmptyCompletePollAfterEnable(t *testing.T) {
	const a, b = "A", "B"
	w, health, flag := newDynamicRoutingHealth(t)
	health.sqlHealthState = NewHealthState()
	flag.Store(false)
	w.refreshRoutingFlag(health, false)
	flag.Store(true)
	w.refreshRoutingFlag(health, false)

	emptyTarget := &sqlHealthTarget{poolHealth: health}
	emptyStartedAt := time.Now()
	// A second credential discovers A and B while the empty poll is in flight.
	health.refreshSQLResolved(false, []string{a, b}, w.absenceThreshold)
	partialTarget := &sqlHealthTarget{poolHealth: health}
	partialStartedAt := emptyStartedAt.Add(time.Nanosecond)
	w.completeSQLHealthCheck(partialTarget, 0, partialStartedAt, []string{a}, nil, SQLHealthCheckOutcome{
		StartedAt: partialStartedAt,
		Results:   []SQLHealthCheckResult{{IP: a, Err: &pgconn.PgError{Code: "57P01"}}},
	})
	require.Contains(t, health.hybridPolicy.routingBanSnapshot(), a)
	require.True(t, health.awaitingSQLDecision)

	for range w.absenceThreshold {
		health.refreshSQLResolved(false, []string{a}, w.absenceThreshold)
	}
	require.Equal(t, []string{a}, health.sqlHealthState.Snapshot().Resolved)

	w.completeSQLHealthCheck(emptyTarget, 0, emptyStartedAt, nil, nil, SQLHealthCheckOutcome{
		StartedAt: emptyStartedAt,
	})
	require.True(t, health.awaitingSQLDecision, "the empty normal poll cannot complete the handoff")
	require.True(t, health.IsHealthy(a), "Patroni keeps its route while A is still banned")
}

func TestDynamicRoutingRejectsRecoveryFromPreviousMode(t *testing.T) {
	const a, b, c = "10.0.0.1", "10.0.0.2", "10.0.0.3"
	w, health, probe, _ := newSQLRecoveryWorker(t, a, b, c)
	var enabled atomic.Bool
	enabled.Store(true)
	health.routingFlag = newSQLFlagReader(func(context.Context) SQLHealthFeatureFlagEvaluation {
		return validSQLHealthFeatureFlag(enabled.Load())
	})
	shutdown := &pgconn.PgError{Code: "57P01"}
	probe.mu.Lock()
	probe.responses[a] = fakeSQLHealthProbeResponse{err: shutdown}
	probe.responses[b] = fakeSQLHealthProbeResponse{}
	probe.mu.Unlock()
	w.RefreshSQL()
	require.Contains(t, health.hybridPolicy.routingBanSnapshot(), a)
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(func() {
		unblock()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("recovery did not finish after release")
		}
	})
	probe.mu.Lock()
	probe.started = map[string]chan struct{}{a: started}
	probe.release = map[string]chan struct{}{a: release}
	probe.startOnce = map[string]*sync.Once{a: {}}
	probe.mu.Unlock()
	go func() { defer close(done); w.RefreshSQL() }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("recovery did not start")
	}
	target := health.sqlTargetValues()[0]
	require.Eventually(t, func() bool { return !target.sqlRoundRunning() && health.IsHealthy(b) }, time.Second, time.Millisecond)
	enabled.Store(false)
	w.refreshRoutingFlag(health, false)
	enabled.Store(true)
	w.refreshRoutingFlag(health, false)
	require.True(t, health.IsHealthy(a), "Patroni remains authoritative after re-enable")
	unblock()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("old recovery did not finish")
	}
	require.Empty(t, health.hybridPolicy.routingBanSnapshot(), "old recovery cannot recreate a cleared ban")
	require.True(t, health.sqlComparisonLatest[target].ScheduledAt.Before(health.routingModeChangedAt), "raw comparisons retain the old poll")
	probe.mu.Lock()
	probe.responses[a] = fakeSQLHealthProbeResponse{inRecovery: true}
	probe.mu.Unlock()
	w.RefreshSQL()
	require.True(t, health.IsHealthy(b), "fresh split-era checks can take ownership after re-enable")
	require.False(t, health.sqlRoutingLatest[target].ScheduledAt.Before(health.routingModeChangedAt))

	// Start a genuinely split poll in the new period. Both halves, including
	// their eventual raw comparison, must keep the same scheduled time.
	probe.mu.Lock()
	probe.responses[a] = fakeSQLHealthProbeResponse{err: shutdown}
	probe.mu.Unlock()
	w.RefreshSQL()
	require.Contains(t, health.hybridPolicy.routingBanSnapshot(), a)
	probe.mu.Lock()
	probe.responses[b] = fakeSQLHealthProbeResponse{inRecovery: true}
	probe.responses[c] = fakeSQLHealthProbeResponse{}
	probe.mu.Unlock()
	w.RefreshSQL()
	require.True(t, health.IsHealthy(c))
	require.False(t, health.IsHealthy(b))
	require.False(t, health.sqlRoutingLatest[target].ScheduledAt.Before(health.routingModeChangedAt))
	require.Equal(t, health.sqlRoutingLatest[target].ScheduledAt, health.sqlComparisonLatest[target].ScheduledAt)
}

func TestDynamicRoutingClearsHistoryBansAndQueuedTiming(t *testing.T) {
	w, s, flag := newDynamicRoutingHealth(t)
	p := s.hybridPolicy
	at := time.Now()
	p.observeSQL([]string{"A", "B"}, SQLHealthCheckOutcome{PrimaryIPs: []string{"B"}}, at)
	p.observeSQLBanEvidence([]string{"A", "B"}, SQLHealthResultsSnapshot{
		ObservedAt: at, Results: []SQLHealthCheckResult{{IP: "A", Err: &pgconn.PgError{Code: "57P02"}}},
	})
	p.recordRoutingLeaderLocked("hybrid", nil, at.Add(time.Second), SQLRoutingResultConclusive)
	require.False(t, p.routingDowntimeStartedAt.IsZero())
	var changes []SQLRoutingBanChange
	var comparisons int
	w.sqlHooks.RoutingBanChanged = func(change SQLRoutingBanChange, _ []string) {
		if assert.True(t, s.routingMu.TryLock(), "mode-change hooks run outside routing locks") {
			s.routingMu.Unlock()
		}
		if assert.True(t, s.sqlComparisonMu.TryLock(), "mode-change hooks run outside comparison locks") {
			s.sqlComparisonMu.Unlock()
		}
		changes = append(changes, change)
	}
	w.sqlHooks.LeaderRoutingCompared = func(LeaderRoutingComparison, []string) { comparisons++ }
	flag.Store(false)
	w.refreshRoutingFlag(s, false)
	assert.True(t, s.IsHealthy("A"), "disable restores raw Patroni even when A was banned")
	assert.Empty(t, p.awaitingPatroniLeader)
	assert.Empty(t, p.supersededPatroniLeader)
	assert.Empty(t, p.supersededSQLLeaders)
	assert.False(t, p.patroniRecoveryActive)
	assert.True(t, p.sqlNoPrimaryAt.IsZero())
	assert.True(t, p.patroniRecoveryAt.IsZero())
	assert.True(t, p.routingDowntimeStartedAt.IsZero())
	assert.Empty(t, p.routingTiming.pending)
	require.Equal(t, []SQLRoutingBanChange{{IP: "A", Reason: SQLRoutingUnbanReasonRoutingModeChanged}}, changes)
	// Off-mode ban observations stay diagnostic and are cleared again on enable.
	p.observeSQLBanEvidence([]string{"A", "B"}, SQLHealthResultsSnapshot{
		ObservedAt: time.Now(), Results: []SQLHealthCheckResult{{IP: "A", Err: &pgconn.PgError{Code: "57P02"}}},
	})
	flag.Store(true)
	w.refreshRoutingFlag(s, false)
	assert.Empty(t, p.routingBannedIPs)
	assert.True(t, s.IsHealthy("A"))
	require.Len(t, changes, 2)
	w.reportHybridDecision(s, hybridRoutingDecision{routingComparison: &LeaderRoutingComparison{HasDowntimeComparison: true}}, false)
	assert.Zero(t, comparisons, "a queued comparison from an old period cannot emit after re-enable")
	w.reportHybridDecision(s, hybridRoutingDecision{timingModeChangedAt: s.routingModeChangedAt, routingComparison: &LeaderRoutingComparison{}}, false)
	assert.Equal(t, 1, comparisons)
}

func TestDynamicRoutingTimingWaitsForFreshAgreement(t *testing.T) {
	p := newHybridHealthPolicy(true)
	at := time.Now()
	ips := []string{"A", "B", "C", "D"}
	observeSQL := func(leader string, offset time.Duration) hybridRoutingDecision {
		outcome := SQLHealthCheckOutcome{StartedAt: at.Add(offset)}
		if leader != "" {
			outcome.PrimaryIPs = []string{leader}
		}
		return p.observeSQL(ips, outcome, at.Add(offset))
	}
	p.observePatroni(map[string]bool{"A": true}, at)
	observeSQL("A", 0)
	observeSQL("", time.Second)
	observeSQL("B", 2*time.Second)
	p.setRoutingEnabled(false)
	p.setRoutingEnabled(true)
	require.Nil(t, p.observePatroni(map[string]bool{"C": true}, at.Add(time.Hour)).routingComparison)
	require.Nil(t, observeSQL("B", time.Hour+time.Second).routingComparison)
	require.Nil(t, observeSQL("C", time.Hour+2*time.Second).routingComparison)
	require.False(t, p.routingTimingNeedsBaseline)
	observeSQL("", time.Hour+3*time.Second)
	observeSQL("D", time.Hour+4*time.Second)
	comparison := p.observePatroni(map[string]bool{"D": true}, at.Add(time.Hour+5*time.Second)).routingComparison
	require.NotNil(t, comparison)
	require.True(t, comparison.HasDowntimeComparison)
	assert.Equal(t, time.Second, comparison.HybridDowntime)
	assert.Equal(t, 2*time.Second, comparison.PatroniDowntime)
	assert.Equal(t, float64(50), comparison.DowntimeReductionPercent)
}
