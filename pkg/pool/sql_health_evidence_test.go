// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestSQLRoutingSnapshotPreservesPollCandidatesThroughMembershipChanges(t *testing.T) {
	const a, b, c, d = "10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"
	health := newTestPoolHealth(a, b, d)
	health.sqlHealthState = NewHealthState()
	health.sqlHealthState.Track([]string{a, b, d})
	target := &sqlHealthTarget{poolHealth: health}
	candidates := []string{c, b, a}
	now := time.Now()
	results := []SQLHealthCheckResult{{IP: c, InRecovery: true}, {IP: a}}
	health.recordSQLPollEvidenceLocked(target, now, now, candidates, SQLHealthCheckOutcome{
		StartedAt: now, Results: results,
	}, sqlRoutingPoll, []string{b})

	stored := health.sqlRoutingLatest[target]
	require.Equal(t, []string{b, a}, stored.CandidateIPs)
	require.Equal(t, []string{b}, stored.BannedIPs)
	require.Equal(t, results[1:], stored.Results)
	require.Equal(t, []string{c, b, a}, candidates)
	candidates[1] = d
	require.Equal(t, []string{b, a}, stored.CandidateIPs)
}

func TestRecoveryUnbanRequiresNewCompleteEligibleCoverage(t *testing.T) {
	const a, b, c = "192.0.2.1", "192.0.2.2", "192.0.2.3"
	health := newTestPoolHealth(a, b)
	health.sqlHealthState = NewHealthState()
	health.sqlHealthState.Track([]string{a, b})
	health.hybridPolicy = newHybridHealthPolicy(true)
	health.routingEnabledFn = func(context.Context) SQLHealthFeatureFlagEvaluation { return validSQLHealthFeatureFlag(true) }
	w := newTestWorker(nil)
	now := time.Now()
	target := &sqlHealthTarget{poolHealth: health}
	health.hybridPolicy.routingBannedIPs[a] = sqlRoutingBan{bannedAt: now.Add(-time.Second)}
	w.applyPatroniHealth(health, map[string]bool{a: false, b: true}, nil, []string{a, b}, now)
	// Discovery adds an unrelated IP after the recovery poll captured its candidates.
	health.sqlHealthState.Track([]string{c})
	retained := map[string]struct{}{a: {}, b: {}, c: {}}
	outcome := SQLHealthCheckOutcome{StartedAt: now, PrimaryIPs: []string{a}, Results: []SQLHealthCheckResult{{IP: a, StartedAt: now, CompletedAt: now}}}
	w.completeSQLHealthCheckMode(target, 0, now, []string{a, b}, retained, outcome, sqlRecoveryPoll, nil)
	require.NotContains(t, health.hybridPolicy.routingBanSnapshot(), a, "new discovery must not block per-IP recovery")
	require.False(t, health.IsHealthy(a), "recovery alone must not publish a newly unbanned primary")
	require.Empty(t, health.sqlRoutingLatest, "unbanning does not supply routing roles")
	// This routing poll excluded A before it was unbanned. Cached recovery evidence cannot fill it in.
	w.completeSQLHealthCheckMode(target, 0, now, []string{a, b}, retained, SQLHealthCheckOutcome{StartedAt: now, PrimaryIPs: []string{b}, Results: []SQLHealthCheckResult{{IP: b}}}, sqlRoutingPoll, []string{a})
	require.False(t, health.IsHealthy(a))
	require.False(t, health.sqlRoutingActive, "an unchecked newly eligible IP prevents SQL publication")
	require.Equal(t, []string{a}, health.sqlRoutingLatest[target].BannedIPs)
	// A later poll covers all IPs and sees two primaries: it must use Patroni fallback.
	w.completeSQLHealthCheck(target, 0, now.Add(time.Second), []string{a, b, c}, retained, SQLHealthCheckOutcome{StartedAt: now.Add(time.Second), PrimaryIPs: []string{a, b}, Results: []SQLHealthCheckResult{{IP: a}, {IP: b}, {IP: c, InRecovery: true}}})
	require.False(t, health.sqlRoutingActive)
	require.False(t, health.IsHealthy(a))
	require.True(t, health.IsHealthy(b))
}

func TestUnbanRejectsPreBanRoutingRoles(t *testing.T) {
	for _, cached := range []bool{false, true} {
		name := "delayed_poll"
		if cached {
			name = "cached_credential"
		}
		t.Run(name, func(t *testing.T) {
			const leader, standby = "192.0.2.1", "192.0.2.2"
			ips := []string{leader, standby}
			retained := map[string]struct{}{leader: {}, standby: {}}
			health := newTestPoolHealth(ips...)
			health.sqlHealthState = NewHealthState()
			health.sqlHealthState.Track(ips)
			health.hybridPolicy = newHybridHealthPolicy(true)
			health.routingEnabledFn = func(context.Context) SQLHealthFeatureFlagEvaluation { return validSQLHealthFeatureFlag(true) }
			w := newTestWorker(nil)
			first, second := &sqlHealthTarget{poolHealth: health}, &sqlHealthTarget{poolHealth: health}
			oldAt := time.Now().Add(-time.Second)
			old := SQLHealthCheckOutcome{StartedAt: oldAt, Results: []SQLHealthCheckResult{
				{IP: leader, StartedAt: oldAt, CompletedAt: oldAt.Add(time.Millisecond)},
				{IP: standby, InRecovery: true, StartedAt: oldAt, CompletedAt: oldAt.Add(time.Millisecond)},
			}}
			if cached {
				w.completeSQLHealthCheck(first, 0, oldAt, ips, retained, old)
				require.True(t, health.IsHealthy(leader))
			}
			now := time.Now()
			w.completeSQLHealthCheck(second, 0, now, ips, retained, SQLHealthCheckOutcome{StartedAt: now, Results: []SQLHealthCheckResult{
				{IP: leader, Err: &pgconn.PgError{Code: "57P01"}}, {IP: standby, InRecovery: true},
			}})
			require.Contains(t, health.hybridPolicy.routingBanSnapshot(), leader)
			w.applyPatroniHealth(health, map[string]bool{leader: false, standby: false}, nil, ips, time.Now())
			now = time.Now()
			w.completeSQLHealthCheckMode(second, 0, now, ips, retained, SQLHealthCheckOutcome{StartedAt: now, Results: []SQLHealthCheckResult{
				{IP: leader, InRecovery: true, StartedAt: now, CompletedAt: now},
			}}, sqlRecoveryPoll, []string{leader})
			require.NotContains(t, health.hybridPolicy.routingBanSnapshot(), leader)
			if cached {
				now = time.Now()
				w.completeSQLHealthCheck(second, 0, now, ips, retained, SQLHealthCheckOutcome{StartedAt: now, Results: []SQLHealthCheckResult{
					{IP: leader, Err: context.DeadlineExceeded}, {IP: standby, InRecovery: true},
				}})
			} else {
				w.completeSQLHealthCheck(first, 0, oldAt, ips, retained, old)
			}
			require.False(t, health.IsHealthy(leader), "unbanning must not revive a pre-ban primary answer")
			now = time.Now()
			w.completeSQLHealthCheck(second, 0, now, ips, retained, SQLHealthCheckOutcome{StartedAt: now, Results: []SQLHealthCheckResult{
				{IP: leader, InRecovery: true, StartedAt: now, CompletedAt: now},
				{IP: standby, StartedAt: now, CompletedAt: now},
			}})
			require.True(t, health.IsHealthy(standby), "a post-unban normal poll can select the replacement")
			require.False(t, health.IsHealthy(leader))
		})
	}
}

func TestRoutingCoverageExemptsOnlyCurrentlyBannedIPs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mode   sqlPollMode
		banned bool
	}{
		{name: "full poll with banned IP", mode: sqlCompletePoll, banned: true},
		{name: "split poll with banned IP", mode: sqlRoutingPoll, banned: true},
		{name: "full poll with unbanned IP", mode: sqlCompletePoll},
		{name: "split poll with unbanned IP", mode: sqlRoutingPoll},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const formerLeader, replacement = "192.0.2.1", "192.0.2.2"
			ips := []string{formerLeader, replacement}
			health := newTestPoolHealth(ips...)
			health.sqlHealthState = NewHealthState()
			health.sqlHealthState.Track(ips)
			health.hybridPolicy = newHybridHealthPolicy(true)
			health.routingEnabledFn = func(context.Context) SQLHealthFeatureFlagEvaluation { return validSQLHealthFeatureFlag(true) }
			startedAt := time.Now().Add(-10 * time.Second)
			ban := sqlRoutingBan{unbannedAt: startedAt.Add(2 * time.Second)}
			if tc.banned {
				ban.bannedAt = startedAt.Add(3 * time.Second)
			}
			health.hybridPolicy.routingBannedIPs[formerLeader] = ban
			target := &sqlHealthTarget{poolHealth: health}
			outcome := SQLHealthCheckOutcome{StartedAt: startedAt, Results: []SQLHealthCheckResult{
				{IP: formerLeader, StartedAt: startedAt, CompletedAt: startedAt.Add(time.Millisecond)},
				{IP: replacement, StartedAt: startedAt, CompletedAt: time.Now()},
			}}
			w := newTestWorker(nil)
			w.completeSQLHealthCheckMode(target, 0, startedAt, ips, map[string]struct{}{formerLeader: {}, replacement: {}}, outcome, tc.mode, nil)
			require.False(t, health.IsHealthy(formerLeader), "the pre-unban result must not restore the former leader")
			require.Equal(t, tc.banned, health.IsHealthy(replacement), "only an actively banned IP is exempt from fresh coverage")
		})
	}
}

func TestLateShutdownDoesNotRebanRecoveredPrimary(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mode    sqlPollMode
		partial bool
		timeout bool
	}{
		{name: "complete", mode: sqlCompletePoll},
		{name: "routing", mode: sqlRoutingPoll},
		{name: "partial", mode: sqlCompletePoll, partial: true},
		{name: "recovery", mode: sqlRecoveryPoll},
		{name: "complete after timeout", mode: sqlCompletePoll, timeout: true},
		{name: "routing after timeout", mode: sqlRoutingPoll, timeout: true},
		{name: "partial after timeout", mode: sqlCompletePoll, partial: true, timeout: true},
		{name: "recovery after timeout", mode: sqlRecoveryPoll, timeout: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const leader, standby = "192.0.2.1", "192.0.2.2"
			ips := []string{leader, standby}
			retained := map[string]struct{}{leader: {}, standby: {}}
			health := newTestPoolHealth(ips...)
			health.sqlHealthState = NewHealthState()
			health.sqlHealthState.Track(ips)
			health.hybridPolicy = newHybridHealthPolicy(true)
			health.routingEnabledFn = func(context.Context) SQLHealthFeatureFlagEvaluation { return validSQLHealthFeatureFlag(true) }
			target := &sqlHealthTarget{poolHealth: health}
			w := newTestWorker(nil)
			now := time.Now()
			if tc.timeout {
				health.hybridPolicy.routingBannedIPs[leader] = sqlRoutingBan{unbannedAt: now.Add(-500 * time.Millisecond)}
			}
			newer := SQLHealthCheckOutcome{StartedAt: now, Results: []SQLHealthCheckResult{
				{IP: leader, StartedAt: now, CompletedAt: now}, {IP: standby, InRecovery: true, StartedAt: now, CompletedAt: now},
			}}
			w.completeSQLHealthCheck(target, 0, now, ips, retained, newer)
			if tc.timeout {
				at := time.Now()
				w.completeSQLHealthCheck(target, 0, at, ips, retained, SQLHealthCheckOutcome{StartedAt: at, Results: []SQLHealthCheckResult{
					{IP: leader, StartedAt: at, CompletedAt: at, Err: context.DeadlineExceeded},
					{IP: standby, InRecovery: true, StartedAt: at, CompletedAt: at},
				}})
			}
			require.True(t, health.IsHealthy(leader))
			stored := health.sqlBanLatest[target][leader].result
			oldAt := now.Add(-time.Second)
			shutdown := SQLHealthCheckResult{IP: leader, StartedAt: oldAt, CompletedAt: oldAt.Add(time.Millisecond), Err: &pgconn.PgError{Code: "57P01"}}
			old := SQLHealthCheckOutcome{StartedAt: oldAt, Results: []SQLHealthCheckResult{shutdown}}
			candidates := []string{leader}
			if !tc.partial {
				candidates = ips
				old.Results = append(old.Results, SQLHealthCheckResult{IP: standby, InRecovery: true, StartedAt: oldAt, CompletedAt: now})
			}
			var bans []SQLRoutingBanChange
			w.sqlHooks.RoutingBanChanged = func(change SQLRoutingBanChange, _ []string) { bans = append(bans, change) }
			w.completeSQLHealthCheckMode(target, 0, oldAt, candidates, retained, old, tc.mode, nil)
			require.Empty(t, bans)
			require.NotContains(t, health.hybridPolicy.routingBanSnapshot(), leader)
			require.True(t, health.IsHealthy(leader), "a delayed shutdown must not remove the newer confirmed primary")
			require.Equal(t, stored, health.sqlBanLatest[target][leader].result)
			require.Equal(t, shutdown, old.Results[0], "filtering must not mutate original probe results")
			if tc.mode == sqlCompletePoll {
				require.Equal(t, shutdown, health.sqlComparisonLatest[target].Results[0], "raw comparison evidence must retain the actual shutdown")
			}
			at := time.Now()
			w.completeSQLHealthCheck(target, 0, at, ips, retained, SQLHealthCheckOutcome{StartedAt: at, Results: []SQLHealthCheckResult{
				{IP: leader, StartedAt: at, CompletedAt: at, Err: shutdown.Err}, {IP: standby, InRecovery: true},
			}})
			require.Contains(t, health.hybridPolicy.routingBanSnapshot(), leader, "a new post-recovery shutdown must still ban the IP")
			require.False(t, health.IsHealthy(leader))
		})
	}
}

func TestLateSQLShutdownFilterKeepsUncertainEvidence(t *testing.T) {
	const ip = "192.0.2.1"
	at := time.Now()
	for _, tc := range []struct {
		name                string
		successStart        time.Time
		successErr          error
		missingShutdownTime bool
		otherCredential     bool
	}{
		{name: "overlapping probes", successStart: at.Add(500 * time.Millisecond)},
		{name: "touching intervals", successStart: at.Add(time.Second)},
		{name: "newer error", successStart: at.Add(2 * time.Second), successErr: context.DeadlineExceeded},
		{name: "unknown success start"},
		{name: "unknown shutdown start", successStart: at.Add(2 * time.Second), missingShutdownTime: true},
		{name: "different credential", successStart: at.Add(2 * time.Second), otherCredential: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target, other := &sqlHealthTarget{}, &sqlHealthTarget{}
			storedFor := target
			if tc.otherCredential {
				storedFor = other
			}
			health := &PoolHealth{sqlBanLatest: map[*sqlHealthTarget]map[string]sqlBanEvidence{
				storedFor: {ip: {result: SQLHealthCheckResult{IP: ip, StartedAt: tc.successStart, CompletedAt: at.Add(3 * time.Second), Err: tc.successErr}}},
			}}
			shutdown := SQLHealthCheckResult{IP: ip, StartedAt: at, CompletedAt: at.Add(time.Second), Err: &pgconn.PgError{Code: "57P01"}}
			if tc.missingShutdownTime {
				shutdown.StartedAt = time.Time{}
			}
			outcome := SQLHealthCheckOutcome{Results: []SQLHealthCheckResult{shutdown}}
			health.sqlComparisonMu.Lock()
			filtered := health.filterOldSQLResultsLocked(target, outcome)
			health.sqlComparisonMu.Unlock()
			require.Equal(t, outcome.Results, filtered.Results, "uncertain evidence must retain shutdown precedence")
		})
	}
}

func TestSQLRoutingOutcomeRequiresPostUnbanEvidence(t *testing.T) {
	const recovered, other = "192.0.2.1", "192.0.2.2"
	at := time.Now()
	bans := sqlRoutingBanlist{recovered: {unbannedAt: at}}
	health := &PoolHealth{hybridPolicy: newHybridHealthPolicy(true)}
	health.hybridPolicy.routingBannedIPs = bans
	for _, tc := range []struct {
		name    string
		ip      string
		start   time.Time
		poll    time.Time
		err     error
		wantLen int
	}{
		{name: "before unban", ip: recovered, start: at.Add(-time.Second)},
		{name: "at unban", ip: recovered, start: at},
		{name: "after unban", ip: recovered, start: at.Add(time.Second), wantLen: 1},
		{name: "known poll start", ip: recovered, poll: at.Add(time.Second), wantLen: 1},
		{name: "unknown start", ip: recovered},
		{name: "other IP", ip: other, start: at.Add(-time.Second), wantLen: 1},
		{name: "old timeout", ip: recovered, start: at.Add(-time.Second), err: context.DeadlineExceeded},
		{name: "old shutdown", ip: recovered, start: at.Add(-time.Second), err: &pgconn.PgError{Code: "57P01"}},
		{name: "new shutdown", ip: recovered, start: at.Add(time.Second), err: &pgconn.PgError{Code: "57P01"}, wantLen: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := SQLHealthResultsSnapshot{StartedAt: tc.poll, Results: []SQLHealthCheckResult{{IP: tc.ip, StartedAt: tc.start, Err: tc.err}}}
			outcome := snapshot.routingOutcome([]string{recovered, other}, bans)
			require.Len(t, outcome.Results, tc.wantLen)
			health.sqlComparisonMu.Lock()
			incoming := health.filterOldSQLResultsLocked(&sqlHealthTarget{}, SQLHealthCheckOutcome{StartedAt: tc.poll, Results: snapshot.Results})
			health.sqlComparisonMu.Unlock()
			require.Len(t, incoming.Results, tc.wantLen, "incoming evidence and cached routing roles must use the same boundary")
			require.Equal(t, tc.start, snapshot.Results[0].StartedAt, "filtering must preserve raw evidence")
		})
	}
}

func TestRoutingFreshnessIgnoresBannedOnlyCredentials(t *testing.T) {
	for _, eligible := range []bool{false, true} {
		name := "banned_only"
		if eligible {
			name = "eligible_timeout_still_limits_freshness"
		}
		t.Run(name, func(t *testing.T) {
			const formerLeader, replacement = "192.0.2.1", "192.0.2.2"
			ips := []string{formerLeader, replacement}
			now := time.Now()
			health := newTestPoolHealth(ips...)
			health.sqlHealthState = NewHealthState()
			health.sqlHealthState.Track(ips)
			health.hybridPolicy = newHybridHealthPolicy(true)
			health.hybridPolicy.patroniRecoveryActive = true
			health.hybridPolicy.patroniRecoveryAt = now.Add(-2 * time.Second)
			health.hybridPolicy.routingBannedIPs[formerLeader] = sqlRoutingBan{bannedAt: now.Add(-time.Second)}
			health.state.ReplaceRoutingSnapshot(map[string]bool{formerLeader: false, replacement: false}, ips)
			cached, fresh := &sqlHealthTarget{poolHealth: health}, &sqlHealthTarget{poolHealth: health}
			oldAt := now.Add(-3 * time.Second)
			oldIP := formerLeader
			skippedIP := replacement
			if eligible {
				oldIP = replacement
				skippedIP = formerLeader
			}
			health.sqlRoutingLatest = map[*sqlHealthTarget]SQLHealthResultsSnapshot{cached: {
				StartedAt: oldAt, ScheduledAt: oldAt, ObservedAt: oldAt.Add(time.Millisecond), CandidateIPs: ips,
				BannedIPs: []string{skippedIP}, Results: []SQLHealthCheckResult{{IP: oldIP, StartedAt: oldAt, CompletedAt: oldAt.Add(time.Millisecond), Err: context.DeadlineExceeded}},
			}}
			w := newTestWorker(nil)
			w.completeSQLHealthCheckMode(fresh, 0, now, ips, map[string]struct{}{formerLeader: {}, replacement: {}}, SQLHealthCheckOutcome{
				StartedAt: now, Results: []SQLHealthCheckResult{{IP: replacement, StartedAt: now, CompletedAt: now}},
			}, sqlRoutingPoll, []string{formerLeader})
			require.Equal(t, !eligible, health.IsHealthy(replacement))
			require.False(t, health.IsHealthy(formerLeader))
			require.Contains(t, health.sqlRoutingLatest, cached, "routing filtering must preserve the credential snapshot")
		})
	}
}

func TestRecoveryKeepsOtherCredentialsShutdownEvidence(t *testing.T) {
	const a, b = "10.0.0.1", "10.0.0.2"
	ips := []string{a, b}
	retained := map[string]struct{}{a: {}, b: {}}
	health := newTestPoolHealth(a, b)
	health.sqlHealthState = NewHealthState()
	health.sqlHealthState.Track(ips)
	health.hybridPolicy = newHybridHealthPolicy(true)
	health.routingEnabledFn = func(context.Context) SQLHealthFeatureFlagEvaluation { return validSQLHealthFeatureFlag(true) }
	w := newTestWorker(nil)
	now := time.Now()
	w.applyPatroniHealth(health, map[string]bool{a: false, b: true}, nil, ips, now)
	first, second := &sqlHealthTarget{poolHealth: health}, &sqlHealthTarget{poolHealth: health}
	shutdown := SQLHealthCheckOutcome{StartedAt: now, PrimaryIPs: []string{b}, Results: []SQLHealthCheckResult{{IP: a, Err: &pgconn.PgError{Code: "57P01"}}, {IP: b}}}
	w.completeSQLHealthCheck(first, 0, now, ips, retained, shutdown)
	w.completeSQLHealthCheck(second, 0, now, ips, retained, shutdown)
	recovery := SQLHealthCheckOutcome{StartedAt: now.Add(time.Second), Results: []SQLHealthCheckResult{{IP: a, InRecovery: true}}}
	w.completeSQLHealthCheckMode(first, 0, now.Add(time.Second), ips, retained, recovery, sqlRecoveryPoll, nil)
	require.Contains(t, health.hybridPolicy.routingBanSnapshot(), a, "the second credential still has shutdown evidence")
	w.completeSQLHealthCheckMode(second, 0, now.Add(2*time.Second), ips, retained, SQLHealthCheckOutcome{StartedAt: now.Add(2 * time.Second), Results: []SQLHealthCheckResult{{IP: b}}}, sqlRoutingPoll, nil)
	w.completeSQLHealthCheckMode(first, 0, now.Add(3*time.Second), ips, retained, recovery, sqlRecoveryPoll, nil)
	require.Contains(t, health.hybridPolicy.routingBanSnapshot(), a, "routing polls must preserve cached shutdown evidence on excluded IPs")
	w.completeSQLHealthCheckMode(second, 0, now.Add(4*time.Second), ips, retained, recovery, sqlRecoveryPoll, nil)
	require.NotContains(t, health.hybridPolicy.routingBanSnapshot(), a)
	require.True(t, health.IsHealthy(b))
}

func TestRecoveryDoesNotEvaluateTheRoutingFlag(t *testing.T) {
	const ip = "10.0.0.1"
	health := newTestPoolHealth(ip)
	health.sqlHealthState = NewHealthState()
	health.sqlHealthState.Track([]string{ip})
	health.hybridPolicy = newHybridHealthPolicy(true)
	health.hybridPolicy.routingBannedIPs[ip] = sqlRoutingBan{bannedAt: time.Now().Add(-time.Second)}
	health.routingEnabledFn = func(context.Context) SQLHealthFeatureFlagEvaluation {
		t.Error("recovery must not block routing through the flag evaluator")
		return validSQLHealthFeatureFlag(true)
	}
	target := &sqlHealthTarget{poolHealth: health}
	now := time.Now()
	w := newTestWorker(nil)
	w.completeSQLHealthCheckMode(target, 0, now, []string{ip}, map[string]struct{}{ip: {}}, SQLHealthCheckOutcome{StartedAt: now, Results: []SQLHealthCheckResult{{IP: ip, InRecovery: true}}}, sqlRecoveryPoll, nil)
	require.Empty(t, health.hybridPolicy.routingBanSnapshot())
}

func TestCapturedBansDoNotReviveAnotherCredentialsCachedPrimary(t *testing.T) {
	const a, b = "10.0.0.1", "10.0.0.2"
	ips := []string{a, b}
	base := time.Now().Add(-time.Minute)
	at := func(n int) time.Time { return base.Add(time.Duration(n) * time.Second) }
	health := newTestPoolHealth(a, b)
	health.sqlHealthState = NewHealthState()
	health.sqlHealthState.Track(ips)
	first, second := &sqlHealthTarget{poolHealth: health}, &sqlHealthTarget{poolHealth: health}
	result := func(ip string, start int, standby bool, err error) SQLHealthCheckResult {
		return SQLHealthCheckResult{IP: ip, StartedAt: at(start), CompletedAt: at(start + 1), InRecovery: standby, Err: err}
	}
	health.recordSQLPollEvidenceLocked(first, at(0), at(1), ips, SQLHealthCheckOutcome{
		StartedAt: at(0), Results: []SQLHealthCheckResult{result(a, 0, false, nil)},
	}, sqlCompletePoll, nil)
	// This credential skips banned A; the old role remains only in ban evidence.
	health.recordSQLPollEvidenceLocked(first, at(20), at(21), ips, SQLHealthCheckOutcome{
		StartedAt: at(20), Results: []SQLHealthCheckResult{result(b, 20, true, nil)},
	}, sqlRoutingPoll, []string{a})
	stored := health.sqlRoutingLatest[first]
	require.Equal(t, []string{a}, stored.BannedIPs)
	require.Len(t, stored.Results, 1)
	// Another credential supplies fresh standby evidence, allowing A's global ban to clear.
	health.recordSQLPollEvidenceLocked(second, at(21), at(22), ips, SQLHealthCheckOutcome{
		StartedAt: at(21), Results: []SQLHealthCheckResult{result(a, 21, true, nil), result(b, 21, true, nil)},
	}, sqlCompletePoll, nil)
	// Its next timeout replaces that standby. The first credential's old primary stays excluded.
	health.recordSQLPollEvidenceLocked(second, at(23), at(24), ips, SQLHealthCheckOutcome{
		StartedAt: at(23), Results: []SQLHealthCheckResult{result(a, 23, false, context.DeadlineExceeded), result(b, 23, true, nil)},
	}, sqlCompletePoll, nil)
	var eligible []SQLHealthCheckOutcome
	for _, snapshot := range health.sqlRoutingLatest {
		eligible = append(eligible, snapshot.routingOutcome(ips, nil))
	}
	raw := health.sqlBanOutcomeLocked(ips)
	routing := aggregateSQLHealthCheckOutcomes(eligible).Outcome
	require.Contains(t, raw.PrimaryIPs, a, "ban evidence must remain separate from routing")
	require.NotContains(t, routing.PrimaryIPs, a)
	policy := newHybridHealthPolicy(true)
	policy.patroniHealth = map[string]bool{a: false, b: true}
	policy.patroniRecoveryAt = at(10)
	policy.patroniLeaderChangedAt = at(10)
	decision := policy.observeSQLRoundWithRoutingEvidence(ips, raw, &routing, SQLHealthResultsSnapshot{}, at(30))
	require.False(t, decision.health[a])
	require.True(t, decision.health[b], "the timeout must use Patroni rather than revive cached A")
	require.Equal(t, SQLRoutingResultCachedFallback, decision.routingResult)
	// This credential's own next probe replaces the cached role, even when it times out.
	health.recordSQLPollEvidenceLocked(first, at(31), at(32), ips, SQLHealthCheckOutcome{
		StartedAt: at(31), Results: []SQLHealthCheckResult{result(a, 31, false, context.DeadlineExceeded), result(b, 31, true, nil)},
	}, sqlCompletePoll, nil)
	require.Empty(t, health.sqlRoutingLatest[first].BannedIPs)
	require.Len(t, health.sqlRoutingLatest[first].routingOutcome(ips, nil).Results, 2)
	// Captured exclusions must be owned copies.
	snapshotCopy := cloneSQLHealthResultsSnapshot(stored)
	snapshotCopy.BannedIPs[0] = b
	require.Equal(t, []string{a}, stored.BannedIPs)
}

func TestRecoveryCannotChangeRoutingEvidence(t *testing.T) {
	for _, recoveryArrivesLast := range []bool{false, true} {
		name := "recovery_arrives_first"
		if recoveryArrivesLast {
			name = "recovery_arrives_last"
		}
		t.Run(name, func(t *testing.T) {
			const a, b = "10.0.0.1", "10.0.0.2"
			ips := []string{a, b}
			retained := map[string]struct{}{a: {}, b: {}}
			base := time.Now().Add(-time.Minute)
			at := func(n int) time.Time { return base.Add(time.Duration(n) * time.Second) }
			health := newTestPoolHealth(a, b)
			health.sqlHealthState = NewHealthState()
			health.sqlHealthState.Track(ips)
			health.hybridPolicy = newHybridHealthPolicy(true)
			health.hybridPolicy.patroniHealth = map[string]bool{a: false, b: true}
			target := &sqlHealthTarget{poolHealth: health}
			w := newTestWorker(nil)
			recovery := SQLHealthCheckOutcome{StartedAt: at(1), Results: []SQLHealthCheckResult{
				{IP: a, StartedAt: at(1), CompletedAt: at(5)},
			}}
			routing := SQLHealthCheckOutcome{StartedAt: at(3), Results: []SQLHealthCheckResult{
				{IP: a, StartedAt: at(3), CompletedAt: at(4), InRecovery: true},
				{IP: b, StartedAt: at(3), CompletedAt: at(4)},
			}}
			completeRecovery := func() {
				w.completeSQLHealthCheckMode(target, 0, at(1), ips, retained, recovery, sqlRecoveryPoll, []string{a})
			}
			if !recoveryArrivesLast {
				completeRecovery()
				require.Empty(t, health.sqlRoutingLatest, "recovery must not create a routing snapshot")
			}
			w.completeSQLHealthCheckMode(target, 0, at(3), ips, retained, routing, sqlRoutingPoll, nil)
			if recoveryArrivesLast {
				completeRecovery()
			}
			stored := health.sqlRoutingLatest[target]
			require.Equal(t, routing.Results, stored.Results, "recovery must not add or replace routing roles")
			require.Equal(t, at(3), stored.StartedAt)
			require.True(t, health.IsHealthy(b))
			require.False(t, health.IsHealthy(a))

			// The delayed raw comparison still sees the original recovery role,
			// without changing routing or its evidence.
			var raw SQLPatroniHealthSnapshot
			w.hooks.SQLPatroniCompared = func(snapshot SQLPatroniHealthSnapshot, _ []string) { raw = snapshot }
			originalPoll := SQLHealthCheckOutcome{StartedAt: at(1), Results: []SQLHealthCheckResult{
				recovery.Results[0], {IP: b, StartedAt: at(1), CompletedAt: at(2)},
			}}
			require.True(t, w.recordSQLCompletePoll(target, 0, at(1), at(5), ips, originalPoll))
			require.True(t, raw.SQLHealth[a])
			require.True(t, raw.SQLHealth[b])
			require.Equal(t, stored, health.sqlRoutingLatest[target])
			require.True(t, health.IsHealthy(b))

			// A later normal timeout replaces the old standby answer; the
			// recovery primary cannot reappear or create a synthetic conflict.
			var iterations []SQLIteration
			w.sqlHooks.Iteration = func(i SQLIteration, _ []string) { iterations = append(iterations, i) }
			w.completeSQLHealthCheck(target, 0, at(6), ips, retained, SQLHealthCheckOutcome{StartedAt: at(6), Results: []SQLHealthCheckResult{
				{IP: a, StartedAt: at(6), CompletedAt: at(7), Err: context.DeadlineExceeded},
				{IP: b, StartedAt: at(6), CompletedAt: at(7)},
			}})
			require.Len(t, iterations, 1)
			require.Equal(t, SQLHealthFallbackTimeout, iterations[0].FallbackReason)
			require.Equal(t, SQLRoutingResultCachedFallback, iterations[0].RoutingResult)
			require.True(t, health.IsHealthy(b))
			require.False(t, health.IsHealthy(a))
		})
	}
}

func TestRecoveryDoesNotRefreshRoutingTimestamp(t *testing.T) {
	const a, b = "10.0.0.1", "10.0.0.2"
	ips := []string{a, b}
	base := time.Now().Add(-time.Minute)
	at := func(n int) time.Time { return base.Add(time.Duration(n) * time.Second) }
	health := newTestPoolHealth(a, b)
	health.sqlHealthState = NewHealthState()
	health.sqlHealthState.Track(ips)
	target := &sqlHealthTarget{poolHealth: health}
	health.recordSQLPollEvidenceLocked(target, at(5), at(6), ips, SQLHealthCheckOutcome{
		StartedAt: at(5), Results: []SQLHealthCheckResult{{IP: b, StartedAt: at(5), CompletedAt: at(6)}},
	}, sqlRoutingPoll, []string{a})
	// Fresh recovery of A cannot make B's older routing observation fresh.
	health.recordSQLPollEvidenceLocked(target, at(20), at(25), ips, SQLHealthCheckOutcome{
		StartedAt: at(20), Results: []SQLHealthCheckResult{{IP: a, StartedAt: at(20), CompletedAt: at(25), InRecovery: true}},
	}, sqlRecoveryPoll, []string{a})
	stored := health.sqlRoutingLatest[target]
	require.Equal(t, at(5), stored.StartedAt)
	require.Len(t, stored.Results, 1)
	routing := aggregateSQLHealthCheckOutcomes([]SQLHealthCheckOutcome{stored.routingOutcome(ips, nil)}).Outcome
	policy := newHybridHealthPolicy(true)
	policy.patroniRecoveryAt = at(10)
	decision := policy.observeSQLRoundWithRoutingEvidence(ips, routing, &routing, SQLHealthResultsSnapshot{}, at(30))
	require.Equal(t, SQLRoutingResultPatroniRecovery, decision.routingResult)
	require.False(t, decision.publish)
}

func TestRoutingFreshnessIgnoresOnlyEmptyCredentialOutcomes(t *testing.T) {
	const a, b, c = "10.0.0.1", "10.0.0.2", "10.0.0.3"
	for _, keepTimeout := range []bool{false, true} {
		name := "empty_after_eviction"
		if keepTimeout {
			name = "nonempty_timeout_still_checks_freshness"
		}
		t.Run(name, func(t *testing.T) {
			base := time.Now().Add(-time.Minute)
			at := func(n int) time.Time { return base.Add(time.Duration(n) * time.Second) }
			health := newTestPoolHealth(a, b, c)
			health.sqlHealthState = NewHealthState()
			health.sqlHealthState.Track([]string{a, b, c})
			health.hybridPolicy = newHybridHealthPolicy(true)
			old, fresh := &sqlHealthTarget{poolHealth: health}, &sqlHealthTarget{poolHealth: health}
			results := []SQLHealthCheckResult{{IP: a, StartedAt: at(1), CompletedAt: at(2)}}
			banned := []string{b, c}
			if keepTimeout {
				results = append(results, SQLHealthCheckResult{IP: b, Err: context.DeadlineExceeded})
				banned = []string{c}
			}
			health.recordSQLPollEvidenceLocked(old, at(1), at(2), []string{a, b, c}, SQLHealthCheckOutcome{StartedAt: at(1), Results: results}, sqlRoutingPoll, banned)

			// Last-known-healthy protection survives five DNS misses. Only after
			// another IP is confirmed healthy can discovery evict the old leader.
			health.sqlHealthState.RecordHealthAt(at(1), map[string]bool{a: true})
			for range 5 {
				require.Contains(t, health.refreshSQLResolved(false, []string{b, c}, 5), a)
			}
			health.sqlHealthState.RecordHealthAt(at(2), map[string]bool{b: true})
			require.NotContains(t, health.refreshSQLResolved(false, []string{b, c}, 5), a)
			if !keepTimeout {
				require.Empty(t, health.sqlRoutingLatest[old].Results)
			}
			require.Equal(t, at(1), health.sqlRoutingLatest[old].StartedAt)

			w := newTestWorker(nil)
			w.applyPatroniHealth(health, map[string]bool{b: true, c: false}, nil, []string{b, c}, at(3))
			health.hybridPolicy.patroniRecoveryAt = at(3)
			w.completeSQLHealthCheck(fresh, 0, at(4), []string{b, c}, map[string]struct{}{b: {}, c: {}}, SQLHealthCheckOutcome{
				StartedAt: at(4), Results: []SQLHealthCheckResult{
					{IP: b, InRecovery: true, StartedAt: at(4), CompletedAt: at(5)},
					{IP: c, StartedAt: at(4), CompletedAt: at(5)},
				},
			})
			require.Equal(t, !keepTimeout, health.sqlRoutingActive)
			require.Equal(t, !keepTimeout, health.IsHealthy(c))
			require.Equal(t, keepTimeout, health.IsHealthy(b))
		})
	}
}

func TestOldRecoveryCannotEraseShutdownEvidence(t *testing.T) {
	const ip = "10.0.0.1"
	for _, shutdownScheduled := range []int{1, 3} {
		name := "probe_started_before_shutdown"
		if shutdownScheduled == 3 {
			name = "older_poll"
		}
		t.Run(name, func(t *testing.T) {
			base := time.Now().Add(-time.Minute)
			at := func(n int) time.Time { return base.Add(time.Duration(n) * time.Second) }
			health := newTestPoolHealth(ip)
			health.sqlHealthState = NewHealthState()
			health.sqlHealthState.Track([]string{ip})
			target := &sqlHealthTarget{poolHealth: health}
			policy := newHybridHealthPolicy(true)
			policy.routingBannedIPs[ip] = sqlRoutingBan{bannedAt: at(5)}
			shutdown := SQLHealthCheckOutcome{Results: []SQLHealthCheckResult{{IP: ip, Err: &pgconn.PgError{Code: "57P01"}}}}
			health.recordSQLPollEvidenceLocked(target, at(shutdownScheduled), at(5), []string{ip}, shutdown, sqlRecoveryPoll, nil)
			// Recovery was scheduled at 2, before shutdown was observed at 5.
			success := SQLHealthCheckOutcome{Results: []SQLHealthCheckResult{{IP: ip, InRecovery: true}}}
			health.recordSQLPollEvidenceLocked(target, at(2), at(6), []string{ip}, success, sqlRecoveryPoll, nil)
			fresh := SQLHealthResultsSnapshot{ScheduledAt: at(2), ObservedAt: at(6), Results: success.Results}
			decision := policy.observeSQLRecovery([]string{ip}, health.sqlBanOutcomeLocked([]string{ip}), fresh)
			require.Contains(t, decision.routingBannedIPs, ip)
			require.True(t, isPostgresShutdownError(health.sqlBanLatest[target][ip].result.Err))

			// A new recovery scheduled after shutdown can replace the evidence
			// and clear the ban without supplying a routing role.
			health.recordSQLPollEvidenceLocked(target, at(7), at(8), []string{ip}, success, sqlRecoveryPoll, nil)
			fresh.ScheduledAt, fresh.ObservedAt = at(7), at(8)
			decision = policy.observeSQLRecovery([]string{ip}, health.sqlBanOutcomeLocked([]string{ip}), fresh)
			require.NotContains(t, decision.routingBannedIPs, ip)
			require.Empty(t, health.sqlRoutingLatest)
		})
	}
}
