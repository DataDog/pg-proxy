// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"maps"
	"slices"
	"time"
)

type sqlPollMode uint8

const (
	sqlCompletePoll sqlPollMode = iota
	sqlRoutingPoll
	sqlRecoveryPoll
)

// routingBanSnapshot is used only to partition work; completion revalidates eligibility.
func (p *hybridHealthPolicy) routingBanSnapshot() map[string]time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.routingEnabled {
		return nil
	}
	return p.routingBannedIPs.bannedSnapshot()
}

func (p *hybridHealthPolicy) routingBanStateSnapshot() sqlRoutingBanlist {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.routingEnabled {
		return nil
	}
	return maps.Clone(p.routingBannedIPs)
}

// observeSQLRecovery changes per-IP eligibility without selecting a replacement route.
// The next routing poll must cover every IP that has become eligible again.
func (p *hybridHealthPolicy) observeSQLRecovery(ips []string, outcome SQLHealthCheckOutcome, fresh SQLHealthResultsSnapshot) hybridRoutingDecision {
	p.mu.Lock()
	defer p.mu.Unlock()
	decision := hybridRoutingDecision{routingEnabled: p.routingEnabled, routingResult: p.publishedRoutingResult}
	decision.routingBanChanges = p.routingBannedIPs.update(ips, outcome, fresh)
	decision.routingBannedIPs = p.routingBannedIPs.bannedSnapshot()
	return decision
}

// sqlBanEvidence keeps one credential's latest observation of one IP. It is
// used only for ban eligibility, never for choosing a routing role.
type sqlBanEvidence struct {
	result      SQLHealthCheckResult
	scheduledAt time.Time
	observedAt  time.Time
}

// Apply the recovery boundary to all incoming evidence, including shutdowns,
// so late results cannot re-ban an IP even after a timeout replaces its success.
func (s *PoolHealth) filterOldSQLResultsLocked(target *sqlHealthTarget, outcome SQLHealthCheckOutcome) SQLHealthCheckOutcome {
	var bans sqlRoutingBanlist
	if policy, _ := s.routingPolicy(); policy != nil {
		bans = policy.routingBanStateSnapshot()
	}
	outcome.Results = slices.DeleteFunc(slices.Clone(outcome.Results), func(result SQLHealthCheckResult) bool {
		startedAt := result.StartedAt
		if startedAt.IsZero() {
			startedAt = outcome.StartedAt
		}
		if unbannedAt := bans[result.IP].unbannedAt; !unbannedAt.IsZero() && !startedAt.After(unbannedAt) {
			return true
		}
		previous := s.sqlBanLatest[target][result.IP].result
		return isPostgresShutdownError(result.Err) && previous.Err == nil &&
			result.hasProbeInterval() && previous.hasProbeInterval() &&
			previous.StartedAt.After(result.CompletedAt)
	})
	return outcome
}

// recordSQLPollEvidenceLocked records ban evidence from either kind of probe,
// but replaces routing snapshots only with complete eligible-IP polls.
// sqlComparisonMu is held by the caller.
func (s *PoolHealth) recordSQLPollEvidenceLocked(target *sqlHealthTarget, scheduledAt, observedAt time.Time, candidateIPs []string, outcome SQLHealthCheckOutcome, mode sqlPollMode, bannedIPs []string) *sqlHealthComparisonSnapshot {
	retained := make(map[string]struct{})
	for _, ip := range s.sqlHealthState.Snapshot().Resolved {
		retained[ip] = struct{}{}
	}
	results := slices.DeleteFunc(slices.Clone(outcome.Results), func(result SQLHealthCheckResult) bool {
		_, ok := retained[result.IP]
		return !ok
	})
	if s.sqlBanLatest == nil {
		s.sqlBanLatest = make(map[*sqlHealthTarget]map[string]sqlBanEvidence)
	}
	if s.sqlBanLatest[target] == nil {
		s.sqlBanLatest[target] = make(map[string]sqlBanEvidence)
	}
	for _, result := range results {
		previous, exists := s.sqlBanLatest[target][result.IP]
		if exists && !isPostgresShutdownError(result.Err) {
			// An older recovery completion cannot replace a newer poll or
			// erase shutdown evidence observed while that recovery was running.
			if scheduledAt.Before(previous.scheduledAt) ||
				isPostgresShutdownError(previous.result.Err) && !scheduledAt.After(previous.observedAt) {
				continue
			}
		}
		s.sqlBanLatest[target][result.IP] = sqlBanEvidence{result: result, scheduledAt: scheduledAt, observedAt: observedAt}
	}

	if mode != sqlRecoveryPoll {
		retainedCandidates := slices.DeleteFunc(slices.Clone(candidateIPs), func(ip string) bool {
			_, exists := retained[ip]
			return !exists
		})
		if s.sqlRoutingLatest == nil {
			s.sqlRoutingLatest = make(map[*sqlHealthTarget]SQLHealthResultsSnapshot)
		}
		// Flag evaluation can let a tick probe after a later-scheduled tick.
		if previous := s.sqlRoutingLatest[target]; !outcome.StartedAt.Before(previous.StartedAt) {
			s.sqlRoutingLatest[target] = SQLHealthResultsSnapshot{
				StartedAt: outcome.StartedAt, ScheduledAt: scheduledAt, ObservedAt: observedAt,
				CandidateIPs: retainedCandidates,
				BannedIPs:    slices.Clone(bannedIPs), Tags: slices.Clone(target.tags),
				Results: results,
			}
		}
	}
	snapshot := buildSQLHealthComparisonSnapshot(retained, s.sqlRoutingLatest)
	return &snapshot
}

// sqlBanOutcomeLocked includes cached shutdowns from every credential, including
// IPs omitted by routing polls. Recovery replaces only its own ban evidence.
func (s *PoolHealth) sqlBanOutcomeLocked(retained []string) SQLHealthCheckOutcome {
	var results []SQLHealthCheckResult
	for _, byIP := range s.sqlBanLatest {
		for ip, evidence := range byIP {
			if slices.Contains(retained, ip) {
				results = append(results, evidence.result)
			}
		}
	}
	return aggregateSQLHealthCheckResults(results).Outcome
}

// Captured bans and recovery boundaries prevent an unban from reviving old roles.
// Only normal probes can provide post-recovery routing coverage.
func (s SQLHealthResultsSnapshot) routingOutcome(retained []string, bans sqlRoutingBanlist) SQLHealthCheckOutcome {
	outcome := SQLHealthCheckOutcome{StartedAt: s.StartedAt}
	for _, result := range s.Results {
		if !slices.Contains(retained, result.IP) || slices.Contains(s.BannedIPs, result.IP) {
			continue
		}
		if result.StartedAt.IsZero() {
			result.StartedAt = s.StartedAt
		}
		if unbannedAt := bans[result.IP].unbannedAt; !unbannedAt.IsZero() && !result.StartedAt.After(unbannedAt) {
			continue
		}
		outcome.Results = append(outcome.Results, result)
	}
	return outcome
}

// recordSQLCompletePoll reports raw evidence only. Routing has already consumed the eligible
// results and recovery transitions separately; replaying this whole poll could roll it back.
func (w *HealthWorker) recordSQLCompletePoll(target *sqlHealthTarget, generation uint64, scheduledAt, observedAt time.Time, ips []string, outcome SQLHealthCheckOutcome) bool {
	s := target.poolHealth
	s.sqlComparisonMu.Lock()
	if !target.acceptsSQLRoundLocked(generation) || s.sqlComparisonLatest[target].ScheduledAt.After(scheduledAt) {
		s.sqlComparisonMu.Unlock()
		return false
	}
	snapshot := s.recordSQLComparisonPollLocked(w.hooks.SQLPotentialCompared != nil, target, generation, scheduledAt, observedAt, ips, outcome)
	s.sqlComparisonMu.Unlock()
	w.reportSQLPatroniComparison(s, snapshot)
	if snapshot != nil {
		w.reportSQLPotential(s, snapshot.potentialComparisons)
	}
	return snapshot != nil
}
