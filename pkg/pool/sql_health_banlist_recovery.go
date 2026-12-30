// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"slices"
	"sync/atomic"
	"time"
)

// checkSQLHealthWithRecovery lets routing wait only for eligible candidates. Each credential
// has at most one independent recovery poll. Raw comparisons still wait for both halves of
// their original poll, and a late raw completion never publishes an older routing decision.
func (w *HealthWorker) checkSQLHealthWithRecovery(target *sqlHealthTarget, generation, routingGeneration uint64, scheduledAt time.Time, ips []string, resolvedSet map[string]struct{}, waitForRecovery bool) bool {
	policy, _ := target.poolHealth.routingPolicy()
	if policy == nil {
		return false
	}
	bans := policy.routingBanSnapshot()
	var routingIPs, recoveryIPs []string
	for _, ip := range ips {
		if _, banned := bans[ip]; banned {
			recoveryIPs = append(recoveryIPs, ip)
		} else {
			routingIPs = append(routingIPs, ip)
		}
	}
	if len(recoveryIPs) == 0 {
		return false
	}
	target.recoveryMu.Lock()
	startRecovery := !target.recoveryRunning
	if startRecovery {
		target.recoveryRunning = true
	}
	target.recoveryMu.Unlock()

	// Keep the callback without accessing checker lifetime after the probes finish.
	var multiplePrimaries func([]string, []string)
	if startRecovery {
		target.sqlCheckMu.RLock()
		if !target.sqlClosed && target.checker != nil {
			multiplePrimaries = target.checker.hooks.MultiplePrimaries
		}
		target.sqlCheckMu.RUnlock()
	}

	var writable atomic.Bool
	onResult := func(result SQLHealthCheckResult) {
		if !result.HealthyPrimary() || !writable.CompareAndSwap(false, true) {
			return
		}
		target.poolHealth.sqlComparisonMu.Lock()
		valid := target.acceptsSQLRoundLocked(generation)
		target.poolHealth.sqlComparisonMu.Unlock()
		if valid {
			target.markSQLRoundWritable(scheduledAt)
			target.publishSQLHealth(SQLHealthObservation{ScheduledAt: scheduledAt, ObservedAt: time.Now(), Writable: true})
		}
	}
	check := func(candidates []string) (SQLHealthCheckOutcome, time.Time, bool) {
		target.sqlCheckMu.RLock()
		defer target.sqlCheckMu.RUnlock()
		if target.sqlClosed || target.checker == nil || target.connStringForIP == nil {
			return SQLHealthCheckOutcome{}, time.Time{}, false
		}
		target.checker.RetainIPs(ips)
		outcome := target.checker.Check(context.Background(), candidates, target.connStringForIP, target.poolHealth.patroniHealthState.Snapshot().healthStatuses(), target.tags, onResult)
		outcome.routingGeneration = routingGeneration
		return outcome, time.Now(), true
	}
	type completedPoll struct {
		outcome    SQLHealthCheckOutcome
		observedAt time.Time
		ok         bool
	}
	recoveryResults := make(chan completedPoll, 1)
	var recoveryProcessed, routingProcessed, finished chan struct{}
	if startRecovery {
		recoveryProcessed = make(chan struct{})
		routingProcessed = make(chan struct{})
		finished = make(chan struct{})
		go func() {
			defer close(recoveryProcessed)
			outcome, observedAt, ok := check(recoveryIPs)
			// Availability needs the probe results, not completion of routing callbacks.
			recoveryResults <- completedPoll{outcome: outcome, observedAt: observedAt, ok: ok}
			if ok {
				w.completeSQLHealthCheckMode(target, generation, scheduledAt, ips, resolvedSet, outcome, sqlRecoveryPoll, recoveryIPs)
			}
		}()
	}
	routingOutcome, observedAt, ok := check(routingIPs)
	// This tick has no full-poll completion when an older recovery is still busy.
	// Report its incomplete availability rather than retaining an earlier writable result.
	if !startRecovery && ok && !writable.Load() {
		target.poolHealth.sqlComparisonMu.Lock()
		valid := target.acceptsSQLRoundLocked(generation)
		target.poolHealth.sqlComparisonMu.Unlock()
		if valid {
			publishMissedSQLAvailability(target, scheduledAt)
		}
	}
	if startRecovery {
		finish := func() {
			defer close(finished)
			defer func() { target.recoveryMu.Lock(); target.recoveryRunning = false; target.recoveryMu.Unlock() }()
			recovered := <-recoveryResults
			combined := aggregateSQLHealthCheckOutcomes([]SQLHealthCheckOutcome{routingOutcome, recovered.outcome}).Outcome
			combined.routingGeneration = routingGeneration
			if ok && recovered.ok && !writable.Load() {
				target.poolHealth.sqlComparisonMu.Lock()
				valid := target.acceptsSQLRoundLocked(generation) &&
					!target.poolHealth.sqlComparisonLatest[target].ScheduledAt.After(scheduledAt)
				target.poolHealth.sqlComparisonMu.Unlock()
				if valid {
					target.publishSQLHealth(newSQLHealthObservation(scheduledAt, time.Now(), combined))
				}
			}
			// Comparison reporting and the next recovery still wait for both halves to be applied.
			<-recoveryProcessed
			<-routingProcessed
			// Each half already reports its own multiple primaries. Report the
			// combined anomaly only when it was visible in neither half alone.
			if multiplePrimaries != nil && len(combined.PrimaryIPs) > 1 &&
				len(routingOutcome.PrimaryIPs) < 2 && len(recovered.outcome.PrimaryIPs) < 2 {
				tags := append(slices.Clone(target.tags), "pool_role:primary")
				multiplePrimaries(combined.PrimaryIPs, tags)
			}
			combinedObservedAt := observedAt
			if recovered.observedAt.After(combinedObservedAt) {
				combinedObservedAt = recovered.observedAt
			}
			w.recordSQLCompletePoll(target, generation, scheduledAt, combinedObservedAt, ips, combined)
		}
		go finish()
	}
	if ok {
		w.completeSQLHealthCheckMode(target, generation, scheduledAt, ips, resolvedSet, routingOutcome, sqlRoutingPoll, recoveryIPs)
	}
	if startRecovery {
		close(routingProcessed)
	}
	// Recovery must not keep the credential reserved and make its next routing tick miss.
	target.finishSQLRound(scheduledAt)
	if startRecovery && waitForRecovery {
		<-finished
	}
	return true
}
