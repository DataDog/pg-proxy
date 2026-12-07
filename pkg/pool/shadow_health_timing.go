// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import "time"

// LeaderDetectionComparison pairs SQL and Patroni observations while routing is disabled.
// Valid downtime durations share the first conclusive SQL no-primary observation.
type LeaderDetectionComparison struct {
	NewLeaderIP              string
	SQLRoutingEnabled        bool
	SQLDowntime              time.Duration
	PatroniDowntime          time.Duration
	DowntimeReductionPercent float64
	HasDowntimeComparison    bool
}

func (p *hybridHealthPolicy) observeShadowLeaderLocked(side leaderTimingSource, health map[string]bool, observedAt time.Time) *LeaderDetectionComparison {
	var startedAt time.Time
	if side == candidateLeaderSource {
		leaders := healthyIPs(health)
		switch len(leaders) {
		case 0:
			if p.shadowDowntimeStartedAt.IsZero() && len(p.shadowTiming.candidate.lastNonempty) > 0 {
				p.shadowDowntimeStartedAt = observedAt
			}
		case 1:
			if !p.shadowTiming.candidate.lastNonempty[leaders[0]] {
				startedAt = p.shadowDowntimeStartedAt
			}
			p.shadowDowntimeStartedAt = time.Time{}
		default:
			p.shadowDowntimeStartedAt = time.Time{}
		}
	}
	pairs := p.shadowTiming.observe(side, health, observedAt, startedAt, oneHealthyLeader)
	if len(pairs) == 0 {
		return nil
	}
	pair := pairs[0]
	comparison := &LeaderDetectionComparison{NewLeaderIP: pair.ip}
	startedAt = pair.candidateData
	if startedAt.IsZero() {
		return comparison
	}
	sqlDowntime, patroniDowntime := pair.candidateAt.Sub(startedAt), pair.patroniAt.Sub(startedAt)
	if sqlDowntime < 0 || patroniDowntime <= 0 {
		return comparison
	}
	comparison.SQLDowntime, comparison.PatroniDowntime = sqlDowntime, patroniDowntime
	comparison.DowntimeReductionPercent = float64(patroniDowntime-sqlDowntime) / float64(patroniDowntime) * 100
	comparison.HasDowntimeComparison = true
	return comparison
}
