// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestShadowDowntimeReportsBothObservationOrders(t *testing.T) {
	for _, patroniFirst := range []bool{false, true} {
		name := "SQL first"
		if patroniFirst {
			name = "Patroni first"
		}
		t.Run(name, func(t *testing.T) {
			p := newHybridHealthPolicy(false)
			at := time.Now()
			ips := []string{"A", "B"}
			var comparisons []LeaderDetectionComparison
			w := &HealthWorker{sqlHooks: SQLHealthWorkerHooks{
				LeaderDetectionCompared: func(comparison LeaderDetectionComparison, tags []string) {
					// Hooks must be callable without holding the policy lock.
					assert.False(t, p.isRoutingEnabled())
					assert.Contains(t, tags, "sql_health_routing_enabled:false")
					comparisons = append(comparisons, comparison)
				},
				LeaderRoutingCompared: func(LeaderRoutingComparison, []string) {
					t.Fatal("shadow observations must not produce hybrid routing samples")
				},
			}}
			report := func(decision hybridRoutingDecision) {
				w.reportHybridDecision(&PoolHealth{}, decision, true)
			}
			report(p.observePatroni(map[string]bool{"A": true}, at))
			report(p.observeSQL(ips, SQLHealthCheckOutcome{PrimaryIPs: []string{"A"}}, at))
			report(p.observeSQL(ips, SQLHealthCheckOutcome{}, at.Add(time.Second)))
			report(p.observeSQL(ips, SQLHealthCheckOutcome{}, at.Add(1500*time.Millisecond)))
			if patroniFirst {
				report(p.observePatroni(map[string]bool{"B": true}, at.Add(2*time.Second)))
				report(p.observeSQL(ips, SQLHealthCheckOutcome{PrimaryIPs: []string{"B"}}, at.Add(4*time.Second)))
			} else {
				report(p.observeSQL(ips, SQLHealthCheckOutcome{PrimaryIPs: []string{"B"}}, at.Add(2*time.Second)))
				report(p.observePatroni(map[string]bool{"B": true}, at.Add(5*time.Second)))
			}
			report(p.observeSQL(ips, SQLHealthCheckOutcome{PrimaryIPs: []string{"B"}}, at.Add(6*time.Second)))
			require.Len(t, comparisons, 1)
			comparison := comparisons[0]
			require.True(t, comparison.HasDowntimeComparison)
			assert.Equal(t, "B", comparison.NewLeaderIP)
			assert.False(t, comparison.SQLRoutingEnabled)
			if patroniFirst {
				assert.Equal(t, 3*time.Second, comparison.SQLDowntime)
				assert.Equal(t, time.Second, comparison.PatroniDowntime)
				assert.Equal(t, float64(-200), comparison.DowntimeReductionPercent)
			} else {
				assert.Equal(t, time.Second, comparison.SQLDowntime)
				assert.Equal(t, 4*time.Second, comparison.PatroniDowntime)
				assert.Equal(t, float64(75), comparison.DowntimeReductionPercent)
			}
			assert.Equal(t, map[string]bool{"B": true}, p.patroniSnapshot())
		})
	}
}

func TestShadowDowntimeRejectsInvalidWindows(t *testing.T) {
	for _, intermediate := range []string{"no outage", "timeout", "same leader recovery", "mode transition"} {
		t.Run(intermediate, func(t *testing.T) {
			p := newHybridHealthPolicy(false)
			at := time.Now()
			ips := []string{"A", "B"}
			p.observePatroni(map[string]bool{"A": true}, at)
			p.observeSQL(ips, SQLHealthCheckOutcome{PrimaryIPs: []string{"A"}}, at)
			switch intermediate {
			case "timeout":
				p.observeSQL(ips, SQLHealthCheckOutcome{Results: []SQLHealthCheckResult{{IP: "A", Err: context.DeadlineExceeded}}}, at.Add(time.Second))
			case "same leader recovery":
				p.observeSQL(ips, SQLHealthCheckOutcome{}, at.Add(time.Second))
				p.observeSQL(ips, SQLHealthCheckOutcome{PrimaryIPs: []string{"A"}}, at.Add(2*time.Second))
			case "mode transition":
				p.observeSQL(ips, SQLHealthCheckOutcome{}, at.Add(time.Second))
				p.setRoutingEnabled(true)
				p.setRoutingEnabled(false)
				p.observePatroni(map[string]bool{"A": true}, at.Add(2*time.Second))
				p.observeSQL(ips, SQLHealthCheckOutcome{PrimaryIPs: []string{"A"}}, at.Add(2*time.Second))
			}
			p.observeSQL(ips, SQLHealthCheckOutcome{PrimaryIPs: []string{"B"}}, at.Add(3*time.Second))
			comparison := p.observePatroni(map[string]bool{"B": true}, at.Add(4*time.Second)).leaderDetection
			require.NotNil(t, comparison)
			assert.False(t, comparison.HasDowntimeComparison)
		})
	}
}
