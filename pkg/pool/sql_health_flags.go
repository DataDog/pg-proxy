// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"sync"
	"time"
)

type sqlFlagReader struct {
	evaluate func(context.Context) SQLHealthFeatureFlagEvaluation
}

func newSQLFlagReader(evaluate func(context.Context) SQLHealthFeatureFlagEvaluation) *sqlFlagReader {
	if evaluate == nil {
		return nil
	}
	return &sqlFlagReader{evaluate: evaluate}
}

func (w *HealthWorker) runSQLFlagChecks() {
	interval := w.sqlInterval
	if interval <= 0 {
		interval = w.interval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		for _, group := range w.sqlHealthGroups() {
			w.refreshSQLFlags(group, true)
		}
		<-ticker.C
	}
}

func (w *HealthWorker) refreshSQLFlags(group sqlHealthGroup, background bool) {
	w.refreshRoutingFlag(group.poolHealth, background)
	for _, target := range group.targets {
		reader := target.checksFlag
		if reader == nil || !target.checksFlagReadMu.TryLock() {
			continue
		}
		w.readSQLFlag(group.poolHealth, reader, &target.checksFlagReadMu, background, func(evaluation SQLHealthFeatureFlagEvaluation) hybridRoutingDecision {
			return group.poolHealth.applySQLChecksFlag(target, evaluation)
		})
	}
}

func (w *HealthWorker) refreshRoutingFlag(s *PoolHealth, background bool) {
	if !s.routingFlagReadMu.TryLock() {
		return
	}
	s.routingMu.Lock()
	reader := s.routingFlag
	s.routingMu.Unlock()
	if reader == nil {
		s.routingFlagReadMu.Unlock()
		return
	}
	w.readSQLFlag(s, reader, &s.routingFlagReadMu, background, func(evaluation SQLHealthFeatureFlagEvaluation) hybridRoutingDecision {
		s.routingMu.Lock()
		defer s.routingMu.Unlock()
		if s.routingFlag != reader || !evaluation.Valid {
			return hybridRoutingDecision{}
		}
		s.routingRequested = evaluation.Enabled
		return s.reconcileSQLRoutingModeLocked()
	})
}

// readSQLFlag takes ownership of the caller's read lock until the result is applied.
func (w *HealthWorker) readSQLFlag(s *PoolHealth, reader *sqlFlagReader, readMu *sync.Mutex, background bool, apply func(SQLHealthFeatureFlagEvaluation) hybridRoutingDecision) {
	read := func() {
		decision := func() hybridRoutingDecision {
			defer readMu.Unlock()
			return apply(reader.evaluate(context.Background()))
		}()
		if len(decision.routingBanChanges) > 0 {
			w.reportHybridDecision(s, decision, false)
		}
	}
	if background {
		go read()
	} else {
		read()
	}
}

func (s *PoolHealth) applySQLChecksFlag(target *sqlHealthTarget, evaluation SQLHealthFeatureFlagEvaluation) hybridRoutingDecision {
	s.sqlMu.RLock()
	defer s.sqlMu.RUnlock()
	s.sqlComparisonMu.Lock()
	defer s.sqlComparisonMu.Unlock()
	if target.sqlComparisonRetired {
		return hybridRoutingDecision{}
	}

	target.checksFlagEvaluated = true
	target.sqlProbeEnabled = evaluation.Enabled
	if !evaluation.Valid {
		return hybridRoutingDecision{}
	}
	s.routingMu.Lock()
	defer s.routingMu.Unlock()
	changed := target.sqlChecksEnabled != evaluation.Enabled || target.sqlChecksChangedAt.IsZero()
	target.sqlChecksEnabled = evaluation.Enabled
	if changed {
		target.awaitingSQLAvailability = evaluation.Enabled && !target.sqlChecksChangedAt.IsZero()
		target.sqlChecksChangedAt = time.Now()
	}
	if !evaluation.Enabled {
		target.sqlComparisonGeneration++
		s.resetSQLPotentialTargetLocked(target)
		delete(s.sqlComparisonLatest, target)
		delete(s.sqlRoutingLatest, target)
	}
	if !changed {
		return hybridRoutingDecision{}
	}
	decision := s.reconcileSQLTargetsLocked()
	if !evaluation.Enabled {
		target.publishSQLHealth(SQLHealthObservation{
			ScheduledAt: target.sqlChecksChangedAt,
			ObservedAt:  target.sqlChecksChangedAt,
			Disabled:    true,
		})
	}
	return decision
}
