// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"crypto/sha256"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrSQLHealthUpdatesUnsupported reports that a health subscription has no SQL checker.
	ErrSQLHealthUpdatesUnsupported = errors.New("pool does not publish SQL health updates")
	// ErrSQLHealthCheckMissed reports that the previous credential SQL round was still running at the
	// next tick.
	ErrSQLHealthCheckMissed = errors.New("SQL health check missed its scheduled interval")
)

// HealthChecker centralizes health probing across pools. Pools targeting the same host and role
// share discovery, probes, and Patroni state. SQL-enabled subscriptions retain independent
// database- and credential-specific targets under that shared host snapshot.
type HealthChecker interface {
	// Subscribe registers host for periodic probing and returns a channel that
	// receives the shared snapshot after each completed health check. The first Subscribe for a new
	// key runs an inline DNS + probe pass before returning, so an initial snapshot is ready for the
	// caller to receive. Each subscriber gets its own channel so every subscriber observes updates.
	// SQL is nil for subscriptions that do not need centralized SQL health checks.
	Subscribe(host string, isReadReplica bool, dbName string, tags []string, sql *SQLHealthConfig) HealthUpdates
	// Unsubscribe drops a subscription. When the last subscriber for a key
	// unsubscribes the entry is removed and the worker stops probing it.
	Unsubscribe(HealthUpdates)
}

// HealthUpdates delivers the latest shared health snapshot for a subscribed
// host. Updates are coalesced while a consumer is still processing the previous
// notification.
type HealthUpdates <-chan *PoolHealth

// SQLHealthConfig enables centralized SQL checks for one health subscription.
type SQLHealthConfig struct {
	ConnStringForIP func(ip string) string
	// ChecksEnabled is evaluated before each SQL poll. When no target has enabled checks,
	// Patroni supplies routing. Invalid evaluations use the callback's last-known value for
	// probing and preserve the last accepted checks state for routing. Nil enables checks.
	ChecksEnabled func(context.Context) SQLHealthFeatureFlagEvaluation
	// RoutingEnabled allows conclusive aggregated SQL snapshots to own client routing. A valid
	// false restores Patroni immediately; a later valid true permits fresh SQL polls to take
	// ownership again. Invalid evaluations preserve the current mode. Nil keeps Patroni authoritative.
	RoutingEnabled func(context.Context) SQLHealthFeatureFlagEvaluation
}

// SQLHealthFeatureFlagEvaluation distinguishes an intentional flag value from an evaluation error.
// Enabled should contain the evaluator's last-known value when Valid is false.
type SQLHealthFeatureFlagEvaluation struct {
	Enabled bool
	Valid   bool
}

// SQLHealthObservation reports a client-facing SQL availability result. A writable observation may
// be published as soon as the first healthy primary responds, before the complete routing snapshot
// finishes. Disabled reports a feature-gated check without classifying it as a database failure.
type SQLHealthObservation struct {
	// ScheduledAt identifies the refresh interval this observation belongs to. Consumers use it
	// to prevent a late completion from an older interval from replacing newer availability state.
	ScheduledAt time.Time
	// ObservedAt is when the SQL result became known. For a missed interval it equals ScheduledAt.
	ObservedAt time.Time
	Writable   bool
	Err        error
	Disabled   bool
}

var errNoSQLHealthCheckResults = errors.New("SQL health check returned no results")

func newSQLHealthObservation(scheduledAt, observedAt time.Time, outcome SQLHealthCheckOutcome) SQLHealthObservation {
	observation := SQLHealthObservation{
		ScheduledAt: scheduledAt,
		ObservedAt:  observedAt,
		Writable:    len(outcome.PrimaryIPs) > 0,
	}
	errs := make([]error, 0, len(outcome.Results))
	for _, result := range outcome.Results {
		if result.Err != nil {
			errs = append(errs, result.Err)
		}
	}
	if len(outcome.Results) == 0 {
		errs = append(errs, errNoSQLHealthCheckResults)
	}
	observation.Err = errors.Join(errs...)
	return observation
}

func sqlHealthObservationScheduledAt(observation SQLHealthObservation) time.Time {
	if !observation.ScheduledAt.IsZero() {
		return observation.ScheduledAt
	}
	// Preserve ordering for callers that construct observations without ScheduledAt.
	return observation.ObservedAt
}

// SQLHealthUpdates is an independent subscription to SQL observations for one PoolHealth.
type SQLHealthUpdates interface {
	Updates() <-chan SQLHealthObservation
	Done() <-chan struct{}
	Close()
}

// HealthProber supplies discovery and health policy. Its methods may run concurrently.
type HealthProber interface {
	Lookup(host string, tags []string) []string
	Probe(ip, host, dbName string, isReadReplica bool, tags []string) (healthy bool, systemID string, err error)
}

// HealthWorkerHooks reports subscription counts and refresh activity.
// Callbacks may run concurrently across hosts. Evicted must not read the snapshot.
type HealthWorkerHooks struct {
	Subscriptions      func(count int, tags []string)
	CheckStarted       func(tags []string)
	CheckFinished      func(elapsed time.Duration, tags []string)
	SQLCheckMissed     func(tags []string)
	SQLPatroniCompared func(SQLPatroniHealthSnapshot, []string)
	// SQLPotentialCompared reports signed snapshot speedup, never a routing decision.
	// It can run concurrently for different hosts and must return promptly.
	SQLPotentialCompared func(SQLPotentialComparison, []string)
	Evicted              func(ip string, tags []string)
}

// SQLHealthResultsSnapshot is one credential target's result set for retained IPs. Errors remain wrapped
// so observability hooks can inspect PostgreSQL SQLSTATEs and errors.Is/errors.As chains.
type SQLHealthResultsSnapshot struct {
	routingGeneration uint64
	// StartedAt is the start of this credential poll. Recovery results never
	// refresh the timestamp or roles in a routing snapshot.
	StartedAt    time.Time
	ScheduledAt  time.Time
	ObservedAt   time.Time
	CandidateIPs []string

	// BannedIPs captures the IPs this routing poll skipped. Unbanning an IP does
	// not fill that missing coverage; the next normal poll must check it.
	// Raw comparison snapshots leave this empty and retain all evidence.
	BannedIPs []string
	Tags      []string
	Results   []SQLHealthCheckResult
}

// SQLPatroniHealthSnapshot exposes retained raw SQL findings alongside the Patroni snapshot used for
// comparison. SQL results may come from different scheduled polls when credentials finish at
// different rates.
type SQLPatroniHealthSnapshot struct {
	// SQLHealth contains only roles on which the latest determinate credential results agree.
	// Retained addresses with only inconclusive results are unknown and absent from this map.
	SQLHealth map[string]bool
	// SQLConflictingIPs lists addresses observed as both primary and standby by current targets.
	SQLConflictingIPs []string
	SQLRetainedIPs    []string
	SQLResults        []SQLHealthResultsSnapshot
	PatroniHealth     map[string]bool
}

// Matches reports whether every conclusive SQL finding agrees with Patroni and both snapshots have
// the same conclusive address membership. Unknown SQL roles are neutral; conflicting roles
// always produce a mismatch.
func (s SQLPatroniHealthSnapshot) Matches() bool {
	return s.MismatchReason() == SQLPatroniMatch
}

// SQLPatroniMismatchReason classifies comparison evidence without inferring its cause.
type SQLPatroniMismatchReason string

const (
	SQLPatroniMatch                SQLPatroniMismatchReason = "none"
	SQLPatroniPrimaryDisagreement  SQLPatroniMismatchReason = "primary_disagreement"
	SQLPatroniMembershipDifference SQLPatroniMismatchReason = "membership_difference"
	SQLPatroniSQLRoleConflict      SQLPatroniMismatchReason = "sql_role_conflict"
)

// MismatchReason preserves Matches' unknown-role handling. Role conflicts take
// precedence over primary disagreements, which take precedence over differences
// consisting only of extra non-primary addresses. A membership difference does
// not establish that DNS is stale or that the difference is transient.
func (s SQLPatroniHealthSnapshot) MismatchReason() SQLPatroniMismatchReason {
	if len(s.SQLConflictingIPs) > 0 {
		return SQLPatroniSQLRoleConflict
	}
	unknownIPs := make(map[string]struct{})
	for _, ip := range s.SQLRetainedIPs {
		if _, known := s.SQLHealth[ip]; !known {
			unknownIPs[ip] = struct{}{}
		}
	}
	reason := SQLPatroniMatch
	for ip, sqlHealthy := range s.SQLHealth {
		patroniHealthy, ok := s.PatroniHealth[ip]
		if ok && patroniHealthy != sqlHealthy || !ok && sqlHealthy {
			return SQLPatroniPrimaryDisagreement
		}
		if !ok {
			reason = SQLPatroniMembershipDifference
		}
	}
	for ip, patroniHealthy := range s.PatroniHealth {
		if _, unknown := unknownIPs[ip]; unknown {
			continue
		}
		if _, ok := s.SQLHealth[ip]; !ok {
			if patroniHealthy {
				return SQLPatroniPrimaryDisagreement
			}
			reason = SQLPatroniMembershipDifference
		}
	}
	return reason
}

type SQLIteration struct {
	RoutingResult  string
	FallbackReason string
	TimeoutType    string
}

type SQLFallback struct {
	Reason           string
	TimeoutType      string
	CachedPatroniAge time.Duration
	HasCachedPatroni bool
	// IndeterminateErrors contains unresolved, eligible probe errors for this decision.
	// These may be cached observations; they are not necessarily new probe completions.
	IndeterminateErrors []SQLHealthCheckResult
}

// SQLHealthWorkerHooks reports hybrid-routing decisions and leader-publication timing.
type SQLHealthWorkerHooks struct {
	Iteration             func(SQLIteration, []string)
	ConclusiveError       func(SQLHealthCheckResult, []string)
	CachedFallback        func(SQLFallback, []string)
	LeaderRoutingCompared func(LeaderRoutingComparison, []string)
	// RoutingBanChanged reports transitions, including during shadow evaluation.
	RoutingBanChanged func(SQLRoutingBanChange, []string)
}

// HealthWorkerConfig supplies the application policy for a shared worker.
type HealthWorkerConfig struct {
	Interval         time.Duration
	SQLInterval      time.Duration
	AbsenceThreshold int
	Prober           HealthProber
	NewSQLChecker    func(context.Context) *SQLHealthChecker
	Hooks            HealthWorkerHooks
	SQLHooks         SQLHealthWorkerHooks
}

// NewHealthWorker constructs a worker without starting periodic refreshes.
// Prober is required. Interval must be positive when Run is used.
func NewHealthWorker(cfg HealthWorkerConfig) *HealthWorker {
	return &HealthWorker{
		interval:         cfg.Interval,
		sqlInterval:      cfg.SQLInterval,
		absenceThreshold: cfg.AbsenceThreshold,
		prober:           cfg.Prober,
		hooks:            cfg.Hooks,
		sqlHooks:         cfg.SQLHooks,
		newSQLChecker:    cfg.NewSQLChecker,
		hosts:            make(map[string]*PoolHealth),
		subscriptions:    make(map[HealthUpdates]*healthSubscription),
	}
}

// HealthWorker shares health checks and snapshots among pools targeting the same host.
type HealthWorker struct {
	interval         time.Duration
	sqlInterval      time.Duration
	prober           HealthProber
	absenceThreshold int
	hooks            HealthWorkerHooks
	sqlHooks         SQLHealthWorkerHooks
	newSQLChecker    func(context.Context) *SQLHealthChecker

	mu            sync.Mutex
	hosts         map[string]*PoolHealth
	subscriptions map[HealthUpdates]*healthSubscription
}

// PoolHealth is a shared snapshot for a subscribed host.
type PoolHealth struct {
	host          string
	isReadReplica bool
	dbName        string
	tags          []string
	patroniTags   []string

	mu sync.RWMutex
	// Keep probing until the last pool unsubscribes.
	refcount    int
	subscribers map[HealthUpdates]chan *PoolHealth
	// ready closes after the first inline health check finishes. Concurrent
	// subscribers wait for it instead of observing an empty snapshot.
	ready              chan struct{}
	state              *HealthState // Client-visible routing, independent of both discovery states.
	patroniHealthState *HealthState

	sqlMu          sync.RWMutex
	sqlHealthState *HealthState
	// sqlScheduleMu serializes DNS discovery and starting each tick's idle credential checks. The
	// checks themselves run after this lock is released.
	sqlScheduleMu sync.Mutex
	// sqlComparisonMu protects target lifecycle generations, complete raw snapshots,
	// eligible-IP routing snapshots, and per-IP ban transitions.
	// Aggregate roles are derived from these results, never cached independently.
	// It also serializes invalidation with retention changes and hybrid policy evaluation.
	// When both are needed, acquire sqlScheduleMu before sqlComparisonMu; DNS lookup itself
	// runs outside sqlComparisonMu so it cannot delay completed polls or invalidation.
	sqlComparisonMu     sync.Mutex
	sqlComparisonLatest map[*sqlHealthTarget]SQLHealthResultsSnapshot
	sqlRoutingLatest    map[*sqlHealthTarget]SQLHealthResultsSnapshot
	// Potential timing is telemetry-only and protected by sqlComparisonMu.
	potentialTiming sqlPotentialTimingState
	// subscriptionTargets associates each pool subscription with its SQL connection string.
	subscriptionTargets map[HealthUpdates]*sqlHealthTarget
	// routingMu protects the policy pointer, routing mode, Patroni cache updates, and publication.
	// Lock order: sqlMu -> sqlComparisonMu -> routingMu; none may cover network probes or hooks.
	routingMu                sync.Mutex
	sqlRoutingActive         bool // Conclusive or retained SQL owns routing; Patroni decisions can recover it.
	awaitingSQLDecision      bool // Patroni remains authoritative during the handoff after enable.
	routingGeneration        uint64
	routingRequested         bool
	sqlChecksDisabled        bool
	routingTargetsAbsent     bool
	routingEvaluationIssued  uint64
	routingEvaluationApplied uint64
	// The policy and evaluation ordering survive target removal; a late evaluation
	// cannot reactivate routing after its last target has retired.
	hybridPolicy     *hybridHealthPolicy
	routingEnabledFn func(context.Context) SQLHealthFeatureFlagEvaluation
}

type healthSubscription struct {
	poolHealth *PoolHealth
	sqlTarget  *sqlHealthTarget
}

type sqlHealthRoundState struct {
	scheduledAt       time.Time
	running           bool
	writablePublished bool
}

type sqlHealthComparisonSnapshot struct {
	potentialComparisons []SQLPotentialComparison
	conflictingIPs       []string
	health               map[string]bool
	retainedIPs          []string
	results              []SQLHealthResultsSnapshot
}

func (s *PoolHealth) disableSQLComparisonTarget(target *sqlHealthTarget) {
	s.sqlComparisonMu.Lock()
	defer s.sqlComparisonMu.Unlock()
	target.sqlComparisonGeneration++
	s.resetSQLPotentialTargetLocked(target)
	delete(s.sqlComparisonLatest, target)
	delete(s.sqlRoutingLatest, target)
}

func (s *PoolHealth) retireSQLComparisonTarget(target *sqlHealthTarget) {
	s.sqlComparisonMu.Lock()
	defer s.sqlComparisonMu.Unlock()
	target.sqlComparisonRetired = true
	s.resetSQLPotentialTargetLocked(target)
	delete(s.sqlComparisonLatest, target)
	delete(s.sqlRoutingLatest, target)
}

func (s *PoolHealth) currentSQLComparisonGeneration(target *sqlHealthTarget) uint64 {
	s.sqlComparisonMu.Lock()
	defer s.sqlComparisonMu.Unlock()
	return target.sqlComparisonGeneration
}

func (s *PoolHealth) beginSQLChecksEvaluation(target *sqlHealthTarget) uint64 {
	s.sqlComparisonMu.Lock()
	defer s.sqlComparisonMu.Unlock()
	target.sqlChecksEvaluationIssued++
	return target.sqlChecksEvaluationIssued
}

// Apply each accepted checks evaluation to host routing before another evaluation can replace it.
func (s *PoolHealth) reserveSQLComparisonPoll(
	target *sqlHealthTarget,
	scheduledAt time.Time,
	evaluation SQLHealthFeatureFlagEvaluation,
	evaluationSequence uint64,
) (sqlHealthCheckPlan, bool, hybridRoutingDecision) {
	s.sqlMu.RLock()
	defer s.sqlMu.RUnlock()
	s.sqlComparisonMu.Lock()
	defer s.sqlComparisonMu.Unlock()
	if target.sqlComparisonRetired || evaluationSequence < target.sqlChecksEvaluationApplied {
		return sqlHealthCheckPlan{}, false, hybridRoutingDecision{}
	}

	s.routingMu.Lock()
	defer s.routingMu.Unlock()
	checksChanged := target.sqlChecksEvaluationApplied == 0
	target.sqlChecksEvaluationApplied = evaluationSequence
	if evaluation.Valid {
		checksChanged = checksChanged || target.sqlChecksEnabled != evaluation.Enabled
		target.sqlChecksEnabled = evaluation.Enabled
		if !evaluation.Enabled {
			target.sqlComparisonGeneration++
			s.resetSQLPotentialTargetLocked(target)
			delete(s.sqlComparisonLatest, target)
			delete(s.sqlRoutingLatest, target)
		}
	}
	var decision hybridRoutingDecision
	if checksChanged {
		decision = s.reconcileSQLTargetsLocked()
	}
	plan := sqlHealthCheckPlan{
		target:            target,
		generation:        target.sqlComparisonGeneration,
		routingGeneration: s.routingGeneration,
		routingAllowed:    target.sqlChecksEnabled,
	}
	return plan, evaluation.Enabled && target.tryStartSQLRound(scheduledAt), decision
}

// refreshSQLResolved makes DNS eviction and timing invalidation indivisible to observations.
// The caller holds sqlScheduleMu; DNS lookup happens before taking sqlComparisonMu so a slow
// lookup cannot delay completed SQL or Patroni observations.
func (s *PoolHealth) refreshSQLResolved(trackPotential bool, resolved []string, absenceThreshold int) []string {
	s.sqlComparisonMu.Lock()
	defer s.sqlComparisonMu.Unlock()
	retained := s.sqlHealthState.RefreshResolved(resolved, absenceThreshold, func(ip string) {
		// Eviction removes cached evidence, rather than only hiding it during aggregation.
		// Keep sibling IPs and their original observation timestamps intact.
		for _, latest := range []map[*sqlHealthTarget]SQLHealthResultsSnapshot{s.sqlComparisonLatest, s.sqlRoutingLatest} {
			for target, snapshot := range latest {
				snapshot.CandidateIPs = slices.DeleteFunc(snapshot.CandidateIPs, func(candidate string) bool { return candidate == ip })
				snapshot.Results = slices.DeleteFunc(snapshot.Results, func(result SQLHealthCheckResult) bool { return result.IP == ip })
				snapshot.BannedIPs = slices.DeleteFunc(snapshot.BannedIPs, func(banned string) bool { return banned == ip })
				latest[target] = snapshot
			}
		}
	})
	if trackPotential && !s.isReadReplica {
		s.potentialTiming.updateRetained(retained, time.Now())
	}
	return retained
}

func (s *PoolHealth) recordSQLComparisonPoll(
	trackPotential bool,
	target *sqlHealthTarget,
	generation uint64,
	scheduledAt time.Time,
	observedAt time.Time,
	candidateIPs []string,
	outcome SQLHealthCheckOutcome,
) *sqlHealthComparisonSnapshot {
	s.sqlComparisonMu.Lock()
	defer s.sqlComparisonMu.Unlock()
	return s.recordSQLComparisonPollLocked(trackPotential, target, generation, scheduledAt, observedAt, candidateIPs, outcome)
}

// recordSQLComparisonPollLocked requires sqlComparisonMu to be held.
func (s *PoolHealth) recordSQLComparisonPollLocked(
	trackPotential bool,
	target *sqlHealthTarget,
	generation uint64,
	scheduledAt time.Time,
	observedAt time.Time,
	candidateIPs []string,
	outcome SQLHealthCheckOutcome,
) *sqlHealthComparisonSnapshot {
	if !target.acceptsSQLRoundLocked(generation) {
		return nil
	}

	retainedIPs := make(map[string]struct{})
	for _, ip := range s.sqlHealthState.Snapshot().Resolved {
		retainedIPs[ip] = struct{}{}
	}

	if s.sqlComparisonLatest == nil {
		s.sqlComparisonLatest = make(map[*sqlHealthTarget]SQLHealthResultsSnapshot)
	}
	// A poll can complete after DNS eviction. Filter owned copies so its callback
	// cannot restore absent IPs or mutate the caller's diagnostic results.
	retainedCandidates := slices.DeleteFunc(slices.Clone(candidateIPs), func(ip string) bool {
		_, retained := retainedIPs[ip]
		return !retained
	})
	retainedResults := slices.DeleteFunc(slices.Clone(outcome.Results), func(result SQLHealthCheckResult) bool {
		_, retained := retainedIPs[result.IP]
		return !retained
	})
	s.sqlComparisonLatest[target] = SQLHealthResultsSnapshot{
		routingGeneration: outcome.routingGeneration,
		StartedAt:         outcome.StartedAt,
		ScheduledAt:       scheduledAt,
		ObservedAt:        observedAt,
		CandidateIPs:      retainedCandidates,
		Tags:              slices.Clone(target.tags),
		Results:           retainedResults,
	}

	snapshot := buildSQLHealthComparisonSnapshot(retainedIPs, s.sqlComparisonLatest)
	if trackPotential && !s.isReadReplica {
		snapshot.potentialComparisons = s.potentialTiming.observeSQLSnapshot(snapshot, observedAt)
	}
	return &snapshot
}

func buildSQLHealthComparisonSnapshot(
	retainedIPs map[string]struct{},
	latest map[*sqlHealthTarget]SQLHealthResultsSnapshot,
) sqlHealthComparisonSnapshot {
	snapshot := sqlHealthComparisonSnapshot{
		retainedIPs: slices.Collect(maps.Keys(retainedIPs)),
		results:     make([]SQLHealthResultsSnapshot, 0, len(latest)),
	}
	slices.Sort(snapshot.retainedIPs)
	var retainedResults []SQLHealthCheckResult
	for _, targetSnapshot := range latest {
		snapshot.results = append(snapshot.results, cloneSQLHealthResultsSnapshot(targetSnapshot))
		for _, result := range targetSnapshot.Results {
			if _, retained := retainedIPs[result.IP]; retained {
				retainedResults = append(retainedResults, result)
			}
		}
	}
	snapshot.health, snapshot.conflictingIPs = aggregateSQLComparisonRoles(retainedResults)
	slices.SortFunc(snapshot.results, func(left, right SQLHealthResultsSnapshot) int {
		if left.ScheduledAt.Before(right.ScheduledAt) {
			return -1
		}
		if left.ScheduledAt.After(right.ScheduledAt) {
			return 1
		}
		if left.ObservedAt.Before(right.ObservedAt) {
			return -1
		}
		if left.ObservedAt.After(right.ObservedAt) {
			return 1
		}
		return 0
	})
	return snapshot
}

// aggregateSQLComparisonRoles applies the same role rules to raw mismatch evidence and
// lifecycle-filtered timing evidence. Unknown roles do not erase a sibling's successful role.
func aggregateSQLComparisonRoles(results []SQLHealthCheckResult) (map[string]bool, []string) {
	health := make(map[string]bool)
	conflicts := make(map[string]struct{})
	for _, result := range filterSupersededSQLRoles(results) {
		if result.Err != nil {
			continue
		}
		role := result.HealthyPrimary()
		if previous, known := health[result.IP]; known && previous != role {
			conflicts[result.IP] = struct{}{}
		}
		health[result.IP] = role
	}
	// Keep conflicts distinct from unknowns and independent of result order.
	var conflictingIPs []string
	for ip := range conflicts {
		delete(health, ip)
		conflictingIPs = append(conflictingIPs, ip)
	}
	slices.Sort(conflictingIPs)
	return health, conflictingIPs
}

func cloneSQLHealthResultsSnapshot(snapshot SQLHealthResultsSnapshot) SQLHealthResultsSnapshot {
	snapshot.CandidateIPs = slices.Clone(snapshot.CandidateIPs)
	snapshot.BannedIPs = slices.Clone(snapshot.BannedIPs)
	snapshot.Tags = slices.Clone(snapshot.Tags)
	snapshot.Results = slices.Clone(snapshot.Results)
	return snapshot
}

// sqlHealthTarget contains the SQL-specific state for one connection string.
type sqlHealthTarget struct {
	poolHealth           *PoolHealth
	connectionStringHash [sha256.Size]byte
	database             string
	tags                 []string
	connStringForIP      func(string) string
	checksEnabled        func(context.Context) SQLHealthFeatureFlagEvaluation
	checker              *SQLHealthChecker
	refcount             int

	// sqlCheckMu guards checker lifetime and sqlClosed. Routing and recovery probes hold
	// read locks so they can run independently. Subscription setup also takes a read
	// lock; pool release and shutdown take the write lock. Probe-pool retention
	// separately protects in-flight IPs.
	sqlCheckMu      sync.RWMutex
	sqlClosed       bool
	recoveryMu      sync.Mutex
	recoveryRunning bool
	// sqlComparisonRetired prevents a check that finishes after its last unsubscribe from restoring
	// the target's raw result in the host-level comparison cache.
	// Both fields are protected by PoolHealth.sqlComparisonMu. Disabling advances the generation
	// so a pre-disable completion is rejected even after re-enable; retirement is permanent.
	sqlComparisonRetired       bool
	sqlComparisonGeneration    uint64
	sqlChecksEnabled           bool // Protected by PoolHealth.sqlComparisonMu.
	sqlChecksEvaluationIssued  uint64
	sqlChecksEvaluationApplied uint64

	// sqlRoundMu protects the active round separately from sqlCheckMu so the scheduler can decide
	// whether a missed tick represents unavailability while a SQL probe is still running.
	sqlRoundMu sync.Mutex
	sqlRound   sqlHealthRoundState

	subscriberMu   sync.RWMutex
	sqlSubscribers map[*sqlHealthUpdates]struct{}
}

// acceptsSQLRoundLocked requires the owning PoolHealth.sqlComparisonMu to be held.
func (t *sqlHealthTarget) acceptsSQLRoundLocked(generation uint64) bool {
	return !t.sqlComparisonRetired && generation == t.sqlComparisonGeneration
}

func (t *sqlHealthTarget) tryStartSQLRound(scheduledAt time.Time) bool {
	t.sqlRoundMu.Lock()
	defer t.sqlRoundMu.Unlock()
	if t.sqlRound.running {
		return false
	}
	t.sqlRound = sqlHealthRoundState{scheduledAt: scheduledAt, running: true}
	return true
}

func (t *sqlHealthTarget) finishSQLRound(scheduledAt time.Time) {
	t.sqlRoundMu.Lock()
	defer t.sqlRoundMu.Unlock()

	if !t.sqlRound.running || !t.sqlRound.scheduledAt.Equal(scheduledAt) {
		return
	}
	t.sqlRound = sqlHealthRoundState{}
}

func (t *sqlHealthTarget) markSQLRoundWritable(scheduledAt time.Time) bool {
	t.sqlRoundMu.Lock()
	defer t.sqlRoundMu.Unlock()

	if !t.sqlRound.running ||
		!t.sqlRound.scheduledAt.Equal(scheduledAt) ||
		t.sqlRound.writablePublished {
		return false
	}
	t.sqlRound.writablePublished = true
	return true
}

func (t *sqlHealthTarget) activeSQLRoundPublishedWritable() bool {
	t.sqlRoundMu.Lock()
	defer t.sqlRoundMu.Unlock()
	return t.sqlRound.running && t.sqlRound.writablePublished
}

func (t *sqlHealthTarget) sqlRoundRunning() bool {
	t.sqlRoundMu.Lock()
	defer t.sqlRoundMu.Unlock()
	return t.sqlRound.running
}

type sqlHealthUpdates struct {
	source    *sqlHealthTarget
	updates   chan SQLHealthObservation
	done      chan struct{}
	once      sync.Once
	publishMu sync.Mutex
}

func sqlConnectionStringHash(host string, sql *SQLHealthConfig) [sha256.Size]byte {
	return sha256.Sum256([]byte(sql.ConnStringForIP(host)))
}

func (w *HealthWorker) Subscribe(host string, isReadReplica bool, dbName string, tags []string, sql *SQLHealthConfig) HealthUpdates {
	updates := make(chan *PoolHealth, 1)
	subscription := HealthUpdates(updates)
	sqlEnabled := sql != nil && sql.ConnStringForIP != nil && !isReadReplica && w.newSQLChecker != nil
	routingEvaluation := SQLHealthFeatureFlagEvaluation{Valid: true}
	if sqlEnabled && sql.RoutingEnabled != nil {
		routingEvaluation = sql.RoutingEnabled(context.Background())
	}

	w.mu.Lock()
	poolHealth, existed := w.hosts[host]
	if !existed {
		healthTags := slices.Clone(tags)
		if hostTag := "postgres_host:" + host; !slices.Contains(healthTags, hostTag) {
			healthTags = append(healthTags, hostTag)
		}
		poolHealth = &PoolHealth{
			host:                host,
			isReadReplica:       isReadReplica,
			dbName:              dbName,
			tags:                healthTags,
			patroniTags:         patroniHealthTags(host, isReadReplica),
			state:               NewHealthState(),
			patroniHealthState:  NewHealthState(),
			sqlHealthState:      NewHealthState(),
			subscribers:         make(map[HealthUpdates]chan *PoolHealth),
			ready:               make(chan struct{}),
			subscriptionTargets: make(map[HealthUpdates]*sqlHealthTarget),
		}
		w.hosts[host] = poolHealth
	}
	var target *sqlHealthTarget
	var refreshRouting bool
	if sqlEnabled {
		connectionStringHash := sqlConnectionStringHash(host, sql)
		poolHealth.sqlMu.Lock()
		poolHealth.routingMu.Lock()
		if poolHealth.hybridPolicy == nil {
			enabled := routingEvaluation.Valid && routingEvaluation.Enabled
			poolHealth.hybridPolicy = newHybridHealthPolicy(enabled)
			poolHealth.routingEnabledFn = sql.RoutingEnabled
			poolHealth.routingRequested = enabled
			poolHealth.hybridPolicy.observePatroni(poolHealth.patroniHealthState.Snapshot().Health, time.Now())
		} else if poolHealth.routingTargetsAbsent {
			poolHealth.routingTargetsAbsent = false
			poolHealth.sqlChecksDisabled = false
			poolHealth.routingEnabledFn = sql.RoutingEnabled
			poolHealth.routingRequested = false
			poolHealth.routingEvaluationIssued++
			poolHealth.routingEvaluationApplied = poolHealth.routingEvaluationIssued
			refreshRouting = true
		}
		poolHealth.routingMu.Unlock()
		for _, existing := range poolHealth.subscriptionTargets {
			if existing.connectionStringHash == connectionStringHash {
				target = existing
				break
			}
		}
		if target == nil {
			targetTags := slices.Clone(tags)
			if hostTag := "postgres_host:" + host; !slices.Contains(targetTags, hostTag) {
				targetTags = append(targetTags, hostTag)
			}
			target = &sqlHealthTarget{
				poolHealth:           poolHealth,
				connectionStringHash: connectionStringHash,
				database:             dbName,
				tags:                 targetTags,
				connStringForIP:      sql.ConnStringForIP,
				checksEnabled:        sql.ChecksEnabled,
				checker:              w.newSQLChecker(context.Background()),
				sqlSubscribers:       make(map[*sqlHealthUpdates]struct{}),
			}
			target.sqlChecksEnabled = target.checker != nil && target.checksEnabled == nil
		}
		target.refcount++
		poolHealth.subscriptionTargets[subscription] = target
		poolHealth.sqlMu.Unlock()
	}
	poolHealth.mu.Lock()
	poolHealth.refcount++
	poolHealth.subscribers[subscription] = updates
	subscriptionCount := poolHealth.refcount
	poolHealth.mu.Unlock()
	w.subscriptions[subscription] = &healthSubscription{poolHealth: poolHealth, sqlTarget: target}
	w.mu.Unlock()
	if refreshRouting {
		// Re-evaluate after attaching the new target. The evaluation performed before
		// Subscribe acquired the host cannot override newer observations on that host.
		w.syncSQLRoutingMode(poolHealth)
	}

	if w.hooks.Subscriptions != nil {
		w.hooks.Subscriptions(subscriptionCount, tags)
	}

	if !existed {
		w.checkPoolHealth(poolHealth)
		close(poolHealth.ready)
		return subscription
	}

	<-poolHealth.ready
	poolHealth.mu.Lock()
	select {
	case updates <- poolHealth:
	default:
	}
	poolHealth.mu.Unlock()
	return subscription
}

func (w *HealthWorker) Unsubscribe(subscription HealthUpdates) {
	if subscription == nil {
		return
	}

	w.mu.Lock()
	record, ok := w.subscriptions[subscription]
	if !ok {
		w.mu.Unlock()
		return
	}
	delete(w.subscriptions, subscription)
	poolHealth := record.poolHealth
	poolHealth.mu.Lock()
	updates := poolHealth.subscribers[subscription]
	delete(poolHealth.subscribers, subscription)
	poolHealth.refcount--
	if poolHealth.refcount <= 0 {
		if current, ok := w.hosts[poolHealth.host]; ok && current == poolHealth {
			delete(w.hosts, poolHealth.host)
		}
	}
	subscriptionCount := poolHealth.refcount
	poolHealth.mu.Unlock()
	close(updates)
	w.mu.Unlock()
	if record.sqlTarget != nil {
		decision := poolHealth.removeSQLTarget(record.sqlTarget, subscription)
		w.reportHybridDecision(poolHealth, decision, false)
	}
	if w.hooks.Subscriptions != nil {
		w.hooks.Subscriptions(subscriptionCount, poolHealth.tags)
	}
}

// Run executes the Patroni and centralized SQL health loops. Both operate on the same PoolHealth,
// while Patroni and SQL retain independent address state on their respective cadences.
func (w *HealthWorker) Run() {
	if w.sqlInterval > 0 {
		go w.runCentralizedSQLChecks()
	}
	w.runPatroniChecks()
}

func (w *HealthWorker) runPatroniChecks() {
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()
	for range ticker.C {
		w.Refresh()
	}
}

func (w *HealthWorker) runCentralizedSQLChecks() {
	ticker := time.NewTicker(w.sqlInterval)
	defer ticker.Stop()
	for tickAt := range ticker.C {
		w.scheduleSQLRefresh(tickAt)
	}
}

func (s *PoolHealth) trackNewIPs(ips []string) []string {
	return s.patroniHealthState.Track(ips)
}

// publishRoutingSnapshot requires routingMu. Discovery state is never replaced by publication.
func (s *PoolHealth) publishRoutingSnapshot(health map[string]bool, resolved []string) time.Time {
	s.state.ReplaceRoutingSnapshot(health, resolved)
	// Capture publication before notification can wait on a subscriber lock.
	publishedAt := time.Now()
	s.notifySubscribers()
	return publishedAt
}

// publishRoutingBanExclusionsLocked removes banned IPs from the current route
// without selecting a replacement or changing routing ownership. The caller holds routingMu.
func (s *PoolHealth) publishRoutingBanExclusionsLocked(policy *hybridHealthPolicy, decision *hybridRoutingDecision) {
	if s.awaitingSQLDecision || !decision.routingEnabled || len(decision.routingBannedIPs) == 0 {
		return
	}
	current := s.state.Snapshot()
	changed := false
	for ip := range decision.routingBannedIPs {
		if current.Health[ip] {
			current.Health[ip] = false
			changed = true
		}
	}
	if changed {
		publishedAt := s.publishRoutingSnapshot(current.Health, current.Resolved)
		decision.routingComparison = policy.observePublishedRouting(current.Health, publishedAt, decision.routingResult)
	}
}

// The caller holds sqlComparisonMu so discovery cannot evict the IP between
// accepting its unban and restarting its DNS absence window.
func (s *PoolHealth) resetUnbannedSQLDNSMissesLocked(changes []SQLRoutingBanChange) {
	for _, change := range changes {
		if !change.Banned && change.Reason == SQLRoutingUnbanReasonConclusiveResult {
			s.sqlHealthState.resetLookupAbsences(change.IP)
		}
	}
}

func (s *PoolHealth) routingPolicy() (*hybridHealthPolicy, func(context.Context) SQLHealthFeatureFlagEvaluation) {
	s.routingMu.Lock()
	defer s.routingMu.Unlock()
	return s.hybridPolicy, s.routingEnabledFn
}

// syncSQLRoutingMode evaluates outside state locks. Sequence numbers order evaluations
// by their start, so an older result cannot overwrite a newer completed evaluation.
func (w *HealthWorker) syncSQLRoutingMode(s *PoolHealth) {
	s.routingMu.Lock()
	evaluate := s.routingEnabledFn
	if s.hybridPolicy == nil || evaluate == nil {
		s.routingMu.Unlock()
		return
	}
	s.routingEvaluationIssued++
	sequence := s.routingEvaluationIssued
	s.routingMu.Unlock()

	evaluation := evaluate(context.Background())
	s.routingMu.Lock()
	if sequence < s.routingEvaluationApplied {
		s.routingMu.Unlock()
		return
	}
	s.routingEvaluationApplied = sequence
	if !evaluation.Valid {
		s.routingMu.Unlock()
		return
	}
	s.routingRequested = evaluation.Enabled
	decision := s.reconcileSQLRoutingModeLocked()
	s.routingMu.Unlock()
	w.reportHybridDecision(s, decision, false)
}

// reconcileSQLRoutingModeLocked requires routingMu. A transition invalidates routing
// evidence without discarding the independent DNS and raw SQL comparison state.
func (s *PoolHealth) reconcileSQLRoutingModeLocked() hybridRoutingDecision {
	policy := s.hybridPolicy
	enabled := s.routingRequested && !s.sqlChecksDisabled && !s.routingTargetsAbsent
	if policy == nil || policy.isRoutingEnabled() == enabled {
		return hybridRoutingDecision{}
	}
	changes := policy.setRoutingEnabled(enabled)
	s.routingGeneration++
	s.sqlRoutingActive = false
	s.awaitingSQLDecision = enabled
	if !enabled {
		snapshot := s.patroniHealthState.Snapshot()
		s.publishRoutingSnapshot(snapshot.Health, snapshot.Resolved)
	}
	return hybridRoutingDecision{routingEnabled: enabled, routingBanChanges: changes, routingGeneration: s.routingGeneration}
}

// The caller holds sqlMu, sqlComparisonMu, and routingMu.
func (s *PoolHealth) reconcileSQLTargetsLocked() hybridRoutingDecision {
	enabled := false
	for _, target := range s.subscriptionTargets {
		if target.sqlChecksEnabled {
			enabled = true
			break
		}
	}
	s.routingTargetsAbsent = len(s.subscriptionTargets) == 0
	s.sqlChecksDisabled = !enabled
	return s.reconcileSQLRoutingModeLocked()
}

// applyPatroniHealth advances Patroni independently, even while SQL owns client routing. Cache
// updates and publication share routingMu with SQL fallback selection, preventing stale fallback
// copies from overwriting a newer Patroni observation.
func (w *HealthWorker) applyPatroniHealth(s *PoolHealth, health map[string]bool, systemIDs map[string]string, resolved []string, observedAt time.Time) {
	w.syncSQLRoutingMode(s)
	var evicted []string
	var decision hybridRoutingDecision
	s.routingMu.Lock()
	s.patroniHealthState.Update(health, systemIDs, resolved, w.absenceThreshold, func(ip string) { evicted = append(evicted, ip) })
	patroniHealth := s.patroniHealthState.Snapshot()
	policy := s.hybridPolicy
	routingHealth := patroniHealth.Health
	if policy != nil {
		decision = policy.observePatroni(patroniHealth.Health, observedAt)
		if !s.awaitingSQLDecision {
			routingHealth = decision.health
		}
	}
	// A rejected stale observation has nil health and must not clear the published route.
	if (policy == nil || decision.health != nil) && (!s.sqlRoutingActive || decision.publish) {
		publishedAt := s.publishRoutingSnapshot(routingHealth, patroniHealth.Resolved)
		if policy != nil {
			routingResult := SQLRoutingResultCachedFallback
			if decision.publish {
				routingResult = decision.routingResult
			}
			if comparison := policy.observePublishedRouting(routingHealth, publishedAt, routingResult); comparison != nil {
				decision.routingComparison = comparison
			}
		}
	}
	decision.routingGeneration = s.routingGeneration
	s.routingMu.Unlock()
	for _, ip := range evicted {
		if w.hooks.Evicted != nil {
			w.hooks.Evicted(ip, s.tags)
		}
	}
	if policy != nil {
		w.reportHybridDecision(s, decision, false)
	}
}

func (s *PoolHealth) notifySubscribers() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, updates := range s.subscribers {
		select {
		case updates <- s:
		default:
		}
	}
}

func (w *HealthWorker) checkPoolHealth(poolHealth *PoolHealth) {
	start := time.Now()
	if w.hooks.CheckStarted != nil {
		w.hooks.CheckStarted(poolHealth.patroniTags)
	}
	ips := w.prober.Lookup(poolHealth.host, poolHealth.patroniTags)
	tracked := poolHealth.trackNewIPs(ips)

	pghealth := make(map[string]bool, len(tracked))
	systemIDs := make(map[string]string, len(tracked))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, ip := range tracked {
		wg.Add(1)
		go func(ip string) {
			defer wg.Done()
			ok, systemID, err := w.prober.Probe(
				ip,
				poolHealth.host,
				poolHealth.dbName,
				poolHealth.isReadReplica,
				poolHealth.patroniTags,
			)
			mu.Lock()
			pghealth[ip] = err == nil && ok
			systemIDs[ip] = systemID
			mu.Unlock()
		}(ip)
	}
	wg.Wait()
	observedAt := time.Now()

	if w.hooks.CheckFinished != nil {
		w.hooks.CheckFinished(time.Since(start), poolHealth.patroniTags)
	}
	w.applyPatroniHealth(poolHealth, pghealth, systemIDs, ips, observedAt)
	w.observePatroniPotential(poolHealth, pghealth, observedAt)
}

func patroniHealthTags(host string, isReadReplica bool) []string {
	role := "primary"
	if isReadReplica {
		role = "replica"
	}
	return []string{
		"postgres_host:" + host,
		"pool_role:" + role,
	}
}

// Refresh checks all subscribed hosts in parallel and waits for their snapshots.
// Call it serially; Run already does this on each tick.
func (w *HealthWorker) Refresh() {
	w.mu.Lock()
	allPoolHealths := make([]*PoolHealth, 0, len(w.hosts))
	for _, s := range w.hosts {
		allPoolHealths = append(allPoolHealths, s)
	}
	w.mu.Unlock()
	var wg sync.WaitGroup
	for _, poolHealth := range allPoolHealths {
		wg.Add(1)
		go func(poolHealth *PoolHealth) {
			defer wg.Done()
			w.checkPoolHealth(poolHealth)
		}(poolHealth)
	}
	wg.Wait()
}

type sqlHealthGroup struct {
	poolHealth *PoolHealth
	targets    []*sqlHealthTarget
}

func (w *HealthWorker) sqlHealthGroups() []sqlHealthGroup {
	w.mu.Lock()
	groups := make([]sqlHealthGroup, 0, len(w.hosts))
	for _, poolHealth := range w.hosts {
		select {
		case <-poolHealth.ready:
			targets := make([]*sqlHealthTarget, 0)
			targetsForPool := poolHealth.sqlTargetValues()
			for _, target := range targetsForPool {
				if target.checker != nil {
					targets = append(targets, target)
				}
			}
			if len(targets) > 0 {
				groups = append(groups, sqlHealthGroup{poolHealth: poolHealth, targets: targets})
			}
		default:
			// The initial Patroni discovery and probe have not completed yet.
		}
	}
	w.mu.Unlock()
	return groups
}

// scheduleSQLRefresh starts every idle credential target without waiting. Each target reports a
// comparison and evaluates the hybrid snapshot after all of its IP probes finish.
func (w *HealthWorker) scheduleSQLRefresh(scheduledAt time.Time) {
	for _, group := range w.sqlHealthGroups() {
		go w.runSQLHealthGroup(group, scheduledAt, false)
	}
}

// RefreshSQL resolves each subscribed host once, checks its SQL targets in parallel, and waits for
// the checks it starts.
// It is intended for explicit refreshes and tests; Run uses scheduleSQLRefresh so a slow target
// cannot delay the next interval for unrelated targets.
func (w *HealthWorker) RefreshSQL() {
	scheduledAt := time.Now()
	var wg sync.WaitGroup
	for _, group := range w.sqlHealthGroups() {
		wg.Add(1)
		go func(group sqlHealthGroup) {
			defer wg.Done()
			w.runSQLHealthGroup(group, scheduledAt, true)
		}(group)
	}
	wg.Wait()
}

type sqlHealthCheckPlan struct {
	target            *sqlHealthTarget
	generation        uint64
	routingGeneration uint64
	routingAllowed    bool // Another credential can keep the host generation unchanged across a checks toggle.
}

type completedSQLHealthCheck struct {
	target  *sqlHealthTarget
	outcome SQLHealthCheckOutcome
}

func (w *HealthWorker) checkSQLHealthGroup(group sqlHealthGroup, scheduledAt time.Time) {
	w.runSQLHealthGroup(group, scheduledAt, true)
}

func (w *HealthWorker) runSQLHealthGroup(
	group sqlHealthGroup,
	scheduledAt time.Time,
	waitForStartedChecks bool,
) {
	ctx := context.Background()
	w.syncSQLRoutingMode(group.poolHealth)

	// Reserve each idle credential target before DNS discovery. A later tick can therefore report a
	// missed or disabled interval immediately instead of queuing behind a slow lookup.
	startedPlans := make([]sqlHealthCheckPlan, 0, len(group.targets))
	var decisions []hybridRoutingDecision
	for _, target := range group.targets {
		sequence := group.poolHealth.beginSQLChecksEvaluation(target)
		evaluation := SQLHealthFeatureFlagEvaluation{Enabled: true, Valid: true}
		if target.checksEnabled != nil {
			evaluation = target.checksEnabled(ctx)
		}
		plan, started, decision := group.poolHealth.reserveSQLComparisonPoll(target, scheduledAt, evaluation, sequence)
		if plan.target == nil {
			continue
		}
		if len(decision.routingBanChanges) != 0 {
			decisions = append(decisions, decision)
		}
		if started {
			startedPlans = append(startedPlans, plan)
		} else if evaluation.Enabled {
			w.recordSQLCheckMissed(target)
			// Legacy availability consumers use missed intervals to open downtime windows.
			publishMissedSQLAvailability(target, scheduledAt)
		} else {
			// Advance the availability cutoff even while an older round is still running.
			target.publishSQLHealth(SQLHealthObservation{
				ScheduledAt: scheduledAt,
				ObservedAt:  scheduledAt,
				Disabled:    true,
			})
			if !plan.routingAllowed {
				target.releaseSQLPoolsIfIdle(plan.generation)
			}
		}
	}
	for _, decision := range decisions {
		w.reportHybridDecision(group.poolHealth, decision, false)
	}
	if len(startedPlans) == 0 {
		return
	}

	group.poolHealth.sqlScheduleMu.Lock()
	resolved := w.prober.Lookup(group.poolHealth.host, group.poolHealth.patroniTags)
	toProbe := group.poolHealth.refreshSQLResolved(w.hooks.SQLPotentialCompared != nil, resolved, w.absenceThreshold)
	// Successful probes of retained IPs must gain protection even when DNS omits them.
	resolvedSet := make(map[string]struct{}, len(toProbe))
	for _, ip := range toProbe {
		resolvedSet[ip] = struct{}{}
	}
	group.poolHealth.sqlScheduleMu.Unlock()

	var wg sync.WaitGroup
	for _, plan := range startedPlans {
		wg.Add(1)
		go func(plan sqlHealthCheckPlan) {
			defer wg.Done()
			defer plan.target.finishSQLRound(scheduledAt)
			if plan.routingAllowed && w.checkSQLHealthWithRecovery(plan.target, plan.generation, plan.routingGeneration, scheduledAt, toProbe, resolvedSet, waitForStartedChecks) {
				return
			}
			outcome, completed := w.checkSQLHealth(plan.target, toProbe, scheduledAt)
			if !completed {
				return
			}
			outcome.routingGeneration = plan.routingGeneration
			if !plan.routingAllowed {
				w.completeSQLHealthCheckMode(plan.target, plan.generation, scheduledAt, toProbe, resolvedSet, outcome, sqlDiagnosticPoll, nil)
				return
			}
			w.completeSQLHealthCheck(plan.target, plan.generation, scheduledAt, toProbe, resolvedSet, outcome)
		}(plan)
	}
	if !waitForStartedChecks {
		return
	}
	wg.Wait()
}

// completeSQLHealthCheck applies a credential's complete multi-IP poll. Other credentials may
// still be running; their last complete snapshots remain available for host-level evaluation.
func (w *HealthWorker) completeSQLHealthCheck(
	target *sqlHealthTarget,
	generation uint64,
	scheduledAt time.Time,
	candidateIPs []string,
	resolvedSet map[string]struct{},
	outcome SQLHealthCheckOutcome,
) {
	w.completeSQLHealthCheckMode(target, generation, scheduledAt, candidateIPs, resolvedSet, outcome, sqlCompletePoll, nil)
}

func (w *HealthWorker) completeSQLHealthCheckMode(
	target *sqlHealthTarget, generation uint64, scheduledAt time.Time,
	candidateIPs []string, resolvedSet map[string]struct{}, outcome SQLHealthCheckOutcome, mode sqlPollMode,
	bannedIPs []string,
) {
	// Preserve probe completion time even when routing-flag evaluation blocks.
	observedAt := time.Now()
	poolHealth := target.poolHealth
	// Recovery must stay independent of the routing flag evaluator.
	if mode == sqlCompletePoll || mode == sqlRoutingPoll {
		w.syncSQLRoutingMode(poolHealth)
	}
	var snapshot, rawSnapshot *sqlHealthComparisonSnapshot
	var decision hybridRoutingDecision
	applied := func() bool {
		poolHealth.sqlComparisonMu.Lock()
		defer poolHealth.sqlComparisonMu.Unlock()
		if !target.acceptsSQLRoundLocked(generation) {
			return false
		}
		evidenceOutcome := poolHealth.filterOldSQLResultsLocked(outcome)
		// Recovery must not replace the normal poll's DNS protection. Successful
		// unbans restart only that IP's DNS absence window below.
		if mode != sqlRecoveryPoll {
			aggregation := aggregateSQLHealthCheckResults(evidenceOutcome.Results)
			retainedHealth := make(map[string]bool, len(aggregation.Health))
			for ip, healthy := range aggregation.Health {
				if _, resolved := resolvedSet[ip]; resolved {
					retainedHealth[ip] = healthy
				}
			}
			poolHealth.sqlHealthState.RecordHealthAt(scheduledAt, retainedHealth)
		}
		if mode == sqlDiagnosticPoll && poolHealth.sqlComparisonLatest[target].ScheduledAt.After(scheduledAt) {
			return false
		}
		// A delayed success can restore an IP evicted by DNS while the probe was running.
		// Capture membership and roles only after that retention update.
		if mode == sqlCompletePoll || mode == sqlDiagnosticPoll {
			rawSnapshot = poolHealth.recordSQLComparisonPollLocked(w.hooks.SQLPotentialCompared != nil, target, generation, scheduledAt, observedAt, candidateIPs, outcome)
		}
		if mode == sqlDiagnosticPoll {
			return false
		}
		poolHealth.routingMu.Lock()
		defer poolHealth.routingMu.Unlock()
		defer func() { decision.routingGeneration = poolHealth.routingGeneration }()
		policy := poolHealth.hybridPolicy
		if policy == nil || outcome.routingGeneration != poolHealth.routingGeneration {
			return false // A poll spanning a mode transition cannot affect the new mode.
		}
		snapshot = poolHealth.recordSQLPollEvidenceLocked(target, scheduledAt, observedAt, candidateIPs, evidenceOutcome, mode, bannedIPs)
		if len(snapshot.retainedIPs) == 0 {
			decision = policy.clearRoutingBansForEmptyDiscovery()
			if poolHealth.sqlRoutingActive || decision.routingEnabled && len(decision.routingBanChanges) != 0 {
				poolHealth.sqlRoutingActive = false
				patroniHealth := poolHealth.patroniHealthState.Snapshot()
				publishedAt := poolHealth.publishRoutingSnapshot(patroniHealth.Health, patroniHealth.Resolved)
				decision.routingComparison = policy.observePublishedPatroniRouting(patroniHealth.Health, publishedAt)
			}
			return false
		}
		fresh := SQLHealthResultsSnapshot{
			StartedAt: evidenceOutcome.StartedAt, ScheduledAt: scheduledAt, ObservedAt: observedAt, Results: evidenceOutcome.Results,
		}
		// DNS can discover another IP while this credential is running. A normal poll
		// must not evaluate a partial IP set using cached data to fill that new address.
		banState := policy.routingBanStateSnapshot()
		completedIPs := make(map[string]bool, len(outcome.Results))
		completedResults := outcome.Results
		if mode != sqlRecoveryPoll {
			completedResults = fresh.routingOutcome(snapshot.retainedIPs, banState).Results
		}
		for _, result := range completedResults {
			completedIPs[result.IP] = true
		}
		for _, ip := range snapshot.retainedIPs {
			banned := banState.isBanned(ip)
			// Recovery changes per-IP eligibility without selecting a route.
			covered := mode == sqlRecoveryPoll || completedIPs[ip] || (mode == sqlCompletePoll && banned)
			if !covered && !(mode == sqlRoutingPoll && banned) {
				// Per-IP eligibility can change even without a complete routing topology.
				decision = policy.observeSQLBanEvidence(snapshot.retainedIPs, fresh)
				poolHealth.resetUnbannedSQLDNSMissesLocked(decision.routingBanChanges)
				poolHealth.publishRoutingBanExclusionsLocked(policy, &decision)
				return false
			}
		}
		if mode == sqlRecoveryPoll {
			decision = policy.observeSQLBanEvidence(snapshot.retainedIPs, fresh)
			poolHealth.resetUnbannedSQLDNSMissesLocked(decision.routingBanChanges)
			poolHealth.publishRoutingBanExclusionsLocked(policy, &decision)
			return false
		}
		routingOutcomes := make([]SQLHealthCheckOutcome, 0, len(snapshot.results))
		for _, credential := range snapshot.results {
			if credential.routingGeneration != poolHealth.routingGeneration {
				continue
			}
			// Evidence for only banned IPs must not age the eligible routing evidence.
			outcome := credential.routingOutcome(snapshot.retainedIPs, banState)
			if slices.ContainsFunc(outcome.Results, func(result SQLHealthCheckResult) bool {
				return !banState.isBanned(result.IP)
			}) {
				routingOutcomes = append(routingOutcomes, outcome)
			}
		}
		routingAggregate := aggregateSQLHealthCheckOutcomes(routingOutcomes).Outcome
		// Keep Patroni in control until SQL has evidence for an eligible IP.
		if poolHealth.awaitingSQLDecision && len(routingAggregate.Results) == 0 {
			decision = policy.observeSQLBanEvidence(snapshot.retainedIPs, fresh)
			poolHealth.resetUnbannedSQLDNSMissesLocked(decision.routingBanChanges)
			return false
		}
		decision = policy.observeSQLRound(snapshot.retainedIPs, routingAggregate, fresh, time.Now())
		poolHealth.resetUnbannedSQLDNSMissesLocked(decision.routingBanChanges)
		if !decision.publish && decision.routingResult == SQLRoutingResultPatroniRecovery {
			// Old SQL evidence cannot replace the recovery route. Active bans
			// must still remove IPs from the route clients currently read.
			poolHealth.publishRoutingBanExclusionsLocked(policy, &decision)
		}
		if decision.publish {
			poolHealth.awaitingSQLDecision = false
			poolHealth.sqlRoutingActive = decision.routingResult == SQLRoutingResultConclusive || decision.routingResult == SQLRoutingResultRetainedSQL
			resolved := snapshot.retainedIPs
			if !poolHealth.sqlRoutingActive {
				resolved = poolHealth.patroniHealthState.Snapshot().Resolved
			}
			publishedAt := poolHealth.publishRoutingSnapshot(decision.health, resolved)
			decision.routingComparison = policy.observePublishedRouting(decision.health, publishedAt, decision.routingResult)
		}
		return true
	}()
	w.reportSQLPatroniComparison(poolHealth, rawSnapshot)
	if rawSnapshot != nil {
		w.reportSQLPotential(poolHealth, rawSnapshot.potentialComparisons)
	}
	if applied {
		// Cached errors remain evidence for the decision, but are not new probe events.
		w.reportConclusiveErrors([]completedSQLHealthCheck{{target: target, outcome: outcome}}, decision)
	}
	// Empty discovery can publish a Patroni route, and a partial poll can record bans,
	// without evaluating a SQL iteration.
	if applied || decision.routingComparison != nil || len(decision.routingBanChanges) != 0 {
		w.reportHybridDecision(poolHealth, decision, applied)
	}
}

func (w *HealthWorker) reportSQLPatroniComparison(
	poolHealth *PoolHealth,
	snapshot *sqlHealthComparisonSnapshot,
) {
	if snapshot == nil || w.hooks.SQLPatroniCompared == nil {
		return
	}
	comparison := SQLPatroniHealthSnapshot{
		SQLHealth:         maps.Clone(snapshot.health),
		SQLConflictingIPs: slices.Clone(snapshot.conflictingIPs),
		SQLRetainedIPs:    slices.Clone(snapshot.retainedIPs),
		SQLResults:        slices.Clone(snapshot.results),
		PatroniHealth:     poolHealth.patroniHealthState.Snapshot().Health,
	}
	w.hooks.SQLPatroniCompared(comparison, poolHealth.patroniTags)
}

func (w *HealthWorker) sqlRoutingTags(tags []string, routingEnabled bool) []string {
	return append(
		slices.Clone(tags),
		"sql_health_routing_enabled:"+strconv.FormatBool(routingEnabled),
	)
}

func (w *HealthWorker) reportConclusiveErrors(
	checks []completedSQLHealthCheck,
	decision hybridRoutingDecision,
) {
	if decision.routingResult != SQLRoutingResultConclusive || w.sqlHooks.ConclusiveError == nil {
		return
	}
	for _, check := range checks {
		for _, result := range check.outcome.Results {
			if !isConclusiveSQLUnroutableError(result.Err) {
				continue
			}
			if _, banned := decision.routingBannedIPs[result.IP]; banned {
				continue
			}
			w.sqlHooks.ConclusiveError(result, w.sqlRoutingTags(check.target.tags, decision.routingEnabled))
		}
	}
}

func (w *HealthWorker) reportHybridDecision(
	poolHealth *PoolHealth,
	decision hybridRoutingDecision,
	reportIteration bool,
) {
	tags := w.sqlRoutingTags(poolHealth.patroniTags, decision.routingEnabled)
	if reportIteration && w.sqlHooks.Iteration != nil {
		w.sqlHooks.Iteration(SQLIteration{
			RoutingResult:  decision.routingResult,
			FallbackReason: decision.fallbackReason,
			TimeoutType:    decision.timeoutType,
		}, tags)
	}
	if reportIteration && decision.routingResult == SQLRoutingResultCachedFallback && w.sqlHooks.CachedFallback != nil {
		w.sqlHooks.CachedFallback(SQLFallback{
			Reason:              decision.fallbackReason,
			TimeoutType:         decision.timeoutType,
			CachedPatroniAge:    decision.cachedAge,
			HasCachedPatroni:    decision.hasCachedAge,
			IndeterminateErrors: decision.fallbackErrors,
		}, tags)
	}
	if decision.routingComparison != nil && w.sqlHooks.LeaderRoutingCompared != nil {
		poolHealth.routingMu.Lock()
		current := decision.routingGeneration == poolHealth.routingGeneration
		poolHealth.routingMu.Unlock()
		if current {
			w.sqlHooks.LeaderRoutingCompared(*decision.routingComparison, tags)
		}
	}
	if w.sqlHooks.RoutingBanChanged != nil {
		for _, change := range decision.routingBanChanges {
			w.sqlHooks.RoutingBanChanged(change, tags)
		}
	}
}

func (w *HealthWorker) recordSQLCheckMissed(target *sqlHealthTarget) {
	// The active round already produced this interval's availability observation. It is still
	// finishing its remaining probes, but neither an outcome:missed metric nor an unavailable
	// observation should overwrite the early writable result.
	if target.activeSQLRoundPublishedWritable() {
		return
	}
	if w.hooks.SQLCheckMissed != nil {
		w.hooks.SQLCheckMissed(target.tags)
	}
}

// publishMissedSQLAvailability preserves the existing availability/downtime contract. Comparison
// only consumes completed polls; a missed tick neither replaces results nor invalidates a poll.
func publishMissedSQLAvailability(target *sqlHealthTarget, scheduledAt time.Time) {
	if target.activeSQLRoundPublishedWritable() {
		return
	}
	target.publishSQLHealth(SQLHealthObservation{
		ScheduledAt: scheduledAt,
		ObservedAt:  scheduledAt,
		Err:         ErrSQLHealthCheckMissed,
	})
}

func (w *HealthWorker) checkSQLHealth(
	target *sqlHealthTarget,
	toProbe []string,
	scheduledAt time.Time,
) (SQLHealthCheckOutcome, bool) {
	poolHealth := target.poolHealth
	ctx := context.Background()
	var writablePublished atomic.Bool
	var outcome SQLHealthCheckOutcome
	observation, ok := func() (SQLHealthObservation, bool) {
		target.sqlCheckMu.RLock()
		defer target.sqlCheckMu.RUnlock()
		if target.sqlClosed || target.checker == nil || target.connStringForIP == nil {
			return SQLHealthObservation{}, false
		}
		patroniHealth := poolHealth.patroniHealthState.Snapshot().Health
		outcome = target.checker.Check(
			ctx,
			toProbe,
			target.connStringForIP,
			patroniHealth,
			target.tags,
			func(result SQLHealthCheckResult) {
				// Availability is optimistic: publish as soon as any IP is confirmed writable.
				// The full round still detects and reports multiple primaries separately.
				if !result.HealthyPrimary() ||
					!target.markSQLRoundWritable(scheduledAt) {
					return
				}
				writablePublished.Store(true)
				target.publishSQLHealth(SQLHealthObservation{
					ScheduledAt: scheduledAt,
					ObservedAt:  time.Now(),
					Writable:    true,
				})
			},
		)
		// Reconcile dedicated pools against the current SQL discovery snapshot. Patroni refresh never
		// waits for a slow SQL check to release sqlCheckMu.
		target.checker.RetainIPs(toProbe)
		if writablePublished.Load() {
			return SQLHealthObservation{}, false
		}
		return newSQLHealthObservation(scheduledAt, time.Now(), outcome), true
	}()
	if ok {
		target.publishSQLHealth(observation)
	}
	return outcome, ok || writablePublished.Load()
}

func (s *sqlHealthTarget) releaseSQLPoolsIfIdle(generation uint64) {
	// A queued writer would also block new routing readers behind a recovery probe.
	// A later disabled tick retries cleanup when the checker is idle.
	if !s.sqlCheckMu.TryLock() {
		return
	}
	defer s.sqlCheckMu.Unlock()
	s.poolHealth.sqlComparisonMu.Lock()
	valid := s.acceptsSQLRoundLocked(generation)
	s.poolHealth.sqlComparisonMu.Unlock()
	if valid && !s.sqlRoundRunning() && !s.sqlClosed && s.checker != nil {
		pools := s.checker.pools.detach()
		if len(pools) != 0 {
			// Connection cleanup must not delay scheduling or close pools created after re-enable.
			go closeSQLHealthCheckPools(pools)
		}
	}
}

func (s *PoolHealth) removeSQLTarget(target *sqlHealthTarget, subscription HealthUpdates) hybridRoutingDecision {
	var decision hybridRoutingDecision
	s.sqlMu.Lock()
	delete(s.subscriptionTargets, subscription)
	if target.refcount > 0 {
		target.refcount--
	}
	retired := target.refcount == 0
	if retired {
		// Serialize retirement with aggregation/publication before restoring Patroni. A late poll
		// must not republish SQL after the last subscription has gone away.
		s.sqlComparisonMu.Lock()
		target.sqlComparisonRetired = true
		s.resetSQLPotentialTargetLocked(target)
		delete(s.sqlComparisonLatest, target)
		delete(s.sqlRoutingLatest, target)
		s.routingMu.Lock()
		decision = s.reconcileSQLTargetsLocked()
		s.routingMu.Unlock()
		s.sqlComparisonMu.Unlock()
	}
	s.sqlMu.Unlock()
	if retired {
		target.closeSQL()
	}
	return decision
}

func (s *PoolHealth) closeSQL() {
	targets := s.sqlTargetValues()
	for _, target := range targets {
		target.closeSQL()
	}
}

// sqlTargetValues returns each SQL target once, even when multiple pool subscriptions share it.
func (s *PoolHealth) sqlTargetValues() []*sqlHealthTarget {
	s.sqlMu.RLock()
	defer s.sqlMu.RUnlock()
	seen := make(map[*sqlHealthTarget]struct{})
	targets := make([]*sqlHealthTarget, 0, len(s.subscriptionTargets))
	for _, target := range s.subscriptionTargets {
		if _, ok := seen[target]; ok {
			continue
		}
		seen[target] = struct{}{}
		targets = append(targets, target)
	}
	return targets
}

// SubscribeSQLHealth subscribes to SQL observations for the connection string associated with
// the health snapshot subscription.
func (s *PoolHealth) SubscribeSQLHealth(healthUpdates ...HealthUpdates) (SQLHealthUpdates, error) {
	if s == nil {
		return nil, ErrSQLHealthUpdatesUnsupported
	}
	var target *sqlHealthTarget
	s.sqlMu.RLock()
	if len(healthUpdates) > 0 {
		target = s.subscriptionTargets[healthUpdates[0]]
	}
	s.sqlMu.RUnlock()
	if len(healthUpdates) == 0 {
		if targets := s.sqlTargetValues(); len(targets) == 1 {
			target = targets[0]
		}
	}
	if target == nil {
		return nil, ErrSQLHealthUpdatesUnsupported
	}
	// Registration reads checker lifetime; subscriberMu protects the map update.
	// An exclusive lock here would queue new routing probes behind slow recovery.
	target.sqlCheckMu.RLock()
	defer target.sqlCheckMu.RUnlock()
	if target.sqlClosed || target.checker == nil {
		return nil, ErrSQLHealthUpdatesUnsupported
	}
	subscription := &sqlHealthUpdates{
		source:  target,
		updates: make(chan SQLHealthObservation, 1),
		done:    make(chan struct{}),
	}
	target.subscriberMu.Lock()
	target.sqlSubscribers[subscription] = struct{}{}
	target.subscriberMu.Unlock()
	return subscription, nil
}

func (s *sqlHealthUpdates) Updates() <-chan SQLHealthObservation { return s.updates }
func (s *sqlHealthUpdates) Done() <-chan struct{}                { return s.done }

func (s *sqlHealthUpdates) Close() {
	if s == nil {
		return
	}
	s.once.Do(func() {
		s.publishMu.Lock()
		defer s.publishMu.Unlock()

		close(s.done)
		if s.source != nil {
			s.source.subscriberMu.Lock()
			delete(s.source.sqlSubscribers, s)
			s.source.subscriberMu.Unlock()
		}
	})
}

func (s *sqlHealthUpdates) publish(observation SQLHealthObservation) {
	s.publishMu.Lock()
	defer s.publishMu.Unlock()

	// Stop immediately when the subscription has been closed. The default keeps this check
	// nonblocking while the subscription is still active.
	select {
	case <-s.done:
		return
	default:
	}

	// Use the fast path when the one-element buffer has room. If it is full, continue below and
	// coalesce its stale observation instead of blocking the SQL refresh.
	select {
	case s.updates <- observation:
		return
	default:
	}

	// Remove the buffered observation so it can be replaced. Preserve it when its scheduled
	// interval is newer, even if an older check completed later in wall-clock time.
	select {
	case buffered := <-s.updates:
		if sqlHealthObservationScheduledAt(buffered).After(sqlHealthObservationScheduledAt(observation)) {
			observation = buffered
		}
	default:
	}
	// Put the selected newest observation back without blocking. The default is a defensive
	// fallback that keeps publication best-effort if the channel cannot accept the value.
	select {
	case s.updates <- observation:
	default:
	}
}

func (s *sqlHealthTarget) closeSQL() {
	s.sqlCheckMu.Lock()
	if s.sqlClosed {
		s.sqlCheckMu.Unlock()
		return
	}
	s.sqlClosed = true
	subscribers := s.sqlSubscriberValues()
	for _, subscriber := range subscribers {
		subscriber.Close()
	}
	if s.checker != nil {
		s.checker.Close()
	}
	s.sqlCheckMu.Unlock()
}

func (s *sqlHealthTarget) publishSQLHealth(observation SQLHealthObservation) {
	subscribers := s.sqlSubscriberValues()
	for _, subscriber := range subscribers {
		subscriber.publish(observation)
	}
}

func (s *sqlHealthTarget) sqlSubscriberValues() []*sqlHealthUpdates {
	s.subscriberMu.RLock()
	defer s.subscriberMu.RUnlock()
	subscribers := make([]*sqlHealthUpdates, 0, len(s.sqlSubscribers))
	for subscriber := range s.sqlSubscribers {
		subscribers = append(subscribers, subscriber)
	}
	return subscribers
}

// publishSQLHealth is retained for tests and callers that construct a single-target PoolHealth.
func (s *PoolHealth) publishSQLHealth(observation SQLHealthObservation) {
	targets := s.sqlTargetValues()
	for _, target := range targets {
		target.publishSQLHealth(observation)
	}
}

// Snapshot returns copies of the current routing health and retained IPs for the host.
func (s *PoolHealth) Snapshot() HealthStateSnapshot {
	s.sqlComparisonMu.Lock()
	defer s.sqlComparisonMu.Unlock()
	s.routingMu.Lock()
	defer s.routingMu.Unlock()

	snapshot := s.state.Snapshot()
	var bans sqlRoutingBanlist
	if s.hybridPolicy != nil {
		bans = s.hybridPolicy.routingBanStateSnapshot()
	}
	var results []SQLHealthCheckResult
	for _, credential := range s.sqlRoutingLatest {
		if credential.routingGeneration == s.routingGeneration {
			results = append(results, credential.routingOutcome(snapshot.Resolved, bans).Results...)
		}
	}
	snapshot.SQLResults = sqlMetadataResults(results, bans)
	return snapshot
}

// IsHealthy returns whether ip passed its most recent probe. Unknown
// IPs report false.
func (s *PoolHealth) IsHealthy(ip string) bool {
	return s.state.IsHealthy(ip)
}
