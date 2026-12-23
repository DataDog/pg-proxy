// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	// SQLHealthCheckInterval is the default interval between centralized SQL snapshots.
	SQLHealthCheckInterval = time.Second

	SQLHealthCheckPoolLookupStage SQLHealthCheckStage = "pool_lookup"
	SQLHealthCheckAcquireStage    SQLHealthCheckStage = "acquire"
	SQLHealthCheckQueryStage      SQLHealthCheckStage = "query"

	sqlHealthCheckAdminShutdown    = "57P01"
	sqlHealthCheckCrashShutdown    = "57P02"
	sqlHealthCheckCannotConnectNow = "57P03"
	sqlHealthCheckInvalidPassword  = "28P01"
)

// SQLHealthProber reports pg_is_in_recovery() for one concrete PostgreSQL instance.
type SQLHealthProber interface {
	Probe(ctx context.Context, ip, connString string, tags []string) (bool, error)
}

// SQLHealthResultProber extends role-only probing with transaction metadata.
type SQLHealthResultProber interface {
	SQLHealthProber
	ProbeResult(ctx context.Context, ip, connString string, tags []string) SQLHealthCheckResult
}

// SQLHealthCheckMetadata contains settings read alongside the instance's recovery state.
// Empty settings are valid values; Valid reports whether the transaction succeeded.
type SQLHealthCheckMetadata struct {
	Valid                   bool
	SynchronousStandbyNames string
	ServerAddr              string // Empty for a Unix-domain socket connection.
	PrimarySlotName         string
	SynchronousCommit       string
	// WALPosition is a byte offset: primary flush position or standby replay position.
	WALPosition      uint64
	WALPositionValid bool
}

// SQLHealthCheckStage identifies one stage of a SQL health probe.
type SQLHealthCheckStage string

// SQLHealthCheckResult is one instance's SQL health result.
type SQLHealthCheckResult struct {
	// The interval covers this IP's probe, including retries. It is not the
	// credential round's completion time, which may wait for other IPs.
	StartedAt   time.Time
	CompletedAt time.Time
	IP          string
	InRecovery  bool
	Metadata    SQLHealthCheckMetadata
	Err         error
	Stage       SQLHealthCheckStage
}

// HealthyPrimary reports whether the probe conclusively observed a writable primary.
func (r SQLHealthCheckResult) HealthyPrimary() bool {
	return r.Err == nil && !r.InRecovery
}

// HasReplayedPrimaryWAL reports whether a standby has replayed a primary's sampled flush position.
// Callers must validate WAL history and synchronous membership separately.
func (r SQLHealthCheckResult) HasReplayedPrimaryWAL(primary SQLHealthCheckResult) bool {
	return primary.HealthyPrimary() && r.Err == nil && r.InRecovery &&
		primary.Metadata.Valid && r.Metadata.Valid &&
		primary.Metadata.WALPositionValid && r.Metadata.WALPositionValid &&
		r.Metadata.WALPosition >= primary.Metadata.WALPosition
}

// SQLHealthCheckOutcome is one complete concurrent cluster snapshot.
type SQLHealthCheckOutcome struct {
	// The worker stamps the routing period reserved before discovery/probing. Raw
	// comparison results remain useful even if routing changes before completion.
	routingGeneration uint64
	// StartedAt is captured before probing. When combining credential snapshots,
	// retain the earliest start time of all included evidence. A zero value cannot
	// establish freshness after Patroni restores a hybrid route.
	StartedAt  time.Time
	Results    []SQLHealthCheckResult
	PrimaryIPs []string
}

// sqlHealthCheckAggregation summarizes completed SQL evidence across credential targets.
// Proven older successful roles are removed first. Health is then optimistic per
// address; Outcome keeps errors and overlapping/unknown-time roles so routing can
// reject unresolved conflicts. Each credential's SQLHealthResultsSnapshot retains
// all raw results for diagnosis.
type sqlHealthCheckAggregation struct {
	Outcome SQLHealthCheckOutcome
	Health  map[string]bool
}

func aggregateSQLHealthCheckOutcomes(outcomes []SQLHealthCheckOutcome) sqlHealthCheckAggregation {
	results := make([]SQLHealthCheckResult, 0)
	var startedAt time.Time
	for i, outcome := range outcomes {
		results = append(results, outcome.Results...)
		// Unknown start times must remain unknown; later evidence cannot make
		// an older credential snapshot fresh enough to supersede recovery.
		if i == 0 || outcome.StartedAt.Before(startedAt) {
			startedAt = outcome.StartedAt
		}
	}
	aggregation := aggregateSQLHealthCheckResults(results)
	aggregation.Outcome.StartedAt = startedAt
	return aggregation
}

func aggregateSQLHealthCheckResults(results []SQLHealthCheckResult) sqlHealthCheckAggregation {
	results = filterSupersededSQLRoles(results)
	aggregation := sqlHealthCheckAggregation{
		Outcome: SQLHealthCheckOutcome{Results: slices.Clone(results)},
		Health:  make(map[string]bool),
	}
	primaryIPs := make(map[string]struct{})
	for _, result := range results {
		if result.HealthyPrimary() {
			aggregation.Health[result.IP] = true
			primaryIPs[result.IP] = struct{}{}
		} else if result.Err == nil || isConclusiveSQLUnroutableError(result.Err) {
			// A completed determinate result is enough to classify the address as non-primary.
			// Indeterminate results remain unknown unless another credential supplies
			// determinate evidence for the same address.
			if _, recorded := aggregation.Health[result.IP]; recorded {
				continue
			}
			aggregation.Health[result.IP] = false
		}
	}
	aggregation.Outcome.PrimaryIPs = slices.Collect(maps.Keys(primaryIPs))
	slices.Sort(aggregation.Outcome.PrimaryIPs)
	return aggregation
}

// filterSupersededSQLRoles drops a successful role only when another successful
// probe of the same IP started strictly after it finished. Arrival order and
// whole-credential timestamps cannot establish that ordering. Keep all errors,
// and keep observations with missing or invalid timing conservatively.
// The input is never modified; raw credential snapshots remain unchanged.
func filterSupersededSQLRoles(results []SQLHealthCheckResult) []SQLHealthCheckResult {
	latestStarts := make(map[string]time.Time)
	for _, result := range results {
		if result.Err == nil && result.hasProbeInterval() && result.StartedAt.After(latestStarts[result.IP]) {
			latestStarts[result.IP] = result.StartedAt
		}
	}
	var filtered []SQLHealthCheckResult
	for i, result := range results {
		if result.Err == nil && result.hasProbeInterval() && latestStarts[result.IP].After(result.CompletedAt) {
			if filtered == nil {
				filtered = make([]SQLHealthCheckResult, 0, len(results)-1)
				filtered = append(filtered, results[:i]...)
			}
			continue
		}
		if filtered != nil {
			filtered = append(filtered, result)
		}
	}
	if filtered == nil {
		return results
	}
	return filtered
}

func (r SQLHealthCheckResult) hasProbeInterval() bool {
	return !r.StartedAt.IsZero() && !r.CompletedAt.IsZero() && !r.CompletedAt.Before(r.StartedAt)
}

// SQLHealthCheckRunner applies embedding-application retry policy around one instance probe.
// metricTags already include the concrete instance IP.
type SQLHealthCheckRunner func(context.Context, []string, func() error) error

// SQLHealthCheckHooks adapt portable checker events to host telemetry.
type SQLHealthCheckHooks struct {
	StageFinished     func(SQLHealthCheckStage, time.Duration, []string, error)
	ProbeFinished     func(SQLHealthCheckResult, bool, time.Duration, []string)
	PoolCount         func(int, []string)
	MultiplePrimaries func([]string, []string)
}

// SQLHealthCheckerConfig configures the portable SQL checker.
type SQLHealthCheckerConfig struct {
	Pools        *SQLHealthCheckPools
	Prober       SQLHealthProber
	RunWithRetry SQLHealthCheckRunner
	Hooks        SQLHealthCheckHooks
}

type sqlHealthProbeError struct {
	stage SQLHealthCheckStage
	err   error
}

func (e *sqlHealthProbeError) Error() string { return e.err.Error() }
func (e *sqlHealthProbeError) Unwrap() error { return e.err }

type registrySQLHealthProber struct {
	pools *SQLHealthCheckPools
	hooks SQLHealthCheckHooks
}

func (p registrySQLHealthProber) Probe(ctx context.Context, ip, connString string, tags []string) (bool, error) {
	result := p.ProbeResult(ctx, ip, connString, tags)
	return result.InRecovery, result.Err
}

func (p registrySQLHealthProber) ProbeResult(ctx context.Context, ip, connString string, tags []string) SQLHealthCheckResult {
	result := SQLHealthCheckResult{}
	poolLookupStart := time.Now()
	pool, err := p.pools.GetOrAdd(ip, connString)
	p.reportStage(SQLHealthCheckPoolLookupStage, time.Since(poolLookupStart), tags, err)
	if err != nil {
		result.Err = &sqlHealthProbeError{stage: SQLHealthCheckPoolLookupStage, err: err}
		return result
	}

	acquireCtx, cancelAcquire := context.WithTimeout(ctx, SQLHealthCheckAcquireTimeout)
	acquireStart := time.Now()
	conn, err := pool.Acquire(acquireCtx)
	p.reportStage(SQLHealthCheckAcquireStage, time.Since(acquireStart), tags, err)
	if err != nil {
		cancelAcquire()
		result.Err = &sqlHealthProbeError{stage: SQLHealthCheckAcquireStage, err: err}
		return result
	}
	cancelAcquire()
	defer conn.Release()

	queryCtx, cancelQuery := context.WithTimeout(ctx, SQLHealthCheckQueryTimeout)
	defer cancelQuery()
	queryStart := time.Now()
	err = pgx.BeginTxFunc(queryCtx, conn, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var serverAddr *string
		var walPosition *uint64
		err := tx.QueryRow(queryCtx, SQLHealthCheckQuery).Scan(
			&result.InRecovery, &result.Metadata.SynchronousStandbyNames, &serverAddr,
			&result.Metadata.PrimarySlotName, &result.Metadata.SynchronousCommit, &walPosition,
		)
		if serverAddr != nil {
			result.Metadata.ServerAddr = *serverAddr
		}
		if walPosition != nil {
			result.Metadata.WALPosition = *walPosition
			result.Metadata.WALPositionValid = true
		}
		return err
	})
	p.reportStage(SQLHealthCheckQueryStage, time.Since(queryStart), tags, err)
	if err != nil {
		return SQLHealthCheckResult{Err: &sqlHealthProbeError{stage: SQLHealthCheckQueryStage, err: err}}
	}
	result.Metadata.Valid = true
	return result
}

func (p registrySQLHealthProber) reportStage(stage SQLHealthCheckStage, elapsed time.Duration, tags []string, err error) {
	if p.hooks.StageFinished != nil {
		p.hooks.StageFinished(stage, elapsed, tags, err)
	}
}

// SQLHealthChecker owns dedicated probe pools and gathers concurrent SQL snapshots.
type SQLHealthChecker struct {
	pools        *SQLHealthCheckPools
	prober       SQLHealthProber
	runWithRetry SQLHealthCheckRunner
	hooks        SQLHealthCheckHooks
	probeMu      sync.Mutex
	activeIPs    map[string]int
}

// NewSQLHealthChecker constructs a checker. When Prober is nil it uses the dedicated pool
// registry. When RunWithRetry is nil each instance is probed once.
func NewSQLHealthChecker(ctx context.Context, poolCfg SQLHealthCheckPoolsConfig, cfg SQLHealthCheckerConfig) *SQLHealthChecker {
	pools := cfg.Pools
	if pools == nil {
		pools = NewSQLHealthCheckPools(ctx, poolCfg)
	}
	prober := cfg.Prober
	if prober == nil {
		prober = registrySQLHealthProber{pools: pools, hooks: cfg.Hooks}
	}
	return &SQLHealthChecker{
		pools:        pools,
		prober:       prober,
		runWithRetry: cfg.RunWithRetry,
		hooks:        cfg.Hooks,
	}
}

// ReleasePools closes all dedicated probe pools. A later check recreates them as needed.
func (c *SQLHealthChecker) ReleasePools() { c.pools.Close() }

// Close closes all dedicated probe pools.
func (c *SQLHealthChecker) Close() { c.ReleasePools() }

// RemoveIP closes all dedicated pools for one concrete instance.
func (c *SQLHealthChecker) RemoveIP(ip string) { c.pools.RemoveIP(ip) }

// RetainIPs closes dedicated pools for addresses outside the current retained SQL snapshot.
// Active probes keep their pools; a later retention pass removes them after completion.
func (c *SQLHealthChecker) RetainIPs(ips []string) {
	c.probeMu.Lock()
	defer c.probeMu.Unlock()
	keep := slices.Clone(ips)
	for ip := range c.activeIPs {
		keep = append(keep, ip)
	}
	c.pools.RetainIPs(keep)
}

// Check probes every IP concurrently and waits for all results. patroniHealth must be a stable
// comparison snapshot. onResult is called as each IP's post-retry result completes and must not
// block.
func (c *SQLHealthChecker) Check(
	ctx context.Context,
	ips []string,
	connStringForIP func(string) string,
	patroniHealth map[string]bool,
	tags []string,
	onResult func(SQLHealthCheckResult),
) SQLHealthCheckOutcome {
	startedAt := time.Now()
	tags = append(slices.Clone(tags), "pool_role:primary")
	results := make([]SQLHealthCheckResult, len(ips))
	var wg sync.WaitGroup
	for index, ip := range ips {
		wg.Add(1)
		go func(index int, ip string) {
			defer wg.Done()
			result := c.checkIP(ctx, ip, connStringForIP(ip), patroniHealth[ip], tags)
			results[index] = result
			if onResult != nil {
				onResult(result)
			}
		}(index, ip)
	}
	wg.Wait()

	primaryIPs := primaryIPsFromSQLResults(results)
	if c.hooks.PoolCount != nil {
		c.hooks.PoolCount(c.pools.Len(), tags)
	}
	if len(primaryIPs) > 1 && c.hooks.MultiplePrimaries != nil {
		c.hooks.MultiplePrimaries(primaryIPs, tags)
	}
	return SQLHealthCheckOutcome{StartedAt: startedAt, Results: results, PrimaryIPs: primaryIPs}
}

func (c *SQLHealthChecker) checkIP(
	ctx context.Context,
	ip, connString string,
	patroniHealthy bool,
	tags []string,
) SQLHealthCheckResult {
	c.probeMu.Lock()
	if c.activeIPs == nil {
		c.activeIPs = make(map[string]int)
	}
	c.activeIPs[ip]++
	c.probeMu.Unlock()
	defer func() {
		c.probeMu.Lock()
		defer c.probeMu.Unlock()
		c.activeIPs[ip]--
		if c.activeIPs[ip] == 0 {
			delete(c.activeIPs, ip)
		}
	}()
	start := time.Now()
	metricTags := append(slices.Clone(tags), "ip:"+ip)
	var result SQLHealthCheckResult
	attempt := func() error {
		if prober, ok := c.prober.(SQLHealthResultProber); ok {
			result = prober.ProbeResult(ctx, ip, connString, metricTags)
		} else {
			result.InRecovery, result.Err = c.prober.Probe(ctx, ip, connString, metricTags)
		}
		return result.Err
	}
	var err error
	if c.runWithRetry == nil {
		err = attempt()
	} else {
		err = c.runWithRetry(ctx, metricTags, attempt)
	}
	result.StartedAt = start
	result.CompletedAt = time.Now()
	result.IP = ip
	result.Err = err
	result.Stage = sqlHealthCheckResultStage(err)
	if err != nil {
		result.Metadata = SQLHealthCheckMetadata{}
	}
	if c.hooks.ProbeFinished != nil {
		c.hooks.ProbeFinished(result, patroniHealthy, time.Since(start), metricTags)
	}
	return result
}

func primaryIPsFromSQLResults(results []SQLHealthCheckResult) []string {
	primaryIPs := make([]string, 0, len(results))
	for _, result := range results {
		if result.HealthyPrimary() {
			primaryIPs = append(primaryIPs, result.IP)
		}
	}
	slices.Sort(primaryIPs)
	return primaryIPs
}

func sqlHealthCheckResultStage(err error) SQLHealthCheckStage {
	var probeErr *sqlHealthProbeError
	if errors.As(err, &probeErr) {
		return probeErr.stage
	}
	// Successful checks and injected-prober errors reached the query stage.
	return SQLHealthCheckQueryStage
}

type sqlHealthCheckSQLStateError interface {
	SQLState() string
}

// IsSQLHealthCheckPasswordAuthenticationError reports whether PostgreSQL rejected the supplied
// password. This is deterministic for a connection string and instance.
func IsSQLHealthCheckPasswordAuthenticationError(err error) bool {
	var sqlStateErr sqlHealthCheckSQLStateError
	return errors.As(err, &sqlStateErr) && sqlStateErr.SQLState() == sqlHealthCheckInvalidPassword
}

// IsSQLHealthCheckRetriable reports whether retrying an error can provide new information.
// Preserve a refusal-only result so the routing banlist can observe it.
func IsSQLHealthCheckRetriable(err error) bool {
	if allSQLProbeErrorLeavesMatch(err, isSQLConnectionRefusedLeaf) {
		return false
	}
	return isSQLHealthCheckRetriableBySQLState(err)
}

func isSQLHealthCheckRetriableBySQLState(err error) bool {
	// Any terminal SQLSTATE stops retries, regardless of its position in a joined error.
	switch wrapped := err.(type) { //nolint:errorlint // manual walk peels wrappers; the leaf check uses errors.As
	case interface{ Unwrap() []error }:
		for _, cause := range wrapped.Unwrap() {
			if !isSQLHealthCheckRetriableBySQLState(cause) {
				return false
			}
		}
	case interface{ Unwrap() error }:
		if !isSQLHealthCheckRetriableBySQLState(wrapped.Unwrap()) {
			return false
		}
	}
	var sqlStateErr sqlHealthCheckSQLStateError
	if errors.As(err, &sqlStateErr) {
		switch sqlStateErr.SQLState() {
		case sqlHealthCheckAdminShutdown, sqlHealthCheckCrashShutdown, sqlHealthCheckCannotConnectNow, sqlHealthCheckInvalidPassword:
			return false
		}
	}
	return true
}
