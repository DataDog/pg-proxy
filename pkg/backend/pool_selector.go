// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package backend

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	pgproxy "github.com/DataDog/pg-proxy"
	"github.com/DataDog/pg-proxy/pkg/pool"
)

// PoolSelector selects the primary, a read replica, or the synchronous standby.
type PoolSelector struct {
	primary     pool.Pool
	replicas    []pool.Pool
	roundRobin  *pool.RoundRobinCounter
	randomIntFn func(int) int
}

// selectSyncStandby chooses an eligible standby only while no leader is healthy.
func (p *PoolSelector) selectSyncStandby() (pool.Pool, uint64, string) {
	source := pool.StandbySourceFor(p.primary)
	if source == nil {
		return nil, 0, "disabled"
	}
	snapshot, primary := source.StandbyHealth()
	address, reason := syncStandbyAddress(snapshot, primary)
	standby, generation := source.StandbyPool(address)
	if standby == nil && reason == "" {
		reason = "pool_unavailable"
	}
	return standby, generation, reason
}

func (p *PoolSelector) acquireSyncStandby(ctx context.Context) (*pgxpool.Conn, pool.Pool, string, error) {
	standby, generation, reason := p.selectSyncStandby()
	if standby == nil {
		return nil, nil, reason, nil
	}
	conn, err := standby.Acquire(ctx)
	if _, current, currentReason := p.selectSyncStandby(); current != generation {
		if conn != nil {
			conn.Release()
		}
		if currentReason == "" {
			currentReason = "pool_replaced"
		}
		return nil, nil, currentReason, nil
	}
	if err != nil {
		reason = "acquire_failed"
		if ctx.Err() != nil {
			reason = "acquire_canceled"
		}
	}
	return conn, standby, reason, err
}

func syncStandbyAddress(snapshot pool.HealthStateSnapshot, primary pool.SQLHealthCheckResult) (string, string) {
	for _, health := range snapshot.Health {
		if health.Healthy {
			return "", "leader_healthy"
		}
	}
	if !primary.Metadata.Valid || !primary.HealthyPrimary() || primary.Metadata.ServerAddr == "" {
		return "", "primary_metadata_missing"
	}
	if !slices.Contains(snapshot.Resolved, primary.IP) {
		return "", "primary_not_retained"
	}
	if primary.Metadata.SynchronousCommit != "remote_apply" {
		return "", "primary_not_remote_apply"
	}
	if !primary.Metadata.WALPositionValid {
		return "", "primary_wal_missing"
	}
	name := singleSyncStandbyName(primary.Metadata.SynchronousStandbyNames)
	if name == "" {
		return "", "sync_standby_names_unsupported"
	}
	address, reason := "", "no_matching_standby"
	matching := 0
	missingMetadata := false
	for ip, health := range snapshot.Health {
		if ip == primary.IP || !slices.Contains(snapshot.Resolved, ip) {
			continue
		}
		result := health.SQLResult
		if result.IP != ip || result.Err != nil || !result.Metadata.Valid || result.Metadata.ServerAddr == "" {
			missingMetadata = true
			continue
		}
		if !matchesSyncStandbySlot(name, result.Metadata.PrimarySlotName) {
			continue
		}
		matching++
		switch {
		case !result.InRecovery:
			reason = "standby_not_in_recovery"
		case result.Metadata.SynchronousCommit != "remote_apply":
			reason = "standby_not_remote_apply"
		case !result.Metadata.WALPositionValid:
			reason = "standby_wal_missing"
		case !result.HasReplayedPrimaryWAL(primary):
			reason = "standby_wal_behind"
		default:
			if address != "" {
				return "", "ambiguous_standby"
			}
			address = ip
		}
	}
	if address != "" {
		return address, ""
	}
	if matching > 1 {
		reason = "no_eligible_standby"
	} else if matching == 0 && missingMetadata {
		reason = "standby_metadata_missing"
	}
	return "", reason
}

var singleSyncStandbyPattern = regexp.MustCompile(`(?i)^\s*(?:(?:FIRST\s+)?1\s*\(\s*("(?:[^"]|"")+"|[a-z_][a-z0-9_.-]*)\s*\)|("(?:[^"]|"")+"|[a-z_][a-z0-9_.-]*))\s*$`)

func singleSyncStandbyName(setting string) string {
	match := singleSyncStandbyPattern.FindStringSubmatch(setting)
	if match == nil {
		return ""
	}
	name := match[1] + match[2]
	if strings.HasPrefix(name, `"`) {
		name = strings.ReplaceAll(name[1:len(name)-1], `""`, `"`)
	}
	if name == "*" {
		return ""
	}
	return name
}

func matchesSyncStandbySlot(name, slot string) bool {
	return slot != "" && (name == slot || strings.NewReplacer("-", "_", ".", "_").Replace(name) == slot)
}

// shouldReroute returns true if we should re-route a query to a replica pool
// only re-route when the query is deemed not to be a read-after-write and isn't part of the 10%
// of reads we want to send to the primary
func (p *PoolSelector) shouldReroute(sessionLastWrite time.Time) bool {
	return len(p.replicas) > 0 && p.randomIntFn(100) >= percentageReadsToPrimary
	//	&&	!isReadAfterWrite(sessionLastWrite)
	// Commented until we enable a config flag to enable read-after-write consistency
}

// isReadAfterWrite determines if a read query sent from a session was within the readAfterWriteThreshold of the
// last write query sent from that same session
func isReadAfterWrite(sessionLastWrite time.Time) bool {
	return !sessionLastWrite.IsZero() &&
		time.Since(sessionLastWrite) < readAfterWriteThreshold
}

// roundRobinIndex returns the index of the next replica pool to query
// p.replicas is guaranteed to be non-empty by the caller
func (p *PoolSelector) roundRobinIndex() int {
	if len(p.replicas) == 1 {
		return 0
	}
	idx := p.roundRobin.Next(len(p.replicas))
	// This should never happen since we check the length of the list before calling Next,
	// but it's good to have the check here to ensure that we don't panic
	if idx == pool.InvalidIndex {
		pgproxy.Logger().Warn("round robin counter returned -1, returning first replica pool")
		return 0
	}
	return idx
}

// selectReplica returns the index in p.replicas of the replica to reroute a
// query to, or -1 to keep it on the primary.
func (p *PoolSelector) selectReplica(sessionLastWrite time.Time) int {
	if p.shouldReroute(sessionLastWrite) {
		return p.roundRobinIndex()
	}
	return -1
}

// pool returns the replica at index replica, or the primary when it is negative.
func (p *PoolSelector) pool(replica int) pool.Pool {
	if replica < 0 {
		return p.primary
	}
	return p.replicas[replica]
}
