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
func (p *PoolSelector) selectSyncStandby() (pool.Pool, uint64) {
	source := pool.StandbySourceFor(p.primary)
	if source == nil {
		return nil, 0
	}
	snapshot, primary := source.StandbyHealth()
	return source.StandbyPool(syncStandbyAddress(snapshot, primary))
}

func (p *PoolSelector) acquireSyncStandby(ctx context.Context) (*pgxpool.Conn, pool.Pool, error) {
	standby, generation := p.selectSyncStandby()
	if standby == nil {
		return nil, nil, nil
	}
	conn, err := standby.Acquire(ctx)
	if _, current := p.selectSyncStandby(); current != generation {
		if conn != nil {
			conn.Release()
		}
		return nil, nil, nil
	}
	return conn, standby, err
}

func syncStandbyAddress(snapshot pool.HealthStateSnapshot, primary pool.SQLHealthCheckResult) string {
	for _, health := range snapshot.Health {
		if health.Healthy {
			return ""
		}
	}
	if !primary.Metadata.Valid || !primary.HealthyPrimary() || primary.Metadata.SynchronousCommit != "remote_apply" ||
		!slices.Contains(snapshot.Resolved, primary.IP) {
		return ""
	}
	name := singleSyncStandbyName(primary.Metadata.SynchronousStandbyNames)
	if name == "" {
		return ""
	}
	address := ""
	for ip, health := range snapshot.Health {
		result := health.SQLResult
		if ip == primary.IP || result.IP != ip || !slices.Contains(snapshot.Resolved, ip) ||
			result.Metadata.ServerAddr == "" || !result.HasReplayedPrimaryWAL(primary) ||
			result.Metadata.SynchronousCommit != "remote_apply" || !matchesSyncStandbySlot(name, result.Metadata.PrimarySlotName) {
			continue
		}
		if address != "" {
			return ""
		}
		address = ip
	}
	return address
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
