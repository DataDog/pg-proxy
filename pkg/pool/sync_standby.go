// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrReadFallbackUnavailable means the standby was retired before checkout completed.
var ErrReadFallbackUnavailable = errors.New("synchronous standby read fallback unavailable")

// SyncStandbyConfig enables experimental read fallback on a primary PGK pool.
type SyncStandbyConfig struct {
	Health func() HealthStateSnapshot
	// NewPool constructs a separate pool for this concrete address, using the
	// primary's database and credentials, without a primary-only health predicate.
	// It must return promptly; pool acquisition may initialize connections lazily.
	NewPool func(string) Pool
}

// ReadFallbackPool returns an optional, currently eligible read fallback pool.
func ReadFallbackPool(p any) Pool {
	if provider, ok := p.(interface{ ReadFallbackPool() Pool }); ok {
		return provider.ReadFallbackPool()
	}
	return nil
}

type syncStandbyFallback struct {
	mu      sync.Mutex
	config  SyncStandbyConfig
	primary SQLHealthCheckResult
	active  *syncStandbyPool
	closed  bool
}

type syncStandbyPool struct {
	Pool
	owner   *syncStandbyFallback
	address string
}

func newSyncStandbyFallback(config SyncStandbyConfig) *syncStandbyFallback {
	return &syncStandbyFallback{config: config}
}

func (f *syncStandbyFallback) pool() Pool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refreshLocked()
	if f.active == nil {
		return nil
	}
	return f.active
}

func (f *syncStandbyFallback) refreshLocked() {
	if f.closed || f.config.Health == nil || f.config.NewPool == nil {
		return
	}
	snapshot := f.config.Health()
	var primary SQLHealthCheckResult
	healthy := 0
	for ip, health := range snapshot.Health {
		if health.Healthy {
			healthy++
			result := health.SQLResult
			if result.IP == ip && result.HealthyPrimary() && result.Metadata.Valid && result.Metadata.ServerAddr != "" {
				primary = result
			}
		}
	}
	if healthy > 0 {
		// A recovered leader can change membership and WAL history; replace the cache.
		f.primary = SQLHealthCheckResult{}
		if healthy == 1 {
			f.primary = primary
		}
		f.retireLocked()
		return
	}

	address := syncStandbyAddress(snapshot, f.primary)
	if f.active != nil && f.active.address == address {
		return
	}
	f.retireLocked()
	if address != "" {
		if p := f.config.NewPool(address); p != nil {
			f.active = &syncStandbyPool{Pool: p, owner: f, address: address}
		}
	}
}

func syncStandbyAddress(snapshot HealthStateSnapshot, primary SQLHealthCheckResult) string {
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

func (f *syncStandbyFallback) retireLocked() {
	if f.active != nil {
		p := f.active.Pool
		f.active = nil
		// Pool.Close may wait for transactions that still hold connections.
		go p.Close()
	}
}

func (f *syncStandbyFallback) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.retireLocked()
}

func (f *syncStandbyFallback) close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	f.retireLocked()
}

func (p *syncStandbyPool) current() bool {
	p.owner.mu.Lock()
	defer p.owner.mu.Unlock()
	p.owner.refreshLocked()
	return p.owner.active == p
}

func (p *syncStandbyPool) Acquire(ctx context.Context) (*pgxpool.Conn, error) {
	if !p.current() {
		return nil, ErrReadFallbackUnavailable
	}
	conn, err := p.Pool.Acquire(ctx)
	if !p.current() {
		if conn != nil {
			conn.Release()
		}
		return nil, ErrReadFallbackUnavailable
	}
	return conn, err
}
