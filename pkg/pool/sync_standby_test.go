// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type standbyHealthFixture struct {
	mu       sync.Mutex
	snapshot HealthStateSnapshot
}

func (h *standbyHealthFixture) get() HealthStateSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	return HealthStateSnapshot{Health: maps.Clone(h.snapshot.Health), Resolved: slices.Clone(h.snapshot.Resolved)}
}

func (h *standbyHealthFixture) update(change func(*HealthStateSnapshot)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	change(&h.snapshot)
}

func (h *standbyHealthFixture) loseLeader() {
	h.update(func(s *HealthStateSnapshot) { s.Health["192.0.2.1"] = InstanceHealth{} })
}

func standbyTestHealth() HealthStateSnapshot {
	primary := SQLHealthCheckResult{IP: "192.0.2.1", Metadata: SQLHealthCheckMetadata{
		Valid: true, SynchronousStandbyNames: `FIRST 1 ("standby-b")`, ServerAddr: "192.0.2.1",
		SynchronousCommit: "remote_apply", WALPositionValid: true, WALPosition: 100,
	}}
	standby := SQLHealthCheckResult{IP: "192.0.2.2", InRecovery: true, Metadata: SQLHealthCheckMetadata{
		Valid: true, ServerAddr: "192.0.2.2", PrimarySlotName: "standby_b",
		SynchronousCommit: "remote_apply", WALPositionValid: true, WALPosition: 100,
	}}
	return HealthStateSnapshot{
		Health: map[string]InstanceHealth{
			primary.IP: {Healthy: true, SQLResult: primary},
			standby.IP: {SQLResult: standby},
		}, Resolved: []string{primary.IP, standby.IP},
	}
}

type standbyTestPool struct {
	acquire func(context.Context) (*pgxpool.Conn, error)
	closed  chan struct{}
	once    sync.Once
}

func (p *standbyTestPool) Acquire(ctx context.Context) (*pgxpool.Conn, error) {
	if p.acquire != nil {
		return p.acquire(ctx)
	}
	return nil, nil
}
func (*standbyTestPool) ExportStats([]string) {}
func (*standbyTestPool) Reset()               {}
func (p *standbyTestPool) Close()             { p.once.Do(func() { close(p.closed) }) }

func newStandbyTestPGK(t *testing.T, h *standbyHealthFixture, factory func(string) Pool) *PGKPool {
	t.Helper()
	p := NewPGKPool(PGKPoolConfig{
		Direct: NewDirectRuntime(DirectRuntimeConfig{}), Discover: func() []string { return nil },
		SyncStandby: &SyncStandbyConfig{Health: h.get, NewPool: factory}, Initialize: true,
	})
	t.Cleanup(p.ClosePools)
	return p
}

func TestSyncStandbyFallbackAndRecovery(t *testing.T) {
	h := &standbyHealthFixture{snapshot: standbyTestHealth()}
	var pools []*standbyTestPool
	p := newStandbyTestPGK(t, h, func(address string) Pool {
		require.Equal(t, "192.0.2.2", address)
		physical := &standbyTestPool{closed: make(chan struct{})}
		pools = append(pools, physical)
		return physical
	})
	require.Nil(t, p.ReadFallbackPool(), "healthy leader always wins")
	require.Empty(t, pools, "healthy traffic creates no standby pool")
	h.loseLeader()
	standby := p.ReadFallbackPool()
	require.NotNil(t, standby)
	require.Same(t, standby, p.ReadFallbackPool())
	_, err := standby.Acquire(context.Background())
	require.NoError(t, err)
	require.Len(t, pools, 1)
	for _, wrapper := range []any{&DirectOnlyPool{Direct: p}, &FallbackPool{Direct: p}} {
		require.Same(t, standby, ReadFallbackPool(wrapper))
	}

	h.update(func(s *HealthStateSnapshot) { s.Health = standbyTestHealth().Health })
	_ = p.Setup()
	require.Nil(t, p.ReadFallbackPool())
	select {
	case <-pools[0].closed:
	case <-time.After(time.Second):
		t.Fatal("standby pool was not retired")
	}
	_, err = standby.Acquire(context.Background())
	require.ErrorIs(t, err, ErrReadFallbackUnavailable)
	h.loseLeader()
	require.NotSame(t, standby, p.ReadFallbackPool(), "a later outage creates fresh connections")
	require.Len(t, pools, 2)
	p.ClosePools()
	require.Nil(t, p.ReadFallbackPool())
}

func TestSyncStandbyRejectsIncompleteOrAmbiguousEvidence(t *testing.T) {
	for name, change := range map[string]func(*HealthStateSnapshot){
		"lagging": func(s *HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.Metadata.WALPosition--
			s.Health["192.0.2.2"] = h
		},
		"unknown WAL": func(s *HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.Metadata.WALPositionValid = false
			s.Health["192.0.2.2"] = h
		},
		"missing metadata": func(s *HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.Metadata.Valid = false
			s.Health["192.0.2.2"] = h
		},
		"missing server address": func(s *HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.Metadata.ServerAddr = ""
			s.Health["192.0.2.2"] = h
		},
		"wrong slot": func(s *HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.Metadata.PrimarySlotName = "standby_c"
			s.Health["192.0.2.2"] = h
		},
		"missing probe": func(s *HealthStateSnapshot) { s.Health["192.0.2.2"] = InstanceHealth{} },
		"not in recovery": func(s *HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.InRecovery = false
			s.Health["192.0.2.2"] = h
		},
		"wrong probe address": func(s *HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.IP = "192.0.2.3"
			s.Health["192.0.2.2"] = h
		},
		"removed standby": func(s *HealthStateSnapshot) { s.Resolved = []string{"192.0.2.1"} },
		"removed leader":  func(s *HealthStateSnapshot) { s.Resolved = []string{"192.0.2.2"} },
		"duplicate slot": func(s *HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.IP = "192.0.2.3"
			s.Health["192.0.2.3"] = h
			s.Resolved = append(s.Resolved, "192.0.2.3")
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := &standbyHealthFixture{snapshot: standbyTestHealth()}
			p := newStandbyTestPGK(t, h, func(string) Pool { t.Fatal("created ineligible standby pool"); return nil })
			h.loseLeader()
			h.update(change)
			require.Nil(t, p.ReadFallbackPool())
		})
	}
}

func TestSyncStandbyRequiresValidPrimaryBaseline(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*HealthStateSnapshot)
	}{
		{"no primary", func(s *HealthStateSnapshot) { s.Health["192.0.2.1"] = InstanceHealth{} }},
		{"not remote apply", func(s *HealthStateSnapshot) {
			h := s.Health["192.0.2.1"]
			h.SQLResult.Metadata.SynchronousCommit = "on"
			s.Health["192.0.2.1"] = h
		}},
		{"no primary WAL", func(s *HealthStateSnapshot) {
			h := s.Health["192.0.2.1"]
			h.SQLResult.Metadata.WALPositionValid = false
			s.Health["192.0.2.1"] = h
		}},
		{"two healthy leaders", func(s *HealthStateSnapshot) { h := s.Health["192.0.2.2"]; h.Healthy = true; s.Health["192.0.2.2"] = h }},
		{"quorum membership", func(s *HealthStateSnapshot) {
			h := s.Health["192.0.2.1"]
			h.SQLResult.Metadata.SynchronousStandbyNames = "ANY 1 (standby_b, standby_c)"
			s.Health["192.0.2.1"] = h
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			h := &standbyHealthFixture{snapshot: standbyTestHealth()}
			h.update(test.change)
			p := newStandbyTestPGK(t, h, func(string) Pool { t.Fatal("created ineligible standby pool"); return nil })
			h.loseLeader()
			h.update(func(s *HealthStateSnapshot) { x := s.Health["192.0.2.2"]; x.Healthy = false; s.Health["192.0.2.2"] = x })
			require.Nil(t, p.ReadFallbackPool())
		})
	}
}

func TestSingleSyncStandbyName(t *testing.T) {
	for setting, expected := range map[string]string{
		"standby_b": "standby_b", `"standby-b"`: "standby-b", `FIRST 1 ("standby-b")`: "standby-b",
		"1 (standby_b)": "standby_b", `"a""b"`: `a"b`, "": "", "*": "", `"*"`: "",
		"standby_b, standby_c": "", "ANY 1 (standby_b)": "", "FIRST 2 (standby_b, standby_c)": "",
	} {
		assert.Equal(t, expected, singleSyncStandbyName(setting), setting)
	}
}

func TestSyncStandbyRecoveryDuringAcquire(t *testing.T) {
	h := &standbyHealthFixture{snapshot: standbyTestHealth()}
	physical := &standbyTestPool{closed: make(chan struct{}), acquire: func(context.Context) (*pgxpool.Conn, error) {
		h.update(func(s *HealthStateSnapshot) { s.Health = standbyTestHealth().Health })
		return nil, nil
	}}
	p := newStandbyTestPGK(t, h, func(string) Pool { return physical })
	h.loseLeader()
	_, err := p.ReadFallbackPool().Acquire(context.Background())
	require.ErrorIs(t, err, ErrReadFallbackUnavailable)
	require.Nil(t, p.ReadFallbackPool())
}

func TestSyncStandbyConcurrentRecovery(t *testing.T) {
	h := &standbyHealthFixture{snapshot: standbyTestHealth()}
	var created atomic.Int32
	p := newStandbyTestPGK(t, h, func(string) Pool {
		created.Add(1)
		return &standbyTestPool{closed: make(chan struct{})}
	})
	h.loseLeader()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50 {
				if standby := p.ReadFallbackPool(); standby != nil {
					_, err := standby.Acquire(context.Background())
					if err != nil {
						assert.ErrorIs(t, err, ErrReadFallbackUnavailable)
					}
				}
			}
		})
	}
	h.update(func(s *HealthStateSnapshot) { s.Health = standbyTestHealth().Health })
	wg.Wait()
	require.Nil(t, p.ReadFallbackPool())
	assert.LessOrEqual(t, created.Load(), int32(1))
}

func TestSyncStandbyRecoveryReplacesPrimaryBaseline(t *testing.T) {
	h := &standbyHealthFixture{snapshot: standbyTestHealth()}
	p := newStandbyTestPGK(t, h, func(address string) Pool {
		require.Equal(t, "192.0.2.1", address)
		return &standbyTestPool{closed: make(chan struct{})}
	})
	h.update(func(s *HealthStateSnapshot) {
		a, b := s.Health["192.0.2.1"], s.Health["192.0.2.2"]
		a.Healthy, a.SQLResult.InRecovery = false, true
		a.SQLResult.Metadata.PrimarySlotName = "leader_a"
		b.Healthy, b.SQLResult.InRecovery = true, false
		b.SQLResult.Metadata.PrimarySlotName = ""
		b.SQLResult.Metadata.SynchronousStandbyNames = `"leader-a"`
		s.Health["192.0.2.1"], s.Health["192.0.2.2"] = a, b
	})
	require.Nil(t, p.ReadFallbackPool())
	h.update(func(s *HealthStateSnapshot) { s.Health["192.0.2.2"] = InstanceHealth{} })
	require.NotNil(t, p.ReadFallbackPool(), "a new outage uses the replacement primary's settings")
}

func TestSyncStandbyDisabledForReplicaPools(t *testing.T) {
	p := NewPGKPool(PGKPoolConfig{
		Direct: NewDirectRuntime(DirectRuntimeConfig{}), ReadReplica: true,
		SyncStandby: &SyncStandbyConfig{Health: func() HealthStateSnapshot {
			t.Fatal("read-replica pool evaluated primary fallback")
			return HealthStateSnapshot{}
		}},
	})
	t.Cleanup(p.ClosePools)
	require.Nil(t, p.ReadFallbackPool())
}
