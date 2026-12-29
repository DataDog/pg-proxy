// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package backend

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

	"github.com/DataDog/pg-proxy/pkg/pool"
	"github.com/DataDog/pg-proxy/pkg/session"
)

type standbyHealthFixture struct {
	mu       sync.Mutex
	snapshot pool.HealthStateSnapshot
}

func (h *standbyHealthFixture) get() pool.HealthStateSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	return pool.HealthStateSnapshot{Health: maps.Clone(h.snapshot.Health), Resolved: slices.Clone(h.snapshot.Resolved)}
}

func (h *standbyHealthFixture) update(change func(*pool.HealthStateSnapshot)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	change(&h.snapshot)
}

func (h *standbyHealthFixture) loseLeader() {
	h.update(func(s *pool.HealthStateSnapshot) { s.Health["192.0.2.1"] = pool.InstanceHealth{} })
}

func standbyTestHealth() pool.HealthStateSnapshot {
	primary := pool.SQLHealthCheckResult{IP: "192.0.2.1", Metadata: pool.SQLHealthCheckMetadata{
		Valid: true, SynchronousStandbyNames: `FIRST 1 ("standby-b")`, ServerAddr: "192.0.2.1",
		SynchronousCommit: "remote_apply", WALPositionValid: true, WALPosition: 100,
	}}
	standby := pool.SQLHealthCheckResult{IP: "192.0.2.2", InRecovery: true, Metadata: pool.SQLHealthCheckMetadata{
		Valid: true, ServerAddr: "192.0.2.2", PrimarySlotName: "standby_b",
		SynchronousCommit: "remote_apply", WALPositionValid: true, WALPosition: 100,
	}}
	return pool.HealthStateSnapshot{
		Health: map[string]pool.InstanceHealth{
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

func newStandbyTestPGK(t *testing.T, h *standbyHealthFixture, factory func(string) pool.Pool) *pool.PGKPool {
	t.Helper()
	p := pool.NewPGKPool(pool.PGKPoolConfig{
		Direct: pool.NewDirectRuntime(pool.DirectRuntimeConfig{}), Discover: func() []string { return nil },
		SyncStandby: &pool.SyncStandbyConfig{Health: h.get, NewPool: factory}, Initialize: true,
	})
	t.Cleanup(p.ClosePools)
	return p
}

func TestSyncStandbyFallbackAndRecovery(t *testing.T) {
	h := &standbyHealthFixture{snapshot: standbyTestHealth()}
	var pools []*standbyTestPool
	p := newStandbyTestPGK(t, h, func(address string) pool.Pool {
		require.Equal(t, "192.0.2.2", address)
		physical := &standbyTestPool{closed: make(chan struct{})}
		pools = append(pools, physical)
		return physical
	})
	standby := selectStandby(p)
	require.NotNil(t, standby, "healthy-primary reads also select the standby")
	h.loseLeader()
	require.Same(t, standby, selectStandby(p))
	_, err := standby.Acquire(context.Background())
	require.NoError(t, err)
	require.Len(t, pools, 1)
	for _, wrapper := range []any{&pool.DirectOnlyPool{Direct: p}, &pool.FallbackPool{Direct: p}} {
		require.Same(t, p, pool.StandbySourceFor(wrapper))
	}

	h.update(func(s *pool.HealthStateSnapshot) { s.Health = standbyTestHealth().Health })
	_ = p.Setup()
	require.Same(t, standby, selectStandby(p), "primary recovery keeps reads on the standby")
	select {
	case <-pools[0].closed:
		t.Fatal("leader recovery closed the standby pool")
	default:
	}
	h.loseLeader()
	require.Same(t, standby, selectStandby(p), "a later outage reuses the retained pool")
	require.Len(t, pools, 1)
	p.ClosePools()
	require.Nil(t, selectStandby(p))
	select {
	case <-pools[0].closed:
	case <-time.After(time.Second):
		t.Fatal("shutdown did not close the standby pool")
	}
}

func TestSyncStandbyPoolSurvivesPromotion(t *testing.T) {
	h := &standbyHealthFixture{snapshot: standbyTestHealth()}
	physical := &standbyTestPool{closed: make(chan struct{})}
	created := 0
	p := newStandbyTestPGK(t, h, func(string) pool.Pool {
		created++
		return physical
	})
	h.loseLeader()
	require.Same(t, physical, selectStandby(p))
	h.update(func(s *pool.HealthStateSnapshot) {
		b := s.Health["192.0.2.2"]
		b.SQLResult.InRecovery = false
		s.Health["192.0.2.2"] = b
	})
	require.Nil(t, selectStandby(p), "a promoting server no longer qualifies as a standby")
	h.update(func(s *pool.HealthStateSnapshot) {
		b := s.Health["192.0.2.2"]
		b.Healthy = true
		s.Health["192.0.2.2"] = b
	})
	_ = p.Setup()
	require.Nil(t, selectStandby(p), "the promoted leader uses the normal leader path")
	select {
	case <-physical.closed:
		t.Fatal("promotion closed the standby pool")
	default:
	}
	h.update(func(s *pool.HealthStateSnapshot) { s.Health = standbyTestHealth().Health })
	_ = p.Setup()
	h.loseLeader()
	require.Same(t, physical, selectStandby(p), "the retained pool remains reusable")
	require.Equal(t, 1, created)
}

func TestSyncStandbyRejectsIncompleteOrAmbiguousEvidence(t *testing.T) {
	for name, change := range map[string]func(*pool.HealthStateSnapshot){
		"lagging": func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.Metadata.WALPosition--
			s.Health["192.0.2.2"] = h
		},
		"unknown WAL": func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.Metadata.WALPositionValid = false
			s.Health["192.0.2.2"] = h
		},
		"missing metadata": func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.Metadata.Valid = false
			s.Health["192.0.2.2"] = h
		},
		"missing server address": func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.Metadata.ServerAddr = ""
			s.Health["192.0.2.2"] = h
		},
		"wrong slot": func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.Metadata.PrimarySlotName = "standby_c"
			s.Health["192.0.2.2"] = h
		},
		"missing probe": func(s *pool.HealthStateSnapshot) { s.Health["192.0.2.2"] = pool.InstanceHealth{} },
		"not in recovery": func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.InRecovery = false
			s.Health["192.0.2.2"] = h
		},
		"wrong probe address": func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.IP = "192.0.2.3"
			s.Health["192.0.2.2"] = h
		},
		"removed standby": func(s *pool.HealthStateSnapshot) { s.Resolved = []string{"192.0.2.1"} },
		"removed leader":  func(s *pool.HealthStateSnapshot) { s.Resolved = []string{"192.0.2.2"} },
		"duplicate slot": func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.IP = "192.0.2.3"
			s.Health["192.0.2.3"] = h
			s.Resolved = append(s.Resolved, "192.0.2.3")
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := &standbyHealthFixture{snapshot: standbyTestHealth()}
			p := newStandbyTestPGK(t, h, func(string) pool.Pool { t.Fatal("created ineligible standby pool"); return nil })
			h.update(change)
			require.Nil(t, selectStandby(p), "incomplete standby evidence prevents healthy-primary routing")
			h.loseLeader()
			require.Nil(t, selectStandby(p), "incomplete standby evidence also prevents outage routing")
		})
	}
}

func TestSyncStandbyRequiresValidPrimaryBaseline(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*pool.HealthStateSnapshot)
	}{
		{"no primary", func(s *pool.HealthStateSnapshot) { s.Health["192.0.2.1"] = pool.InstanceHealth{} }},
		{"not remote apply", func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.1"]
			h.SQLResult.Metadata.SynchronousCommit = "on"
			s.Health["192.0.2.1"] = h
		}},
		{"no primary WAL", func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.1"]
			h.SQLResult.Metadata.WALPositionValid = false
			s.Health["192.0.2.1"] = h
		}},
		{"two healthy leaders", func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.Healthy = true
			s.Health["192.0.2.2"] = h
		}},
		{"quorum membership", func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.1"]
			h.SQLResult.Metadata.SynchronousStandbyNames = "ANY 1 (standby_b, standby_c)"
			s.Health["192.0.2.1"] = h
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			h := &standbyHealthFixture{snapshot: standbyTestHealth()}
			h.update(test.change)
			p := newStandbyTestPGK(t, h, func(string) pool.Pool { t.Fatal("created ineligible standby pool"); return nil })
			require.Nil(t, selectStandby(p), "invalid primary evidence also prevents healthy-primary routing")
			h.loseLeader()
			h.update(func(s *pool.HealthStateSnapshot) {
				x := s.Health["192.0.2.2"]
				x.Healthy = false
				s.Health["192.0.2.2"] = x
			})
			require.Nil(t, selectStandby(p))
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

func TestSyncStandbyRoleChangeDuringAcquire(t *testing.T) {
	for _, promoted := range []bool{false, true} {
		t.Run(map[bool]string{false: "primary recovers", true: "standby promotes"}[promoted], func(t *testing.T) {
			h := &standbyHealthFixture{snapshot: standbyTestHealth()}
			physical := &standbyTestPool{closed: make(chan struct{}), acquire: func(context.Context) (*pgxpool.Conn, error) {
				h.update(func(s *pool.HealthStateSnapshot) {
					if promoted {
						b := s.Health["192.0.2.2"]
						b.Healthy, b.SQLResult.InRecovery = true, false
						s.Health["192.0.2.2"] = b
					} else {
						s.Health = standbyTestHealth().Health
					}
				})
				return nil, nil
			}}
			p := newStandbyTestPGK(t, h, func(string) pool.Pool { return physical })
			primary := &pool.FallbackPool{Direct: p, Primary: &fakePool{}}
			r := New(Config{Primary: primary})
			h.loseLeader()
			_, selected, _, rerouted, err := r.acquireForCheckout(context.Background(), session.LinkRequest{ForReadQuery: true, ForReadFallback: true})
			require.NoError(t, err)
			require.Equal(t, !promoted, rerouted)
			if promoted {
				require.Same(t, primary, selected)
			} else {
				require.Same(t, physical, selected)
			}
			require.True(t, r.ReadFallbackRequired())
		})
	}
}

func TestSyncStandbyConcurrentRecovery(t *testing.T) {
	h := &standbyHealthFixture{snapshot: standbyTestHealth()}
	var created atomic.Int32
	p := newStandbyTestPGK(t, h, func(string) pool.Pool {
		created.Add(1)
		return &standbyTestPool{closed: make(chan struct{})}
	})
	r := New(Config{Primary: &pool.FallbackPool{Direct: p, Primary: &fakePool{}}})
	h.loseLeader()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50 {
				_, _, _, _, err := r.acquireForCheckout(context.Background(), session.LinkRequest{ForReadQuery: true, ForReadFallback: true})
				assert.NoError(t, err)
			}
		})
	}
	h.update(func(s *pool.HealthStateSnapshot) { s.Health = standbyTestHealth().Health })
	wg.Wait()
	require.True(t, r.ReadFallbackRequired())
	assert.LessOrEqual(t, created.Load(), int32(1))
}

func TestSyncStandbyRecoveryReplacesPrimaryBaseline(t *testing.T) {
	h := &standbyHealthFixture{snapshot: standbyTestHealth()}
	p := newStandbyTestPGK(t, h, func(address string) pool.Pool {
		require.Equal(t, "192.0.2.1", address)
		return &standbyTestPool{closed: make(chan struct{})}
	})
	h.update(func(s *pool.HealthStateSnapshot) {
		a, b := s.Health["192.0.2.1"], s.Health["192.0.2.2"]
		a.Healthy, a.SQLResult.InRecovery = false, true
		a.SQLResult.Metadata.PrimarySlotName = "leader_a"
		b.Healthy, b.SQLResult.InRecovery = true, false
		b.SQLResult.Metadata.PrimarySlotName = ""
		b.SQLResult.Metadata.SynchronousStandbyNames = `"leader-a"`
		s.Health["192.0.2.1"], s.Health["192.0.2.2"] = a, b
	})
	require.NotNil(t, selectStandby(p), "healthy-primary routing uses the replacement primary's settings")
	h.update(func(s *pool.HealthStateSnapshot) { s.Health["192.0.2.2"] = pool.InstanceHealth{} })
	require.NotNil(t, selectStandby(p), "a new outage uses the replacement primary's settings")
}

func TestSyncStandbyDisabledForReplicaPools(t *testing.T) {
	p := pool.NewPGKPool(pool.PGKPoolConfig{
		Direct: pool.NewDirectRuntime(pool.DirectRuntimeConfig{}), ReadReplica: true,
		SyncStandby: &pool.SyncStandbyConfig{Health: func() pool.HealthStateSnapshot {
			t.Fatal("read-replica pool evaluated primary fallback")
			return pool.HealthStateSnapshot{}
		}},
	})
	t.Cleanup(p.ClosePools)
	require.Nil(t, selectStandby(p))
}

func selectStandby(p *pool.PGKPool) pool.Pool {
	selector := PoolSelector{primary: &pool.DirectOnlyPool{Direct: p}}
	standby, _ := selector.selectSyncStandby()
	return standby
}

func TestSyncStandbyRechecksEligibilityAfterAcquire(t *testing.T) {
	for _, change := range []string{"recovery and second outage", "standby temporarily ineligible", "pool reset"} {
		t.Run(change, func(t *testing.T) {
			h := &standbyHealthFixture{snapshot: standbyTestHealth()}
			var pgk *pool.PGKPool
			var physical []*standbyTestPool
			var changed atomic.Bool
			pgk = newStandbyTestPGK(t, h, func(string) pool.Pool {
				p := &standbyTestPool{closed: make(chan struct{})}
				if len(physical) == 0 {
					p.acquire = func(context.Context) (*pgxpool.Conn, error) {
						if changed.Swap(true) {
							return nil, nil
						}
						switch change {
						case "pool reset":
							pgk.Reset()
						case "standby temporarily ineligible":
							h.update(func(s *pool.HealthStateSnapshot) {
								b := s.Health["192.0.2.2"]
								b.SQLResult.Metadata.Valid = false
								s.Health["192.0.2.2"] = b
							})
							require.Nil(t, selectStandby(pgk))
							h.update(func(s *pool.HealthStateSnapshot) {
								s.Health["192.0.2.2"] = standbyTestHealth().Health["192.0.2.2"]
							})
						default:
							h.update(func(s *pool.HealthStateSnapshot) { s.Health = standbyTestHealth().Health })
							_ = pgk.Setup()
							h.loseLeader()
							_ = pgk.Setup()
						}
						return nil, nil
					}
				}
				physical = append(physical, p)
				return p
			})
			primary := &pool.FallbackPool{Direct: pgk, Primary: &fakePool{}}
			r := New(Config{Primary: primary})
			h.loseLeader()
			request := session.LinkRequest{ForReadQuery: true, ForReadFallback: true}
			_, selected, _, rerouted, err := r.acquireForCheckout(context.Background(), request)
			require.NoError(t, err)
			expectedPools := 1
			if change == "pool reset" {
				expectedPools = 2
				require.False(t, rerouted, "a reset replaces the acquired connection's pool")
				require.Same(t, primary, selected)
			} else {
				require.True(t, rerouted, "the retained pool still qualifies after acquisition")
				require.Same(t, physical[0], selected)
			}
			require.Len(t, physical, expectedPools)
			_, selected, _, rerouted, err = r.acquireForCheckout(context.Background(), request)
			require.NoError(t, err)
			require.True(t, rerouted)
			require.Same(t, physical[expectedPools-1], selected)
		})
	}
}
