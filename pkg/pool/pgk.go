// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

// PGKPoolConfig configures a dynamically discovered direct pool.
type PGKPoolConfig struct {
	Direct *DirectRuntime
	// SyncStandby optionally enables read fallback while no leader is healthy.
	SyncStandby *SyncStandbyConfig
	// Discover returns retained addresses after the discovery source has applied
	// its policy for transient lookup failures. HealthState supplies that policy
	// for the application's shared health worker.
	Discover    func() []string
	NewInstance func(string) PostgresInstance
	// RegisterInstance optionally prepares and publishes an instance atomically with resizing.
	RegisterInstance  func(string, PostgresInstance) error
	HealthUpdates     HealthUpdates
	ReadReplica       bool
	RunSetupWithRetry func(func() error)
	Resolved          func(string)
	// SetupFinished observes each periodic setup attempt, including retries.
	// Initial construction does not emit this event.
	SetupFinished   func(time.Duration)
	LeaderChanged   func(string, string)
	LeaderUnchanged func(string)
	Close           func()
	Initialize      bool
	Start           bool
}

// PGKPool manages a dynamically discovered set of PostgreSQL instances.
//
// TODO: Consider renaming this to DiscoveredDirectPool in a follow-up API RFC.
// PGK is one discovery-policy adapter; the runtime itself is generic.
type PGKPool struct {
	*DirectRuntime
	discover          func() []string
	newInstance       func(string) PostgresInstance
	registerInstance  func(string, PostgresInstance) error
	healthUpdates     HealthUpdates
	readReplica       bool
	runSetupWithRetry func(func() error)
	resolved          func(string)
	setupFinished     func(time.Duration)
	leaderChanged     func(string, string)
	leaderUnchanged   func(string)
	closeAdapter      func()

	lastLeader  string
	lastHealthy []string

	standbyMu         sync.Mutex
	syncStandby       *SyncStandbyConfig
	cachedPrimary     SQLHealthCheckResult
	leaderHealthy     bool
	standbyPool       Pool
	standbyAddress    string
	standbyGeneration uint64
	standbyClosed     bool
}

// NewPGKPool creates and initializes a discovered direct pool.
func NewPGKPool(cfg PGKPoolConfig) *PGKPool {
	pool := &PGKPool{
		DirectRuntime:     cfg.Direct,
		discover:          cfg.Discover,
		newInstance:       cfg.NewInstance,
		registerInstance:  cfg.RegisterInstance,
		healthUpdates:     cfg.HealthUpdates,
		readReplica:       cfg.ReadReplica,
		runSetupWithRetry: cfg.RunSetupWithRetry,
		resolved:          cfg.Resolved,
		setupFinished:     cfg.SetupFinished,
		leaderChanged:     cfg.LeaderChanged,
		leaderUnchanged:   cfg.LeaderUnchanged,
		closeAdapter:      cfg.Close,
	}
	if !cfg.ReadReplica && cfg.SyncStandby != nil {
		config := *cfg.SyncStandby
		pool.syncStandby = &config
	}
	if cfg.Initialize {
		_ = pool.Setup()
	}
	if cfg.Start {
		go pool.run()
	}
	return pool
}

// Setup reconciles discovery, health, selection state, and stale instances.
func (p *PGKPool) Setup() error {
	_, _ = p.StandbyHealth()
	addresses := p.discover()
	current := make(map[string]bool, len(addresses))
	for _, address := range addresses {
		current[address] = true
		if p.resolved != nil {
			p.resolved(address)
		}
		if _, ok := p.State().Load(address); !ok {
			instance := p.newInstance(address)
			if p.registerInstance != nil {
				if err := p.registerInstance(address, instance); err != nil {
					instance.Close()
					return fmt.Errorf("register instance %s: %w", address, err)
				}
			} else {
				p.State().Store(address, instance)
			}
		}
	}

	p.CheckHealth()
	healthy := p.RefreshHealthy()
	p.reportLeader(healthy)
	p.cleanup(current, healthy)
	if len(healthy) == 0 {
		return errors.New("no valid ips found")
	}
	return nil
}

// SetupWithRetry applies the host retry adapter around Setup.
func (p *PGKPool) SetupWithRetry() {
	setup := func() error {
		start := time.Now()
		err := p.Setup()
		if p.setupFinished != nil {
			p.setupFinished(time.Since(start))
		}
		return err
	}
	if p.runSetupWithRetry == nil {
		_ = setup()
		return
	}
	p.runSetupWithRetry(setup)
}

// cleanup removes instances that are no longer accessible.
// An instance is removed if it is absent from the discovery source's retained
// addresses and is no longer healthy. If there are no healthy addresses, the last
// known healthy addresses are retained. This handles Fabric removing an IP from
// DNS while that instance can still serve queries. In a leader cluster, where
// at most one instance is healthy, it prevents prematurely removing the leader
// when DNS no longer returns it and Patroni is temporarily unresponsive.
func (p *PGKPool) cleanup(current map[string]bool, healthy []string) {
	if len(healthy) > 0 {
		p.lastHealthy = slices.Clone(healthy)
	}
	p.State().Range(func(address string, instance PostgresInstance) bool {
		if !current[address] && !slices.Contains(p.lastHealthy, address) {
			instance.Close()
			p.State().Delete(address)
		}
		return true
	})
}

func (p *PGKPool) reportLeader(healthy []string) {
	if p.readReplica || len(healthy) == 0 {
		return
	}
	next := healthy[0]
	if p.lastLeader != "" {
		if p.lastLeader != next && p.leaderChanged != nil {
			p.leaderChanged(p.lastLeader, next)
		} else if p.lastLeader == next && p.leaderUnchanged != nil {
			p.leaderUnchanged(next)
		}
	}
	p.lastLeader = next
}

func (p *PGKPool) run() {
	for {
		select {
		case _, ok := <-p.healthUpdates:
			if !ok {
				return
			}
			p.SetupWithRetry()
		case <-p.Done():
			return
		}
	}
}

// ClosePools closes instances and releases the discovery adapter.
func (p *PGKPool) ClosePools() {
	p.standbyMu.Lock()
	p.standbyClosed = true
	p.retireStandbyLocked()
	p.standbyMu.Unlock()
	p.DirectRuntime.ClosePools()
	if p.closeAdapter != nil {
		p.closeAdapter()
	}
}

// SyncStandbyConfig enables experimental read fallback on a primary PGK pool.
type SyncStandbyConfig struct {
	Health func() HealthStateSnapshot
	// NewPool constructs a fresh pool for this address using the primary's
	// database and credentials. It must return promptly and allow standby connections.
	NewPool func(string) Pool
}

// StandbySource supplies health observations and manages dedicated standby pools.
// Pool selection and acquisition checks belong to the backend's PoolSelector.
type StandbySource interface {
	StandbyHealth() (HealthStateSnapshot, SQLHealthCheckResult)
	// StandbyPool returns a pool and its nonzero generation. An empty address
	// retires the pool; a later pool has a different generation, even at the same IP.
	StandbyPool(address string) (Pool, uint64)
}

// StandbySourceFor finds the optional standby source behind a composed pool.
func StandbySourceFor(p any) StandbySource {
	if provider, ok := p.(interface{ StandbySource() StandbySource }); ok {
		return provider.StandbySource()
	}
	return nil
}

// StandbySource exposes standby support when enabled on a primary PGK pool.
func (p *PGKPool) StandbySource() StandbySource {
	if p.syncStandby == nil || p.syncStandby.Health == nil || p.syncStandby.NewPool == nil {
		return nil
	}
	return p
}

// StandbyHealth caches the unique healthy leader's SQL observation for an outage.
func (p *PGKPool) StandbyHealth() (HealthStateSnapshot, SQLHealthCheckResult) {
	p.standbyMu.Lock()
	defer p.standbyMu.Unlock()
	if p.standbyClosed || p.StandbySource() == nil {
		return HealthStateSnapshot{}, SQLHealthCheckResult{}
	}
	snapshot := p.syncStandby.Health()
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
	p.leaderHealthy = healthy > 0
	if p.leaderHealthy {
		// Recovery may change membership and WAL history; replace the cached baseline.
		p.cachedPrimary = SQLHealthCheckResult{}
		if healthy == 1 {
			p.cachedPrimary = primary
		}
		p.retireStandbyLocked()
	}
	return snapshot, p.cachedPrimary
}

// StandbyPool manages the dedicated pool for an address selected from StandbyHealth.
func (p *PGKPool) StandbyPool(address string) (Pool, uint64) {
	p.standbyMu.Lock()
	defer p.standbyMu.Unlock()
	if p.standbyClosed || p.StandbySource() == nil || p.leaderHealthy || address == "" {
		p.retireStandbyLocked()
		return nil, 0
	}
	if p.standbyPool != nil && p.standbyAddress == address {
		return p.standbyPool, p.standbyGeneration
	}
	p.retireStandbyLocked()
	if standby := p.syncStandby.NewPool(address); standby != nil {
		p.standbyPool = standby
		p.standbyAddress = address
		p.standbyGeneration++
		return standby, p.standbyGeneration
	}
	return nil, 0
}

func (p *PGKPool) retireStandbyLocked() {
	if p.standbyPool != nil {
		standby := p.standbyPool
		p.standbyPool = nil
		p.standbyAddress = ""
		// Close may wait for transactions that still hold connections.
		go standby.Close()
	}
}

// Reset resets primary connections and retires any standby connections.
func (p *PGKPool) Reset() {
	p.DirectRuntime.Reset()
	p.standbyMu.Lock()
	defer p.standbyMu.Unlock()
	p.retireStandbyLocked()
}
