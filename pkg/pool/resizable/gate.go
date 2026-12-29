// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package resizable

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const acquireRetryInterval = 10 * time.Millisecond

// resizableGate is a dynamically resizable semaphore for all physical
// connections belonging to one physical pgx instance. A slot remains reserved
// while a connection is being constructed, is idle or acquired, and is
// cleaning up. Slots are released by the exact socket a dial produced, so a
// closed transport frees capacity once, whatever hook reports the closure.
type resizableGate struct {
	mu             sync.Mutex
	limit          int32
	totalOpenConns int32
	// numConnsRetiring prevents concurrent releases from selecting more than the excess.
	numConnsRetiring int32
	// sockets maps each backend to the socket that reserved its slot.
	sockets map[*pgconn.PgConn]*budgetConn
	// availabilitySignal is the channel each blocked acquisition waits on.
	availabilitySignal chan struct{}
}

func newResizableGate(limit int32) (*resizableGate, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("connection limit must be positive: %d", limit)
	}
	return &resizableGate{
		limit:              limit,
		sockets:            make(map[*pgconn.PgConn]*budgetConn),
		availabilitySignal: make(chan struct{}),
	}, nil
}

// reserve accounts for one backend socket immediately before its transport is
// dialed. Holding the lock across the check and increment prevents concurrent
// constructors from exceeding the limit.
func (g *resizableGate) reserve() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.totalOpenConns >= g.limit {
		return errVirtualConnectionLimit
	}
	g.totalOpenConns++
	return nil
}

// hasCapacity is only an acquisition hint. The dialer still reserves capacity
// atomically, since another caller can consume it before construction starts.
func (g *resizableGate) hasCapacity() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.totalOpenConns < g.limit
}

// register maps a finished dial to its backend so release and close hooks can
// settle that socket's slot.
func (g *resizableGate) register(backend *pgconn.PgConn, socket *budgetConn) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !socket.closed {
		socket.backend = backend
		g.sockets[backend] = socket
	}
}

// retireBackend selects a connection's socket for retirement. It reports
// whether the connection must be destroyed; forced selection happens when the
// caller already decided to close, so the slot stays reserved until the socket
// actually closes.
func (g *resizableGate) retireBackend(c *pgx.Conn, force bool) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.sockets[c.PgConn()].retireLocked(force)
}

// resize changes the maximum number of physical connections. Existing
// connections above a smaller limit retain their slots until they close.
func (g *resizableGate) resize(limit int32) error {
	if limit <= 0 {
		return fmt.Errorf("connection limit must be positive: %d", limit)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	previousLimit := g.limit
	g.limit = limit
	if g.limit > previousLimit {
		g.wakeWaiters()
	}
	return nil
}

// notifyIdleConnAvailability wakes acquisitions when an existing connection
// becomes idle even though the number of physical connections did not change.
func (g *resizableGate) notifyIdleConnAvailability() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.wakeWaiters()
}

// needsRetirement excludes connections whose cleanup is already pending.
func (g *resizableGate) needsRetirement() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.totalOpenConns-g.numConnsRetiring > g.limit
}

// wait returns on an availability hint or a bounded retry. The retry covers
// pgxpool publishing an idle connection after AfterRelease and constructor
// paths that publish idle connections without calling AfterRelease.
func (g *resizableGate) wait(ctx context.Context, availability <-chan struct{}) error {
	timer := time.NewTimer(acquireRetryInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-availability:
		return nil
	case <-timer.C:
		return nil
	}
}

// wakeWaiters closes the channel held by blocked Acquire calls, then creates a
// channel for later blocked calls. The caller must hold g.mu to prevent
// concurrent reads or closes.
func (g *resizableGate) wakeWaiters() {
	close(g.availabilitySignal)
	g.availabilitySignal = make(chan struct{})
}

func (g *resizableGate) getLimit() int32 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.limit
}

func (g *resizableGate) getTotalOpenConns() int32 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.totalOpenConns
}

func (g *resizableGate) getNumConnsRetiring() int32 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.numConnsRetiring
}

// getAvailabilitySignal returns the channel a blocked Acquire call should wait on.
// Callers capture it before trying pgxpool.Acquire so they cannot miss a
// connection becoming idle between those two operations.
func (g *resizableGate) getAvailabilitySignal() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.availabilitySignal
}
