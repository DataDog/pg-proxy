// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package resizable

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var errVirtualConnectionLimit = errors.New("virtual connection limit reached")

// budgetConn represents one reserved backend dial, then the exact net.Conn
// returned by that dial. Its retirement state is protected by the gate mutex.
type budgetConn struct {
	net.Conn
	gate             *resizableGate
	backend          *pgconn.PgConn
	closeMu          sync.Mutex
	retiring, closed bool
	// handoff is set while a user AfterNetConnect hook runs: Close then only
	// closes the transport so a replacement can inherit the reservation.
	handoff, handoffClosed bool
}

func (c *budgetConn) retire(force bool) bool {
	g := c.gate
	g.mu.Lock()
	defer g.mu.Unlock()
	return c.retireLocked(force)
}

func (c *budgetConn) retireLocked(force bool) bool {
	if c == nil || c.closed || c.retiring {
		return true
	}
	g := c.gate
	if !force && g.totalOpenConns-g.numConnsRetiring <= g.limit {
		g.hint()
		return false
	}
	c.retiring = true
	g.numConnsRetiring++
	return true
}
func (c *budgetConn) refund() {
	g := c.gate
	g.mu.Lock()
	defer g.mu.Unlock()
	c.closed = true
	delete(g.sockets, c.backend)
	g.totalOpenConns--
	if c.retiring {
		g.numConnsRetiring--
	}
	g.hint()
}
func (c *budgetConn) Close() error {
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	if c.handoff {
		// An AfterNetConnect hook may replace this transport; the reservation
		// waits for the handoff so the successor inherits it without a gap.
		if c.handoffClosed {
			return net.ErrClosed
		}
		c.handoffClosed = true
		return c.Conn.Close()
	}
	if c.closed {
		return net.ErrClosed
	}
	c.retire(true)
	// pgconn discards the transport once Close returns, whatever its error.
	err := c.Conn.Close()
	c.refund()
	return err
}

func installHooks(config *pgxpool.Config, gate *resizableGate) {
	before := config.BeforeConnect
	config.BeforeConnect = func(ctx context.Context, cfg *pgx.ConnConfig) error {
		if before != nil {
			if err := before(ctx, cfg); err != nil {
				return err
			}
		}
		cfg.Tracer = newConnectionTracer(cfg.Tracer, gate)
		return nil
	}
	afterRelease := config.AfterRelease
	config.AfterRelease = func(c *pgx.Conn) bool {
		keep := afterRelease == nil || afterRelease(c)
		return !gate.retireBackend(c, !keep)
	}
	// pgx calls ShouldPing once it holds a resource, before any ping or
	// PrepareConn. An idle checkout's grant stops counting here, not on return.
	shouldPing := config.ShouldPing
	config.ShouldPing = func(ctx context.Context, params pgxpool.ShouldPingParams) bool {
		if a, ok := ctx.Value(admissionKey{}).(*admission); ok {
			gate.settle(a)
		}
		if shouldPing != nil {
			return shouldPing(ctx, params)
		}
		return params.IdleDuration > time.Second
	}
	beforeClose := config.BeforeClose
	config.BeforeClose = func(c *pgx.Conn) {
		// pgxpool destroys an expired idle connection before ShouldPing can
		// settle its grant. Settling checkouts already inside pgx keeps that
		// retry from hiding idle backends from parked waiters.
		gate.settleInside()
		gate.retireBackend(c, true)
		if beforeClose != nil {
			beforeClose(c)
		}
	}
}

// pgx passes TraceConnectStart a private config copy. Wrap the final dialer,
// after both BeforeConnect and the caller's tracer have seen that copy.
func (gate *resizableGate) wrapDials(cfg *pgx.ConnConfig, attempt *connectAttempt) {
	dial := cfg.DialFunc
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if ctx.Value(connectKey{}) != attempt || attempt.established.Load() {
			return dial(ctx, network, addr)
		}
		grant, _ := ctx.Value(admissionKey{}).(*admission)
		if err := gate.reserve(grant); err != nil {
			return nil, err
		}
		c := &budgetConn{gate: gate}
		conn, err := dial(ctx, network, addr)
		if err != nil {
			c.refund()
			return nil, err
		}
		c.Conn = conn
		attempt.socket = c
		return c, nil
	}
	// A user hook may itself send a CancelRequest using the supplied context.
	if validate := cfg.ValidateConnect; validate != nil {
		cfg.ValidateConnect = func(ctx context.Context, c *pgconn.PgConn) error {
			return validate(context.WithValue(ctx, connectKey{}, (*connectAttempt)(nil)), c)
		}
	}
	// A hook may close the dialed transport and return another; the successor
	// inherits the reservation so the socket stays counted until it closes.
	if afterNet := cfg.Config.AfterNetConnect; afterNet != nil {
		cfg.Config.AfterNetConnect = func(ctx context.Context, config *pgconn.Config, conn net.Conn) (net.Conn, error) {
			if ctx.Value(connectKey{}) != attempt || attempt.established.Load() {
				return afterNet(ctx, config, conn)
			}
			socket := attempt.socket
			if socket == nil {
				return afterNet(ctx, config, conn)
			}
			socket.closeMu.Lock()
			socket.handoff = true
			socket.closeMu.Unlock()
			result, err := afterNet(ctx, config, conn)
			socket.closeMu.Lock()
			defer socket.closeMu.Unlock()
			socket.handoff = false
			if err != nil {
				// pgconn closes the transport on this path; a hook that already
				// closed it keeps the reservation until that close settles it.
				return nil, err
			}
			switch {
			case result == nil:
				// pgconn would use a nil transport; fail the dial instead.
				if socket.handoffClosed {
					socket.refund()
				}
				return nil, errors.New("AfterNetConnect returned a nil connection")
			case result == conn:
				return conn, nil
			}
			if successor, ok := result.(*budgetConn); ok && successor.gate == socket.gate {
				// The hook dialed through the wrapped dialer: that socket has its
				// own reservation, and the dialer already made it this attempt's
				// socket. pgconn abandons the original, so settle it here.
				if !socket.handoffClosed {
					_ = socket.Conn.Close()
				}
				socket.refund()
				return successor, nil
			}
			if socket.handoffClosed {
				// The hook closed the original: the replacement inherits the
				// reservation, and the spent original can never refund twice.
				socket.closed = true
				successor := &budgetConn{gate: socket.gate, Conn: result}
				attempt.socket = successor
				return successor, nil
			}
			// The hook returned a wrapper or replacement while the original
			// transport is still open: keep the reservation on this socket,
			// whose close still releases it through the wrapper.
			return result, nil
		}
	}
	after := cfg.Config.AfterConnect
	cfg.Config.AfterConnect = func(ctx context.Context, c *pgconn.PgConn) error {
		if ctx.Value(connectKey{}) == attempt {
			attempt.established.Store(true)
			gate.register(c, attempt.socket)
		}
		if after != nil {
			return after(ctx, c)
		}
		return nil
	}
}

func (g *resizableGate) register(backend *pgconn.PgConn, socket *budgetConn) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !socket.closed {
		socket.backend = backend
		g.sockets[backend] = socket
	}
}

func (g *resizableGate) retireBackend(c *pgx.Conn, force bool) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.sockets[c.PgConn()].retireLocked(force)
}
