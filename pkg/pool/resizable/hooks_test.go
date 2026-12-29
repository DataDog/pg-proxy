// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package resizable

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestEffectiveDialerChargesBackendOnly(t *testing.T) {
	g := testGate(t, 1)
	cfg := testConfig(t, 4)
	dialErr := errors.New("dial failed")
	calls := 0
	cfg.BeforeConnect = func(_ context.Context, c *pgx.ConnConfig) error {
		c.DialFunc = func(context.Context, string, string) (net.Conn, error) {
			calls++
			if calls == 1 {
				return nil, dialErr
			}
			a, b := net.Pipe()
			t.Cleanup(func() { _ = b.Close() })
			return a, nil
		}
		return nil
	}
	installHooks(cfg, g)
	c := cfg.ConnConfig.Copy()
	require.NoError(t, cfg.BeforeConnect(t.Context(), c))
	require.Zero(t, g.getTotalOpenConns())
	establish := c.Tracer.(pgx.ConnectTracer).TraceConnectStart(t.Context(), pgx.TraceConnectStartData{ConnConfig: c})
	_, err := c.DialFunc(establish, "tcp", "localhost")
	require.ErrorIs(t, err, dialErr)
	require.Zero(t, g.getTotalOpenConns())
	backend, err := c.DialFunc(establish, "tcp", "localhost")
	require.NoError(t, err)
	require.EqualValues(t, 1, g.getTotalOpenConns())
	_, err = c.DialFunc(establish, "tcp", "localhost")
	require.ErrorIs(t, err, errVirtualConnectionLimit)
	require.Equal(t, 2, calls)
	// The dialer the caller configured before hook installation stays
	// untouched for contexts outside this attempt.
	control, err := c.DialFunc(t.Context(), "tcp", "localhost")
	require.NoError(t, err)
	require.NoError(t, control.Close())
	require.EqualValues(t, 1, g.getTotalOpenConns())
	require.NoError(t, backend.Close())
	require.ErrorIs(t, backend.Close(), net.ErrClosed)
	require.Zero(t, g.getTotalOpenConns())
	require.Zero(t, g.getNumConnsRetiring())
}

type dialChoosingTracer struct {
	queryOnlyTracer
	dial pgconn.DialFunc
}

func (t *dialChoosingTracer) TraceConnectStart(_ context.Context, data pgx.TraceConnectStartData) context.Context {
	data.ConnConfig.DialFunc = t.dial
	return context.Background()
}
func (*dialChoosingTracer) TraceConnectEnd(context.Context, pgx.TraceConnectEndData) {}

func TestConnectTracerCanChooseDialerAndContext(t *testing.T) {
	g := testGate(t, 1)
	cfg := testConfig(t, 1)
	local, peer := net.Pipe()
	defer peer.Close()
	defer local.Close()
	cfg.ConnConfig.Tracer = &dialChoosingTracer{dial: func(context.Context, string, string) (net.Conn, error) { return local, nil }}
	installHooks(cfg, g)
	c := cfg.ConnConfig.Copy()
	require.NoError(t, cfg.BeforeConnect(t.Context(), c))
	ctx := c.Tracer.(pgx.ConnectTracer).TraceConnectStart(t.Context(), pgx.TraceConnectStartData{ConnConfig: c})
	conn, err := c.DialFunc(ctx, "tcp", "unused")
	require.NoError(t, err)
	require.Same(t, local, conn.(*budgetConn).Conn)
	require.EqualValues(t, 1, g.getTotalOpenConns())
	require.NoError(t, conn.Close())
}

type blockedClose struct {
	net.Conn
	entered, permit chan struct{}
}

func (c *blockedClose) Close() error { close(c.entered); <-c.permit; return c.Conn.Close() }

func TestClosingSocketStillConsumesBudget(t *testing.T) {
	g := testGate(t, 2)
	c := testSocket(t, g)
	survivor := testSocket(t, g)
	b := &blockedClose{c.Conn, make(chan struct{}), make(chan struct{})}
	c.Conn = b
	done := make(chan error, 1)
	go func() { done <- c.Close() }()
	<-b.entered
	require.NoError(t, g.resize(1))
	g.mu.Lock()
	kept := survivor.retireLocked(false)
	g.mu.Unlock()
	require.False(t, kept)
	require.ErrorIs(t, g.reserve(), errVirtualConnectionLimit)
	require.EqualValues(t, 2, g.getTotalOpenConns())
	close(b.permit)
	require.NoError(t, <-done)
	require.EqualValues(t, 1, g.getTotalOpenConns())
	require.Zero(t, g.getNumConnsRetiring())
}

func TestBeforeConnectRejectionPreserved(t *testing.T) {
	g := testGate(t, 1)
	cfg := testConfig(t, 2)
	want := errors.New("rejected")
	cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error { return want }
	installHooks(cfg, g)
	require.ErrorIs(t, cfg.BeforeConnect(t.Context(), cfg.ConnConfig.Copy()), want)
	require.Zero(t, g.getTotalOpenConns())
}

type failingClose struct{ net.Conn }

func (c failingClose) Close() error { _ = c.Conn.Close(); return errShutdown }

var errShutdown = errors.New("transport shutdown failed")

func TestCloseErrorStillRefundsSocket(t *testing.T) {
	g := testGate(t, 1)
	c := testSocket(t, g)
	c.Conn = failingClose{c.Conn}
	require.ErrorIs(t, c.Close(), errShutdown)
	require.Zero(t, g.getTotalOpenConns())
	require.ErrorIs(t, c.Close(), net.ErrClosed)
	require.Zero(t, g.getTotalOpenConns())
	require.NoError(t, g.reserve())
}

func TestAfterNetConnectReplacementKeepsBudget(t *testing.T) {
	for _, mode := range []string{"replacement", "wrapper", "hook_error"} {
		t.Run(mode, func(t *testing.T) {
			g := testGate(t, 1)
			cfg := testConfig(t, 2)
			cfg.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
				a, b := net.Pipe()
				t.Cleanup(func() { _ = b.Close() })
				return a, nil
			}
			hookErr := errors.New("tunnel setup failed")
			cfg.ConnConfig.Config.AfterNetConnect = func(_ context.Context, _ *pgconn.Config, conn net.Conn) (net.Conn, error) {
				switch mode {
				case "wrapper":
					// The original transport stays open beneath a wrapper.
					return struct{ net.Conn }{conn}, nil
				case "hook_error":
					_ = conn.Close()
					return nil, hookErr
				default:
					_ = conn.Close()
					a, b := net.Pipe()
					t.Cleanup(func() { _ = b.Close() })
					return a, nil
				}
			}
			installHooks(cfg, g)
			c := cfg.ConnConfig.Copy()
			require.NoError(t, cfg.BeforeConnect(t.Context(), c))
			establish := c.Tracer.(pgx.ConnectTracer).TraceConnectStart(t.Context(), pgx.TraceConnectStartData{ConnConfig: c})
			dialed, err := c.DialFunc(establish, "tcp", "localhost")
			require.NoError(t, err)
			require.EqualValues(t, 1, g.getTotalOpenConns())
			attempt := establish.Value(connectKey{}).(*connectAttempt)

			transport, err := c.Config.AfterNetConnect(establish, &c.Config, dialed)
			if mode == "hook_error" {
				// pgconn closes the returned transport on the error path, so
				// the handoff must hand back a closable one.
				require.ErrorIs(t, err, hookErr)
				require.Same(t, dialed, transport, "hook error must return a closable transport")
				require.NoError(t, transport.Close())
				require.EqualValues(t, 0, g.getTotalOpenConns())
				return
			}
			require.NoError(t, err)
			// At a limit of one, the socket stays counted through the handoff.
			require.ErrorIs(t, g.reserve(), errVirtualConnectionLimit)
			require.EqualValues(t, 1, g.getTotalOpenConns())
			if mode == "replacement" {
				// The replacement inherits the reservation and this attempt's
				// registration, so the pool neither dials past the limit nor
				// discards the backend on release.
				require.NotSame(t, dialed, transport)
				require.Same(t, attempt.socket, transport)
				require.NoError(t, transport.Close())
				require.EqualValues(t, 0, g.getTotalOpenConns())
				require.ErrorIs(t, dialed.Close(), net.ErrClosed)
				require.EqualValues(t, 0, g.getTotalOpenConns())
			} else {
				// The reservation stays on the original under the wrapper.
				require.Same(t, attempt.socket, dialed)
				require.NoError(t, transport.Close())
				require.EqualValues(t, 0, g.getTotalOpenConns())
			}
			require.NoError(t, g.reserve())
		})
	}
}
