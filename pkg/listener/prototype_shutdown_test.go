// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package listener

import (
	"context"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

// Prototype: force cancellation between accepting a connection and registering its session.
func TestPrototypeShutdownWaitsForStartup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		engine, _, _, err := newTestListener(ctx)
		require.NoError(t, err)
		require.NoError(t, engine.Close())
		server, client := net.Pipe()
		defer client.Close()
		ln := &prototypeListener{conns: make(chan net.Conn, 1), done: make(chan struct{})}
		ln.conns <- server
		engine.ln = ln

		inFactory := make(chan struct{})
		finishFactory := make(chan struct{})
		release := engine.cfg.Hooks.NewSession
		engine.cfg.Hooks.NewSession = func(cfg SessionConfig[struct{}]) (Session, error) {
			close(inFactory)
			<-finishFactory
			return release(cfg)
		}
		registered := false
		register := engine.cfg.Hooks.Lifecycle.Register
		engine.cfg.Hooks.Lifecycle.Register = func(session Session) {
			register(session)
			registered = true
		}
		waited := make(chan bool, 1)
		engine.cfg.Hooks.Lifecycle.WaitAll = func() { waited <- registered }
		done := make(chan error, 1)
		go func() { done <- engine.Run() }()

		frontend := pgproto3.NewFrontend(client, client)
		frontend.Send(&pgproto3.StartupMessage{
			ProtocolVersion: pgproto3.ProtocolVersionNumber,
			Parameters:      map[string]string{"user": "testuser", "database": "testdb"},
		})
		require.NoError(t, frontend.Flush())
		for {
			message, err := frontend.Receive()
			require.NoError(t, err)
			if _, ok := message.(*pgproto3.ReadyForQuery); ok {
				break
			}
		}
		<-inFactory
		cancel()
		synctest.Wait()
		close(finishFactory)
		require.NoError(t, <-done)
		require.True(t, <-waited, "WaitAll ran before the accepted session registered")
	})
}

func TestPrototypeShutdownUnblocksStartupWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		engine, _, _, err := newTestListener(ctx)
		require.NoError(t, err)
		require.NoError(t, engine.Close())
		server, client := net.Pipe()
		defer client.Close()
		ln := &prototypeListener{conns: make(chan net.Conn, 1), done: make(chan struct{})}
		serverClosed := make(chan struct{})
		ln.conns <- &prototypeCloseConn{Conn: server, closed: serverClosed}
		engine.ln = ln
		registered := false
		engine.cfg.Hooks.Lifecycle.Register = func(Session) { registered = true }
		done := make(chan error, 1)
		go func() { done <- engine.Run() }()

		frontend := pgproto3.NewFrontend(client, client)
		frontend.Send(&pgproto3.StartupMessage{
			ProtocolVersion: pgproto3.ProtocolVersionNumber,
			Parameters:      map[string]string{"user": "testuser", "database": "testdb"},
		})
		require.NoError(t, frontend.Flush())
		// The client sends startup but does not read the server's response.
		synctest.Wait()
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
			require.False(t, registered)
			select {
			case <-serverClosed:
			default:
				t.Fatal("shutdown returned with a startup write still blocked")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("shutdown blocked on a startup write")
		}
	})
}

type prototypeCloseConn struct {
	net.Conn
	closed chan struct{}
}

func (c *prototypeCloseConn) Close() error {
	err := c.Conn.Close()
	close(c.closed)
	return err
}

type prototypeListener struct {
	conns chan net.Conn
	done  chan struct{}
}

func (l *prototypeListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *prototypeListener) Close() error {
	close(l.done)
	return nil
}

func (l *prototypeListener) Addr() net.Addr { return nil }
