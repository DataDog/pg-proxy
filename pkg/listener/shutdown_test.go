// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package listener

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"testing"
	"testing/synctest"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

func TestShutdownWaitsForAcceptedStartupToRegister(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		engine, _, _, err := newTestListener(ctx)
		require.NoError(t, err)
		require.NoError(t, engine.Close())
		server, client := net.Pipe()
		defer client.Close()
		ln := &shutdownTestListener{conns: make(chan net.Conn, 1), done: make(chan struct{})}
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

func TestShutdownCancelsTLSCertificateLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		engine, _, _, err := newTestListener(ctx)
		require.NoError(t, err)
		require.NoError(t, engine.Close())
		server, client := net.Pipe()
		defer client.Close()
		ln := &shutdownTestListener{conns: make(chan net.Conn, 1), done: make(chan struct{})}
		ln.conns <- server
		engine.ln = ln

		started := make(chan struct{})
		unblock := make(chan struct{})
		defer close(unblock)
		engine.cfg.TLSConfig = &tls.Config{GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			close(started)
			select {
			case <-hello.Context().Done():
				return nil, hello.Context().Err()
			case <-unblock:
				return nil, context.Canceled
			}
		}}
		done := make(chan error, 1)
		go func() { done <- engine.Run() }()
		requestSSL(t, client, 'S')
		go func() { _ = tls.Client(client, &tls.Config{ServerName: "localhost"}).HandshakeContext(t.Context()) }()
		<-started
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			require.NoError(t, err)
		default:
			t.Fatal("shutdown is still waiting on the TLS certificate lookup")
		}
	})
}

func TestShutdownClosesBlockedStartupImmediately(t *testing.T) {
	for _, phase := range []string{"read", "write", "load-shed read"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				engine, admission, shedder, err := newTestListener(ctx)
				require.NoError(t, err)
				shedder.active.Store(phase == "load-shed read")
				require.NoError(t, engine.Close())
				server, client := net.Pipe()
				defer client.Close()
				ln := &shutdownTestListener{conns: make(chan net.Conn, 1), done: make(chan struct{})}
				ln.conns <- server
				engine.ln = ln
				engine.cfg.Hooks.Lifecycle.Register = func(Session) { t.Error("blocked startup registered a session") }
				done := make(chan error, 1)
				go func() { done <- engine.Run() }()

				if phase == "write" {
					// Send startup but leave the server blocked writing its response.
					_, err = client.Write(startupPacket(t))
					require.NoError(t, err)
				}
				synctest.Wait()
				cancel()
				// Wait for runnable work without advancing the fake clock.
				synctest.Wait()
				select {
				case err := <-done:
					require.NoError(t, err)
				default:
					t.Fatal("shutdown is still waiting on blocked startup I/O")
				}
				_, err = client.Read(make([]byte, 1))
				require.ErrorIs(t, err, io.EOF)
				require.Zero(t, admission.GetGlobalCount())
			})
		})
	}
}

type shutdownTestListener struct {
	conns chan net.Conn
	done  chan struct{}
}

func (l *shutdownTestListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *shutdownTestListener) Close() error {
	close(l.done)
	return nil
}

func (l *shutdownTestListener) Addr() net.Addr { return nil }
