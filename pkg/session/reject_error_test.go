// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/pkg/link"
	"github.com/DataDog/pg-proxy/pkg/listennotify"
)

// rejectingBackend fails Checkout with checkoutErr while one is set, then
// behaves like the Backend it wraps.
type rejectingBackend struct {
	Backend
	checkoutErr atomic.Pointer[error]
	rejections  atomic.Int32
}

func (b *rejectingBackend) rejectWith(err error) {
	if err == nil {
		b.checkoutErr.Store(nil)
		return
	}
	b.checkoutErr.Store(&err)
}

func (b *rejectingBackend) Checkout(ctx context.Context, req LinkRequest) (AcquiredLink, error) {
	if err := b.checkoutErr.Load(); err != nil {
		b.rejections.Add(1)
		return AcquiredLink{}, *err
	}
	return b.Backend.Checkout(ctx, req)
}

// Unwrap lets the session find the wrapped backend's LISTEN/NOTIFY broker.
func (b *rejectingBackend) Unwrap() Backend { return b.Backend }

func countMetric(calls []metricCall, name string) float64 {
	var total float64
	for _, call := range calls {
		if call.name == name {
			total += call.value
		}
	}
	return total
}

// TestSessionRejectError: a RejectError from Checkout, wrapped or not, is
// answered with an ERROR and the session stays usable, with query load
// shedding on and off.
func TestSessionRejectError(t *testing.T) {
	sendSimple := func(c *pgproto3.Frontend, _ bool) {
		c.Send(&pgproto3.Query{String: "SELECT 1"})
	}
	// The rejected attempts reuse a statement name: a rejected Parse must leave
	// nothing behind. The attempt that reaches the test link uses the unnamed
	// statement, because that link cannot record a named one.
	sendExtended := func(c *pgproto3.Frontend, rejected bool) {
		name := ""
		if rejected {
			name = "s1"
		}
		c.Send(&pgproto3.Parse{Name: name, Query: "SELECT 1"})
		c.Send(&pgproto3.Bind{PreparedStatement: name})
		c.Send(&pgproto3.Execute{})
		c.Send(&pgproto3.Sync{})
	}
	cause := errors.New("pin store at db.example.com is failing over")

	for _, tc := range []struct {
		name        string
		send        func(c *pgproto3.Frontend, rejected bool)
		checkoutErr error
		wantCode    string
	}{
		{
			name:        "simple query",
			send:        sendSimple,
			checkoutErr: &RejectError{Code: pgerrcode.SerializationFailure, Message: "try again", Cause: cause},
			wantCode:    pgerrcode.SerializationFailure,
		},
		{
			name:        "extended query",
			send:        sendExtended,
			checkoutErr: &RejectError{Code: pgerrcode.SerializationFailure, Message: "try again", Cause: cause},
			wantCode:    pgerrcode.SerializationFailure,
		},
		{
			name:        "wrapped",
			send:        sendExtended,
			checkoutErr: fmt.Errorf("checkout: %w", &RejectError{Code: pgerrcode.SerializationFailure, Message: "try again", Cause: cause}),
			wantCode:    pgerrcode.SerializationFailure,
		},
		{
			name:        "empty code",
			send:        sendSimple,
			checkoutErr: &RejectError{Message: "try again", Cause: cause},
			wantCode:    pgerrcode.InternalError,
		},
	} {
		for _, loadShedding := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/load_shedding_%t", tc.name, loadShedding), func(t *testing.T) {
				metrics := &recordingSessionMetrics{}
				var backend *rejectingBackend
				session, client, postgres, closeSession := newRunningTestSession(t, func(cfg *Config) {
					backend = &rejectingBackend{Backend: cfg.Backend}
					cfg.Backend = backend
					cfg.QueryLoadShedding = loadShedding
					cfg.Metrics = metrics
				})
				defer closeSession()
				backend.rejectWith(tc.checkoutErr)

				const attempts = 2
				for range attempts {
					tc.send(client, true)
					require.NoError(t, client.Flush())

					msg, err := client.Receive()
					require.NoError(t, err)
					errResp, ok := msg.(*pgproto3.ErrorResponse)
					require.Truef(t, ok, "expected *pgproto3.ErrorResponse, got %#v", msg)
					assert.Equal(t, "ERROR", errResp.Severity)
					assert.Equal(t, tc.wantCode, errResp.Code)
					// Message reaches the client; Cause does not.
					assert.Equal(t, "try again", errResp.Message)
					assert.Empty(t, errResp.Detail)
					assert.Empty(t, errResp.Hint)

					// One ReadyForQuery per attempt: the rest of an extended batch is
					// discarded until Sync.
					msg, err = client.Receive()
					require.NoError(t, err)
					require.Equal(t, &pgproto3.ReadyForQuery{TxStatus: 'I'}, msg)
				}
				require.Equal(t, int32(attempts), backend.rejections.Load())

				// The same connection serves the request once Checkout succeeds.
				backend.rejectWith(nil)
				tc.send(client, false)
				require.NoError(t, client.Flush())
				for {
					msg, err := postgres.Receive()
					require.NoError(t, err)
					if _, isQuery := msg.(*pgproto3.Query); isQuery {
						break
					}
					if _, isSync := msg.(*pgproto3.Sync); isSync {
						postgres.Send(&pgproto3.ParseComplete{})
						postgres.Send(&pgproto3.BindComplete{})
						break
					}
				}
				postgres.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
				postgres.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				require.NoError(t, postgres.Flush())
				for {
					msg, err := client.Receive()
					require.NoError(t, err)
					_, isErr := msg.(*pgproto3.ErrorResponse)
					require.Falsef(t, isErr, "unexpected error after the rejection ended: %#v", msg)
					if _, ready := msg.(*pgproto3.ReadyForQuery); ready {
						break
					}
				}

				closeSession() // synchronize before inspecting session state and metrics
				assert.Nil(t, session.CurrentLink())
				assert.False(t, session.DiscardUntilSync())
				assert.Equal(t, float64(attempts), countMetric(metrics.counts, MetricCheckoutRejected), "count every rejected checkout")
				assert.Zero(t, countMetric(metrics.counts, MetricLoadSheddingRejected), "a rejection is not load shedding")
				assert.Zero(t, countMetric(metrics.counts, "pg_proxy.sessions.close_errors"))
			})
		}
	}
}

// TestSessionRejectErrorOnSync: a Sync that needs a checkout ends the batch
// itself, so its rejection is followed by ReadyForQuery and the session does
// not wait for another Sync.
func TestSessionRejectErrorOnSync(t *testing.T) {
	var backend *rejectingBackend
	_, client, postgres, closeSession := newRunningTestSession(t, func(cfg *Config) {
		backend = &rejectingBackend{Backend: cfg.Backend}
		cfg.Backend = backend
	})
	defer closeSession()
	backend.rejectWith(&RejectError{Code: pgerrcode.SerializationFailure, Message: "try again"})

	client.Send(&pgproto3.Sync{})
	require.NoError(t, client.Flush())
	msg, err := client.Receive()
	require.NoError(t, err)
	require.Equal(t, &pgproto3.ErrorResponse{Severity: "ERROR", Code: pgerrcode.SerializationFailure, Message: "try again"}, msg)
	msg, err = client.Receive()
	require.NoError(t, err)
	require.Equal(t, &pgproto3.ReadyForQuery{TxStatus: 'I'}, msg)

	backend.rejectWith(nil)
	client.Send(&pgproto3.Query{String: "SELECT 1"})
	require.NoError(t, client.Flush())
	forwarded, err := postgres.Receive()
	require.NoError(t, err)
	require.Equal(t, &pgproto3.Query{String: "SELECT 1"}, forwarded)
	postgres.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	require.NoError(t, postgres.Flush())
	msg, err = client.Receive()
	require.NoError(t, err)
	require.Equal(t, &pgproto3.ReadyForQuery{TxStatus: 'I'}, msg)
}

// TestRejectErrorTextOmitsCause: the text of an error that closes a session is
// sent to the client, so it must not carry Cause.
func TestRejectErrorTextOmitsCause(t *testing.T) {
	cause := errors.New("pin store at db.example.com is failing over")
	err := fmt.Errorf("checkout: %w", &RejectError{Code: pgerrcode.SerializationFailure, Message: "try again", Cause: cause})
	assert.Equal(t, "checkout: try again", err.Error())
	assert.ErrorIs(t, err, cause)
}

// TestSessionCheckoutErrorStillClosesSession: any Checkout error that is not a
// RejectError closes the session, as before.
func TestSessionCheckoutErrorStillClosesSession(t *testing.T) {
	for _, loadShedding := range []bool{false, true} {
		t.Run(fmt.Sprintf("load_shedding_%t", loadShedding), func(t *testing.T) {
			metrics := &recordingSessionMetrics{}
			client, serverSide, clientConn := newFrontendBackendPair()
			s := New(Config{
				Context:               context.Background(),
				Client:                serverSide,
				ClientConn:            clientConn,
				Backend:               &fixedBackend{acquireErr: errors.New("pool is closed"), loadShedder: &passthroughLoadShedder{}},
				QueryLoadShedding:     loadShedding,
				PostgresMsgBufferSize: 8192,
				Metrics:               metrics,
			})
			done := make(chan error, 1)
			go func() { done <- s.Run() }()

			client.Send(&pgproto3.Query{String: "SELECT 1"})
			require.NoError(t, client.Flush())

			select {
			case err := <-done:
				require.ErrorContains(t, err, "pool is closed")
			case <-time.After(5 * time.Second):
				t.Fatal("session did not close")
			}
			assert.Zero(t, countMetric(metrics.counts, MetricCheckoutRejected))
			assert.Equal(t, float64(1), countMetric(metrics.counts, "pg_proxy.sessions.close_errors"))
		})
	}
}

// TestSessionRejectErrorRollsBackStagedListen: a LISTEN staged earlier in the
// batch belongs to the rejected implicit transaction. The rejection answers the
// message that needed the checkout, not the first message of the batch, and the
// LISTEN must not take effect then or on a later query.
func TestSessionRejectErrorRollsBackStagedListen(t *testing.T) {
	type testCase struct {
		name         string
		afterParse   []pgproto3.FrontendMessage
		loadShedding bool
	}
	var cases []testCase
	for _, loadShedding := range []bool{false, true} {
		cases = append(cases,
			// Bind and Execute are discarded after the rejected Parse.
			testCase{fmt.Sprintf("messages_discarded/load_shedding_%t", loadShedding), []pgproto3.FrontendMessage{&pgproto3.Bind{}, &pgproto3.Execute{}}, loadShedding},
			// Sync follows the rejected Parse, so no discarded message clears the staged LISTEN.
			testCase{fmt.Sprintf("sync_follows/load_shedding_%t", loadShedding), nil, loadShedding},
		)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fc := newFakeBrokerConn()
			broker := listennotify.NewBroker(listennotify.Config{
				HeartbeatInterval: -1,
				Dial:              func(ctx context.Context) (listennotify.Conn, error) { return fc, nil },
			})
			defer broker.Close()

			backend := &rejectingBackend{Backend: &pubsubTestBackend{
				broker: broker,
				acquireFn: func(ctx context.Context, req LinkRequest) (link.Link, error) {
					proxyPg, fakePg := net.Pipe()
					go func() {
						defer fakePg.Close()
						pgBe := pgproto3.NewBackend(fakePg, fakePg)
						for {
							msg, err := pgBe.Receive()
							if err != nil {
								return
							}
							if _, ok := msg.(*pgproto3.Query); ok {
								pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
								pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
								_ = pgBe.Flush()
								return
							}
						}
					}()
					t.Cleanup(func() { _ = proxyPg.Close() })
					return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
				},
			}}
			backend.rejectWith(&RejectError{Code: pgerrcode.SerializationFailure, Message: "try again"})

			clientSide, serverSide := net.Pipe()
			fe := pgproto3.NewFrontend(clientSide, clientSide)
			s := New(Config{
				Context:               t.Context(),
				User:                  "app",
				Database:              "app_db",
				LogicalDatabase:       "app_db",
				PID:                   1,
				Service:               "app",
				Client:                pgproto3.NewBackend(serverSide, serverSide),
				ClientConn:            serverSide,
				Backend:               backend,
				PostgresMsgBufferSize: 1024,
				QueryLoadShedding:     tc.loadShedding,
			})
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer serverSide.Close()
				_ = s.Run()
			}()
			t.Cleanup(func() {
				_ = clientSide.Close()
				select {
				case <-done:
				case <-time.After(2 * time.Second):
					t.Errorf("session goroutine did not exit")
				}
			})

			// The LISTEN is answered locally and staged; the SELECT needs a checkout.
			fe.Send(&pgproto3.Parse{Query: "LISTEN ch_rejected"})
			fe.Send(&pgproto3.Bind{})
			fe.Send(&pgproto3.Execute{})
			fe.Send(&pgproto3.Parse{Query: "SELECT 1"})
			for _, msg := range tc.afterParse {
				fe.Send(msg)
			}
			fe.Send(&pgproto3.Sync{})
			require.NoError(t, fe.Flush())
			require.Equal(t, []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{},
				&pgproto3.BindComplete{},
				&pgproto3.CommandComplete{CommandTag: []byte("LISTEN")},
				&pgproto3.ErrorResponse{Severity: "ERROR", Code: pgerrcode.SerializationFailure, Message: "try again"},
				&pgproto3.ReadyForQuery{TxStatus: 'I'},
			}, readUntilReady(t, fe, clientSide))
			require.Equal(t, int32(1), backend.rejections.Load())
			require.Empty(t, fc.Queries(), "the LISTEN of a rejected batch must not reach the broker")

			// A later query on the same connection works and does not apply the LISTEN.
			backend.rejectWith(nil)
			fe.Send(&pgproto3.Query{String: "SELECT 1"})
			require.NoError(t, fe.Flush())
			require.Equal(t, []pgproto3.BackendMessage{
				&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
				&pgproto3.ReadyForQuery{TxStatus: 'I'},
			}, readUntilReady(t, fe, clientSide))
			require.Empty(t, fc.Queries(), "the rolled-back LISTEN must not take effect on the next query")
		})
	}
}
