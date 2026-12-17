// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/pkg/link"
	"github.com/DataDog/pg-proxy/pkg/pubsub"
)

// fakeBrokerConn is a deterministic in-memory pubsub.Conn for session unit tests.
type fakeBrokerConn struct {
	mu        sync.Mutex
	queries   []string
	sendErr   error
	recvCh    chan brokerRecv
	closed    atomic.Bool
	closeCh   chan struct{}
	closeOnce sync.Once
}

type brokerRecv struct {
	msg pgproto3.BackendMessage
	err error
}

func newFakeBrokerConn() *fakeBrokerConn {
	return &fakeBrokerConn{
		recvCh:  make(chan brokerRecv, 256),
		closeCh: make(chan struct{}),
	}
}

func (c *fakeBrokerConn) SendQuery(_ context.Context, sql string) error {
	if c.closed.Load() {
		return io.EOF
	}
	c.mu.Lock()
	c.queries = append(c.queries, sql)
	err := c.sendErr
	c.mu.Unlock()
	if err != nil {
		return err
	}

	tag := "LISTEN"
	if strings.HasPrefix(sql, "UNLISTEN") {
		tag = "UNLISTEN"
	}
	c.push(&pgproto3.CommandComplete{CommandTag: []byte(tag)}, nil)
	c.push(&pgproto3.ReadyForQuery{TxStatus: 'I'}, nil)
	return nil
}

func (c *fakeBrokerConn) push(msg pgproto3.BackendMessage, err error) {
	select {
	case c.recvCh <- brokerRecv{msg: msg, err: err}:
	case <-c.closeCh:
	}
}

func (c *fakeBrokerConn) Receive() (pgproto3.BackendMessage, error) {
	select {
	case item := <-c.recvCh:
		return item.msg, item.err
	case <-c.closeCh:
		return nil, io.EOF
	}
}

func (c *fakeBrokerConn) Close() error {
	c.closed.Store(true)
	c.closeOnce.Do(func() { close(c.closeCh) })
	return nil
}

func (c *fakeBrokerConn) Queries() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.queries)
}

type pubsubTestBackend struct {
	broker      *pubsub.Broker
	acquires    atomic.Int32
	acquireFn   func(context.Context, LinkRequest) (link.Link, error)
	loadShedder LoadShedder
}

func (b *pubsubTestBackend) Checkout(ctx context.Context, req LinkRequest) (AcquiredLink, error) {
	b.acquires.Add(1)
	if b.acquireFn != nil {
		l, err := b.acquireFn(ctx, req)
		if err != nil {
			return AcquiredLink{}, err
		}
		return AcquiredLink{Link: l}, nil
	}
	return AcquiredLink{}, errors.New("unexpected backend checkout")
}

func (b *pubsubTestBackend) LoadShedder() LoadShedder {
	if b.loadShedder != nil {
		return b.loadShedder
	}
	return &passthroughLoadShedder{}
}

func (b *pubsubTestBackend) PubSubBroker() *pubsub.Broker { return b.broker }

// startSessionPair wires a real net.Pipe TCP-like pair between a pgproto3.Frontend
// test client and a running Session goroutine.
func startSessionPair(t *testing.T, ctx context.Context, backend Backend, bufSize int) (*pgproto3.Frontend, net.Conn, *Session, func() error) {
	t.Helper()
	clientSide, serverSide := net.Pipe()
	fe := pgproto3.NewFrontend(clientSide, clientSide)
	be := pgproto3.NewBackend(serverSide, serverSide)
	if bufSize == 0 {
		bufSize = 1024
	}
	s := New(Config{
		Context:               ctx,
		User:                  "app",
		Database:              "appdb",
		LogicalDatabase:       "appdb",
		PID:                   1,
		Service:               "app",
		Client:                be,
		ClientConn:            serverSide,
		Backend:               backend,
		PostgresMsgBufferSize: bufSize,
	})
	doneCh := make(chan struct{})
	var runErr error
	go func() {
		defer close(doneCh)
		defer serverSide.Close()
		runErr = s.Run()
	}()
	waitDone := func() error {
		<-doneCh
		return runErr
	}
	t.Cleanup(func() {
		_ = clientSide.Close()
		select {
		case <-doneCh:
		case <-time.After(2 * time.Second):
			t.Errorf("session goroutine did not exit")
		}
	})
	return fe, clientSide, s, waitDone
}

func readUntilReady(t *testing.T, fe *pgproto3.Frontend, conn net.Conn) []pgproto3.BackendMessage {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	var msgs []pgproto3.BackendMessage
	for {
		msg, err := fe.Receive()
		require.NoError(t, err)
		msgs = append(msgs, cloneBackendMsg(t, msg))
		if _, ok := msg.(*pgproto3.ReadyForQuery); ok {
			return msgs
		}
	}
}

func cloneBackendMsg(t *testing.T, msg pgproto3.BackendMessage) pgproto3.BackendMessage {
	t.Helper()
	switch m := msg.(type) {
	case *pgproto3.CommandComplete:
		return &pgproto3.CommandComplete{CommandTag: bytes.Clone(m.CommandTag)}
	case *pgproto3.ReadyForQuery:
		return &pgproto3.ReadyForQuery{TxStatus: m.TxStatus}
	case *pgproto3.NotificationResponse:
		return &pgproto3.NotificationResponse{PID: m.PID, Channel: m.Channel, Payload: m.Payload}
	case *pgproto3.ErrorResponse:
		cp := *m
		return &cp
	case *pgproto3.ParseComplete:
		return &pgproto3.ParseComplete{}
	case *pgproto3.BindComplete:
		return &pgproto3.BindComplete{}
	case *pgproto3.CloseComplete:
		return &pgproto3.CloseComplete{}
	case *pgproto3.ParameterDescription:
		return &pgproto3.ParameterDescription{ParameterOIDs: slices.Clone(m.ParameterOIDs)}
	case *pgproto3.NoData:
		return &pgproto3.NoData{}
	case *pgproto3.RowDescription:
		cp := *m
		return &cp
	case *pgproto3.DataRow:
		vals := make([][]byte, len(m.Values))
		for i, v := range m.Values {
			vals[i] = bytes.Clone(v)
		}
		return &pgproto3.DataRow{Values: vals}
	default:
		return msg
	}
}

func TestSessionIdleListenUnlistenSimpleAndExtended(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		Dial: func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	be := &pubsubTestBackend{broker: broker}
	fe, clientConn, _, _ := startSessionPair(t, t.Context(), be, 0)

	// Simple multi-statement LISTEN.
	fe.Send(&pgproto3.Query{String: `LISTEN orders; LISTEN "VIP_Orders";`})
	require.NoError(t, fe.Flush())
	replies := readUntilReady(t, fe, clientConn)
	require.Len(t, replies, 3)
	require.Equal(t, "LISTEN", string(replies[0].(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, "LISTEN", string(replies[1].(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, byte('I'), replies[2].(*pgproto3.ReadyForQuery).TxStatus)
	require.Zero(t, be.acquires.Load(), "idle LISTEN must not check out a pooled backend")

	// Async notification arrives while Session.Run is idle in Receive().
	fc.push(&pgproto3.NotificationResponse{PID: 101, Channel: "VIP_Orders", Payload: "p1"}, nil)
	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	msg, err := fe.Receive()
	require.NoError(t, err)
	notif, ok := msg.(*pgproto3.NotificationResponse)
	require.True(t, ok)
	require.Equal(t, uint32(101), notif.PID)
	require.Equal(t, "VIP_Orders", notif.Channel)
	require.Equal(t, "p1", notif.Payload)

	// Extended query protocol UNLISTEN with Parse/Describe/Bind/Execute/Close/Sync.
	fe.Send(&pgproto3.Parse{Name: "u1", Query: "UNLISTEN orders"})
	fe.Send(&pgproto3.Describe{ObjectType: 'S', Name: "u1"})
	fe.Send(&pgproto3.Bind{DestinationPortal: "p1", PreparedStatement: "u1"})
	fe.Send(&pgproto3.Describe{ObjectType: 'P', Name: "p1"})
	fe.Send(&pgproto3.Execute{Portal: "p1"})
	fe.Send(&pgproto3.Close{ObjectType: 'S', Name: "u1"})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())

	extReplies := readUntilReady(t, fe, clientConn)
	require.Len(t, extReplies, 8)
	require.IsType(t, &pgproto3.ParseComplete{}, extReplies[0])
	require.IsType(t, &pgproto3.ParameterDescription{}, extReplies[1])
	require.IsType(t, &pgproto3.NoData{}, extReplies[2])
	require.IsType(t, &pgproto3.BindComplete{}, extReplies[3])
	require.IsType(t, &pgproto3.NoData{}, extReplies[4])
	require.Equal(t, "UNLISTEN", string(extReplies[5].(*pgproto3.CommandComplete).CommandTag))
	require.IsType(t, &pgproto3.CloseComplete{}, extReplies[6])
	require.Equal(t, byte('I'), extReplies[7].(*pgproto3.ReadyForQuery).TxStatus)
	require.Zero(t, be.acquires.Load(), "extended UNLISTEN must not check out a pooled backend")

	// UNLISTEN * drops the remaining channel and closes the broker connection.
	fe.Send(&pgproto3.Query{String: "UNLISTEN *"})
	require.NoError(t, fe.Flush())
	replies = readUntilReady(t, fe, clientConn)
	require.Len(t, replies, 2)
	require.Equal(t, "UNLISTEN", string(replies[0].(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, byte('I'), replies[1].(*pgproto3.ReadyForQuery).TxStatus)
	require.True(t, fc.closed.Load())
}

// TestSessionConcurrentNotificationsDuringQueryStream verifies that async
// NotificationResponse frames written concurrently while flushPostgres streams
// many DataRows never interleave partial wire frames and pass -race cleanly.
func TestSessionConcurrentNotificationsDuringQueryStream(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		SubscriberQueueSize: 256,
		Dial:                func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	const totalRows = 200
	const totalNotifs = 100

	be := &pubsubTestBackend{
		broker: broker,
		acquireFn: func(ctx context.Context, req LinkRequest) (link.Link, error) {
			proxyPg, fakePg := net.Pipe()
			go func() {
				defer fakePg.Close()
				pgBe := pgproto3.NewBackend(fakePg, fakePg)
				if _, err := pgBe.Receive(); err != nil {
					return
				}
				pgBe.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("n"), DataTypeOID: 25, Format: 0}}})
				for i := range totalRows {
					pgBe.Send(&pgproto3.DataRow{Values: [][]byte{fmt.Appendf(nil, "row-%04d-%s", i, strings.Repeat("x", 40))}})
					if i%20 == 0 {
						_ = pgBe.Flush()
					}
				}
				pgBe.Send(&pgproto3.CommandComplete{CommandTag: fmt.Appendf(nil, "SELECT %d", totalRows)})
				pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				_ = pgBe.Flush()
			}()
			t.Cleanup(func() { _ = proxyPg.Close() })
			return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
		},
	}

	// Small buffer size forces many concurrent flushes from flushPostgres.
	fe, clientConn, _, _ := startSessionPair(t, t.Context(), be, 128)

	fe.Send(&pgproto3.Query{String: "LISTEN stream_ch"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	// Concurrently blast notifications while the client runs a large SELECT.
	var pushWG sync.WaitGroup
	pushWG.Go(func() {
		for i := range totalNotifs {
			fc.push(&pgproto3.NotificationResponse{
				PID:     uint32(i + 1),
				Channel: "stream_ch",
				Payload: fmt.Sprintf("notif-%03d-%s", i, strings.Repeat("y", 32)),
			}, nil)
		}
	})

	fe.Send(&pgproto3.Query{String: "SELECT n FROM big_table"})
	require.NoError(t, fe.Flush())

	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(5*time.Second)))
	var gotRows, gotNotifs int
	var gotReady bool
	for !gotReady || gotNotifs < totalNotifs {
		msg, err := fe.Receive()
		require.NoError(t, err)
		switch m := msg.(type) {
		case *pgproto3.DataRow:
			gotRows++
		case *pgproto3.NotificationResponse:
			require.Equal(t, "stream_ch", m.Channel)
			gotNotifs++
		case *pgproto3.ReadyForQuery:
			gotReady = true
		case *pgproto3.RowDescription, *pgproto3.CommandComplete:
		default:
			t.Fatalf("unexpected message %#v", msg)
		}
	}
	pushWG.Wait()
	require.Equal(t, totalRows, gotRows)
	require.Equal(t, totalNotifs, gotNotifs)
}

func TestSessionTransactionalListenCommitAndRollback(t *testing.T) {
	var mu sync.Mutex
	var conns []*fakeBrokerConn
	broker := pubsub.NewBroker(pubsub.Config{
		Dial: func(ctx context.Context) (pubsub.Conn, error) {
			fc := newFakeBrokerConn()
			mu.Lock()
			conns = append(conns, fc)
			mu.Unlock()
			return fc, nil
		},
	})
	defer broker.Close()

	// Fake backend that handles BEGIN, COMMIT, ROLLBACK and rejects any LISTEN.
	var backendSawListen atomic.Bool
	be := &pubsubTestBackend{
		broker: broker,
		acquireFn: func(ctx context.Context, req LinkRequest) (link.Link, error) {
			proxyPg, fakePg := net.Pipe()
			go func() {
				defer fakePg.Close()
				pgBe := pgproto3.NewBackend(fakePg, fakePg)
				txStatus := byte('I')
				for {
					msg, err := pgBe.Receive()
					if err != nil {
						return
					}
					q, ok := msg.(*pgproto3.Query)
					if !ok {
						continue
					}
					upper := strings.ToUpper(strings.TrimSpace(q.String))
					if strings.HasPrefix(upper, "LISTEN") {
						backendSawListen.Store(true)
					}
					switch upper {
					case "BEGIN":
						txStatus = 'T'
						pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
					case "ROLLBACK":
						txStatus = 'I'
						pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")})
					case "COMMIT":
						if txStatus == 'E' {
							txStatus = 'I'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")})
						} else {
							txStatus = 'I'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("COMMIT")})
						}
					default:
						txStatus = 'E'
						pgBe.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "22012", Message: "division by zero"})
					}
					pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
					_ = pgBe.Flush()
					if txStatus == 'I' {
						return
					}
				}
			}()
			t.Cleanup(func() { _ = proxyPg.Close() })
			return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
		},
	}

	fe, clientConn, _, _ := startSessionPair(t, t.Context(), be, 0)

	// 1. BEGIN; LISTEN rolled_back; ROLLBACK -> must NOT subscribe.
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	require.Equal(t, byte('T'), readUntilReady(t, fe, clientConn)[1].(*pgproto3.ReadyForQuery).TxStatus)

	fe.Send(&pgproto3.Query{String: "LISTEN rolled_back"})
	require.NoError(t, fe.Flush())
	r := readUntilReady(t, fe, clientConn)
	require.Equal(t, "LISTEN", string(r[0].(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, byte('T'), r[1].(*pgproto3.ReadyForQuery).TxStatus)

	fe.Send(&pgproto3.Query{String: "ROLLBACK"})
	require.NoError(t, fe.Flush())
	require.Equal(t, byte('I'), readUntilReady(t, fe, clientConn)[1].(*pgproto3.ReadyForQuery).TxStatus)

	connected, chs, subs := broker.Stats()
	require.False(t, connected)
	require.Equal(t, 0, chs)
	require.Equal(t, 0, subs)

	// 2. BEGIN; LISTEN aborted_ch; SELECT 1/0; COMMIT -> must NOT subscribe.
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Query{String: "LISTEN aborted_ch"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Query{String: "SELECT 1/0"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Query{String: "COMMIT"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	connected, chs, subs = broker.Stats()
	require.False(t, connected)
	require.Equal(t, 0, chs)
	require.Equal(t, 0, subs)

	// 3. BEGIN; LISTEN committed_ch; COMMIT -> subscribed BEFORE ReadyForQuery('I') arrives!
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Query{String: "LISTEN committed_ch"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	// Still not subscribed before COMMIT.
	_, chs, _ = broker.Stats()
	require.Equal(t, 0, chs)

	fe.Send(&pgproto3.Query{String: "COMMIT"})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Equal(t, "COMMIT", string(r[0].(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, byte('I'), r[1].(*pgproto3.ReadyForQuery).TxStatus)

	// Already subscribed as soon as COMMIT's ReadyForQuery('I') arrived.
	connected, chs, subs = broker.Stats()
	require.True(t, connected)
	require.Equal(t, 1, chs)
	require.Equal(t, 1, subs)
	require.False(t, backendSawListen.Load(), "pooled backend must never receive LISTEN")

	// Verify notifications now reach this session.
	mu.Lock()
	bc := conns[0]
	mu.Unlock()
	bc.push(&pgproto3.NotificationResponse{PID: 55, Channel: "committed_ch", Payload: "after-commit"}, nil)
	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	msg, err := fe.Receive()
	require.NoError(t, err)
	require.Equal(t, "after-commit", msg.(*pgproto3.NotificationResponse).Payload)
}

func TestSessionDrainIdleListenerSendsFatalAndUnsubscribes(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		Dial: func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	be := &pubsubTestBackend{broker: broker}
	ctx, cancel := context.WithCancel(t.Context())
	fe, clientConn, s, done := startSessionPair(t, ctx, be, 0)

	fe.Send(&pgproto3.Query{String: "LISTEN drain_ch"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	require.True(t, s.Idle())

	// Simulate listener shutdown: cancel context and arm immediate read deadline.
	cancel()
	require.NoError(t, s.clientNetConn.SetReadDeadline(time.Now()))

	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	msg, err := fe.Receive()
	require.NoError(t, err)
	errResp, ok := msg.(*pgproto3.ErrorResponse)
	require.True(t, ok, "expected FATAL ErrorResponse, got %#v", msg)
	require.Equal(t, "FATAL", errResp.Severity)
	require.Equal(t, pgerrcode.AdminShutdown, errResp.Code)
	require.Equal(t, drainMessage, errResp.Message)

	require.NoError(t, done())
	require.Eventually(t, func() bool {
		connected, chs, subs := broker.Stats()
		return !connected && chs == 0 && subs == 0
	}, time.Second, 5*time.Millisecond)
}

func TestSessionBrokerDisconnectEvictsSubscribedSession(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		Dial: func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	be := &pubsubTestBackend{broker: broker}
	fe, clientConn, _, done := startSessionPair(t, t.Context(), be, 0)

	fe.Send(&pgproto3.Query{String: "LISTEN failover_ch"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	// Broker connection drops unexpectedly.
	fc.push(nil, errors.New("connection reset"))

	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	msg, err := fe.Receive()
	require.NoError(t, err)
	errResp, ok := msg.(*pgproto3.ErrorResponse)
	require.True(t, ok, "expected FATAL ErrorResponse, got %#v", msg)
	require.Equal(t, "FATAL", errResp.Severity)
	require.Equal(t, pgerrcode.AdminShutdown, errResp.Code)

	require.ErrorIs(t, done(), io.EOF)
}

func TestSessionSlowSubscriberEvictedWithoutBlockingHealthy(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		SubscriberQueueSize: 4,
		Dial:                func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	be := &pubsubTestBackend{broker: broker}
	// Slow client never reads from slowConn after LISTEN (net.Pipe is unbuffered so Write blocks immediately).
	slowFe, slowConn, _, slowDone := startSessionPair(t, t.Context(), be, 0)
	healthyFe, healthyConn, _, _ := startSessionPair(t, t.Context(), be, 0)

	slowFe.Send(&pgproto3.Query{String: "LISTEN busy_ch"})
	require.NoError(t, slowFe.Flush())
	_ = readUntilReady(t, slowFe, slowConn)

	healthyFe.Send(&pgproto3.Query{String: "LISTEN busy_ch"})
	require.NoError(t, healthyFe.Flush())
	_ = readUntilReady(t, healthyFe, healthyConn)

	// Start reading continuously on healthy client.
	const total = 12
	healthyGot := make(chan string, total)
	go func() {
		for {
			msg, err := healthyFe.Receive()
			if err != nil {
				return
			}
			if n, ok := msg.(*pgproto3.NotificationResponse); ok {
				healthyGot <- n.Payload
			}
		}
	}()

	// Push notifications one by one as healthy drains them; slow never reads,
	// so slow's 4-slot queue overflows and slow is evicted without blocking healthy.
	for i := range total {
		payload := fmt.Sprintf("m%d", i)
		fc.push(&pgproto3.NotificationResponse{PID: uint32(i), Channel: "busy_ch", Payload: payload}, nil)
		select {
		case got := <-healthyGot:
			require.Equal(t, payload, got)
		case <-time.After(2 * time.Second):
			t.Fatalf("healthy subscriber timed out at notification %d", i)
		}
	}

	// Slow client session must be evicted and exit promptly.
	evictedCh := make(chan error, 1)
	go func() { evictedCh <- slowDone() }()
	select {
	case <-evictedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("slow subscriber session was not evicted")
	}

	require.Eventually(t, func() bool {
		_, chs, subs := broker.Stats()
		return chs == 1 && subs == 1
	}, time.Second, 5*time.Millisecond)
}

func TestSessionRemapBackendDisconnectsListeningSession(t *testing.T) {
	fc1 := newFakeBrokerConn()
	oldBroker := pubsub.NewBroker(pubsub.Config{
		Dial: func(ctx context.Context) (pubsub.Conn, error) { return fc1, nil },
	})
	defer oldBroker.Close()

	fc2 := newFakeBrokerConn()
	newBroker := pubsub.NewBroker(pubsub.Config{
		Dial: func(ctx context.Context) (pubsub.Conn, error) { return fc2, nil },
	})
	defer newBroker.Close()

	oldBE := &pubsubTestBackend{broker: oldBroker}
	newBE := &pubsubTestBackend{broker: newBroker}

	fe, clientConn, s, done := startSessionPair(t, t.Context(), oldBE, 0)
	fe.Send(&pgproto3.Query{String: "LISTEN remap_ch"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	// Remap to newBE while session is idle listening.
	s.RemapBackend(newBE)

	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	msg, err := fe.Receive()
	require.NoError(t, err)
	errResp, ok := msg.(*pgproto3.ErrorResponse)
	require.True(t, ok, "expected FATAL ErrorResponse on remap, got %#v", msg)
	require.Equal(t, "FATAL", errResp.Severity)
	require.Equal(t, pgerrcode.AdminShutdown, errResp.Code)

	require.ErrorIs(t, done(), io.EOF)
	require.Eventually(t, func() bool {
		connected, chs, subs := oldBroker.Stats()
		return !connected && chs == 0 && subs == 0
	}, time.Second, 5*time.Millisecond)
}

func TestSessionPubSubGuardrailsReturnErrorWithoutClosingSession(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		MaxChannels:                1,
		MaxSubscriptionsPerSession: 1,
		Dial:                       func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	be := &pubsubTestBackend{broker: broker}
	fe, clientConn, _, _ := startSessionPair(t, t.Context(), be, 0)

	fe.Send(&pgproto3.Query{String: "LISTEN ch1"})
	require.NoError(t, fe.Flush())
	r := readUntilReady(t, fe, clientConn)
	require.Equal(t, "LISTEN", string(r[0].(*pgproto3.CommandComplete).CommandTag))

	// Exceeding max_subscriptions_per_session returns SQLSTATE 54000 and keeps session alive.
	fe.Send(&pgproto3.Query{String: "LISTEN ch2"})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	errResp := r[0].(*pgproto3.ErrorResponse)
	require.Equal(t, "ERROR", errResp.Severity)
	require.Equal(t, pgerrcode.ProgramLimitExceeded, errResp.Code)
	require.Equal(t, byte('I'), r[1].(*pgproto3.ReadyForQuery).TxStatus)

	// Session is still usable afterwards.
	fe.Send(&pgproto3.Query{String: "UNLISTEN ch1"})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Equal(t, "UNLISTEN", string(r[0].(*pgproto3.CommandComplete).CommandTag))
}

// TestSessionExtendedPortalAndAutoCacheNotHijackedAfterListen verifies that
// stale unnamed pubsub statements and portals do not hijack subsequent
// non-pubsub extended queries, including when AutoPreparedStmtsEnabled is set.
func TestSessionExtendedPortalAndAutoCacheNotHijackedAfterListen(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		Dial: func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	be := &pubsubTestBackend{
		broker: broker,
		acquireFn: func(ctx context.Context, req LinkRequest) (link.Link, error) {
			proxyPg, fakePg := net.Pipe()
			go func() {
				defer fakePg.Close()
				pgBe := pgproto3.NewBackend(fakePg, fakePg)
				txStatus := byte('I')
				for {
					msg, err := pgBe.Receive()
					if err != nil {
						return
					}
					switch m := msg.(type) {
					case *pgproto3.Query:
						switch strings.ToUpper(strings.TrimSpace(m.String)) {
						case "BEGIN":
							txStatus = 'T'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
						case "COMMIT":
							txStatus = 'I'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("COMMIT")})
						}
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
					case *pgproto3.Parse:
						pgBe.Send(&pgproto3.ParseComplete{})
					case *pgproto3.Bind:
						pgBe.Send(&pgproto3.BindComplete{})
					case *pgproto3.Execute:
						pgBe.Send(&pgproto3.DataRow{Values: [][]byte{[]byte("42")}})
						pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
					case *pgproto3.Sync:
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
					case *pgproto3.Flush:
						_ = pgBe.Flush()
					}
					if txStatus == 'I' {
						if _, ok := msg.(*pgproto3.Query); ok {
							return
						}
						if _, ok := msg.(*pgproto3.Sync); ok {
							return
						}
					}
				}
			}()
			t.Cleanup(func() { _ = proxyPg.Close() })
			return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
		},
	}

	fe, clientConn, _, _ := startSessionPair(t, t.Context(), be, 0)

	// Extended LISTEN inside BEGIN, followed by extended SELECT on unnamed stmt/portal.
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Parse{Query: "LISTEN ch1"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r := readUntilReady(t, fe, clientConn)
	require.Equal(t, "LISTEN", string(r[2].(*pgproto3.CommandComplete).CommandTag))

	fe.Send(&pgproto3.Parse{Query: "SELECT 42"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Equal(t, "42", string(r[2].(*pgproto3.DataRow).Values[0]))

	fe.Send(&pgproto3.Query{String: "COMMIT"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	require.Equal(t, []string{`LISTEN "ch1"`}, fc.Queries())

	// Also verify unnamed non-pubsub Parse clears s.pubsubStmts[""] even under AutoPreparedStmtsEnabled.
	autoS := New(Config{
		Context:                  t.Context(),
		Client:                   &testClient{},
		Backend:                  be,
		AutoPreparedStmtsEnabled: true,
	})
	handled, err := autoS.handlePubSubMessage(&pgproto3.Parse{Query: "LISTEN ch2"})
	require.NoError(t, err)
	require.True(t, handled)
	require.Contains(t, autoS.pubsubStmts, "")

	handled, err = autoS.handlePubSubMessage(&pgproto3.Parse{Query: "SELECT 1"})
	require.NoError(t, err)
	require.False(t, handled)
	require.NotContains(t, autoS.pubsubStmts, "")
}

type countingLoadShedder struct {
	runs atomic.Int32
}

func (c *countingLoadShedder) Run(_ context.Context, fn func() error, _ Priority) (error, error) {
	c.runs.Add(1)
	return fn(), nil
}

func TestSessionEvictionDuringSecondListenClosesWithFatal(t *testing.T) {
	for _, extended := range []bool{false, true} {
		name := "simple"
		if extended {
			name = "extended"
		}
		t.Run(name, func(t *testing.T) {
			fc := newFakeBrokerConn()
			broker := pubsub.NewBroker(pubsub.Config{
				Dial: func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
			})
			defer broker.Close()

			be := &pubsubTestBackend{broker: broker}
			fe, clientConn, _, done := startSessionPair(t, t.Context(), be, 0)

			fe.Send(&pgproto3.Query{String: "LISTEN ch1"})
			require.NoError(t, fe.Flush())
			_ = readUntilReady(t, fe, clientConn)

			fc.mu.Lock()
			fc.sendErr = errors.New("broken pipe")
			fc.mu.Unlock()

			if extended {
				fe.Send(&pgproto3.Parse{Query: "LISTEN ch2"})
				fe.Send(&pgproto3.Bind{})
				fe.Send(&pgproto3.Execute{})
				fe.Send(&pgproto3.Sync{})
			} else {
				fe.Send(&pgproto3.Query{String: "LISTEN ch2"})
			}
			require.NoError(t, fe.Flush())

			require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
			var errResp *pgproto3.ErrorResponse
			for errResp == nil {
				msg, err := fe.Receive()
				require.NoError(t, err)
				if er, ok := msg.(*pgproto3.ErrorResponse); ok {
					errResp = er
				}
			}
			require.Equal(t, "FATAL", errResp.Severity)
			require.Equal(t, pgerrcode.AdminShutdown, errResp.Code)
			require.ErrorIs(t, done(), io.EOF)
		})
	}
}

func TestSessionExtendedFlushCommitAndLocalErrorPendingPubSub(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		Dial: func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	be := &pubsubTestBackend{
		broker: broker,
		acquireFn: func(ctx context.Context, req LinkRequest) (link.Link, error) {
			proxyPg, fakePg := net.Pipe()
			go func() {
				defer fakePg.Close()
				pgBe := pgproto3.NewBackend(fakePg, fakePg)
				txStatus := byte('I')
				var lastQuery string
				for {
					msg, err := pgBe.Receive()
					if err != nil {
						return
					}
					switch m := msg.(type) {
					case *pgproto3.Query:
						if strings.EqualFold(strings.TrimSpace(m.String), "BEGIN") {
							txStatus = 'T'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
						}
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
					case *pgproto3.Parse:
						lastQuery = strings.ToUpper(strings.TrimSpace(m.Query))
						pgBe.Send(&pgproto3.ParseComplete{})
					case *pgproto3.Close:
						pgBe.Send(&pgproto3.CloseComplete{})
					case *pgproto3.Bind:
						pgBe.Send(&pgproto3.BindComplete{})
					case *pgproto3.Execute:
						switch lastQuery {
						case "COMMIT":
							txStatus = 'I'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("COMMIT")})
						case "BEGIN":
							txStatus = 'T'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
						default:
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
						}
					case *pgproto3.Flush:
						_ = pgBe.Flush()
					case *pgproto3.Sync:
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
						if txStatus == 'I' {
							return
						}
					}
				}
			}()
			t.Cleanup(func() { _ = proxyPg.Close() })
			return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
		},
	}

	fe, clientConn, _, _ := startSessionPair(t, t.Context(), be, 0)

	// 1. Extended COMMIT flushed via Flush before Sync must apply staged LISTEN immediately on COMMIT.
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Parse{Query: "LISTEN ch_flush"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Parse{Query: "COMMIT"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Flush{})
	require.NoError(t, fe.Flush())

	// Drain up to CommandComplete("COMMIT") produced by Flush.
	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	for {
		msg, err := fe.Receive()
		require.NoError(t, err)
		if cc, ok := msg.(*pgproto3.CommandComplete); ok && string(cc.CommandTag) == "COMMIT" {
			break
		}
	}
	_, chs, _ := broker.Stats()
	require.Equal(t, 1, chs)
	require.Equal(t, []string{`LISTEN "ch_flush"`}, fc.Queries())

	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r := readUntilReady(t, fe, clientConn)
	require.Equal(t, byte('I'), r[len(r)-1].(*pgproto3.ReadyForQuery).TxStatus)
	require.Equal(t, []string{`LISTEN "ch_flush"`}, fc.Queries())

	// 2. Local extended error on an implicit-tx held link must clear staged ops before Sync.
	fe.Send(&pgproto3.Parse{Query: "SELECT 1"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Parse{Query: "LISTEN ch_err"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Bind{Parameters: [][]byte{[]byte("bad")}})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	var sawErr bool
	for _, msg := range r {
		if er, ok := msg.(*pgproto3.ErrorResponse); ok && er.Code == pgerrcode.ProtocolViolation {
			sawErr = true
		}
	}
	require.True(t, sawErr)
	require.Equal(t, []string{`LISTEN "ch_flush"`}, fc.Queries(), "ch_err must not be applied after local extended error")

	// 3. Simple LISTEN on a held link with TxStatus==Idle must Sync first:
	//    - After unsynced extended SELECT: Sync yields Idle -> release link and subscribe immediately.
	fe.Send(&pgproto3.Parse{Query: "SELECT 1"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Flush{})
	require.NoError(t, fe.Flush())
	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	for {
		msg, err := fe.Receive()
		require.NoError(t, err)
		if _, ok := msg.(*pgproto3.CommandComplete); ok {
			break
		}
	}
	fe.Send(&pgproto3.Query{String: "LISTEN ch_after_ext"})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Equal(t, "LISTEN", string(r[0].(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, byte('I'), r[1].(*pgproto3.ReadyForQuery).TxStatus)
	require.Equal(t, []string{`LISTEN "ch_flush"`, `LISTEN "ch_after_ext"`}, fc.Queries())

	//    - After unsynced extended BEGIN: Sync yields InTransaction -> stage and reply 'T'.
	fe.Send(&pgproto3.Parse{Query: "BEGIN"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Flush{})
	require.NoError(t, fe.Flush())
	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	for {
		msg, err := fe.Receive()
		require.NoError(t, err)
		if _, ok := msg.(*pgproto3.CommandComplete); ok {
			break
		}
	}
	fe.Send(&pgproto3.Query{String: "LISTEN ch_after_ext_begin"})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Equal(t, byte('T'), r[1].(*pgproto3.ReadyForQuery).TxStatus)
	require.Len(t, fc.Queries(), 2, "LISTEN after unsynced BEGIN must remain staged until COMMIT")

	fe.Send(&pgproto3.Parse{Query: "COMMIT"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	require.Equal(t, []string{`LISTEN "ch_flush"`, `LISTEN "ch_after_ext"`, `LISTEN "ch_after_ext_begin"`}, fc.Queries())
}

func TestSessionLocalExtendedPipelineSingleLoadShedderRunAndRootTraceFinished(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		Dial: func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	shedder := &countingLoadShedder{}
	be := &pubsubTestBackend{broker: broker, loadShedder: shedder}
	fe, clientConn, s, _ := startSessionPair(t, t.Context(), be, 0)

	fe.Send(&pgproto3.Parse{Name: "s1", Query: "LISTEN pipe_ch"})
	fe.Send(&pgproto3.Describe{ObjectType: 'S', Name: "s1"})
	fe.Send(&pgproto3.Bind{PreparedStatement: "s1"})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	require.Equal(t, int32(1), shedder.runs.Load(), "local extended pubsub pipeline must stay in one load-shedder run")
	require.Nil(t, s.TraceState().RootTrace(), "root trace must finish on local pubsub Sync")

	// Local extended error + recovery Sync must also finish the root trace.
	fe.Send(&pgproto3.Parse{Name: "s1", Query: "LISTEN dup_ch"})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r := readUntilReady(t, fe, clientConn)
	require.Equal(t, pgerrcode.DuplicatePreparedStatement, r[0].(*pgproto3.ErrorResponse).Code)
	require.Nil(t, s.TraceState().RootTrace(), "root trace must finish on no-link recovery Sync")
}

func TestSessionPubSubCommitAppliedImmediatelyAcrossMultiTxAndExtendedPipeline(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		Dial: func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	be := &pubsubTestBackend{
		broker: broker,
		acquireFn: func(ctx context.Context, req LinkRequest) (link.Link, error) {
			proxyPg, fakePg := net.Pipe()
			go func() {
				defer fakePg.Close()
				pgBe := pgproto3.NewBackend(fakePg, fakePg)
				txStatus := byte('I')
				var lastQuery string
				for {
					msg, err := pgBe.Receive()
					if err != nil {
						return
					}
					switch m := msg.(type) {
					case *pgproto3.Query:
						for stmt := range strings.SplitSeq(m.String, ";") {
							switch strings.ToUpper(strings.TrimSpace(stmt)) {
							case "":
							case "BEGIN":
								txStatus = 'T'
								pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
							case "COMMIT":
								txStatus = 'I'
								pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("COMMIT")})
							case "COMMIT AND CHAIN":
								txStatus = 'T'
								pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("COMMIT")})
							case "ROLLBACK":
								txStatus = 'I'
								pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")})
							default:
								txStatus = 'E'
								pgBe.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "22012", Message: "division by zero"})
							}
						}
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
						if txStatus == 'I' {
							return
						}
					case *pgproto3.Parse:
						lastQuery = strings.ToUpper(strings.TrimSpace(m.Query))
						pgBe.Send(&pgproto3.ParseComplete{})
					case *pgproto3.Close:
						pgBe.Send(&pgproto3.CloseComplete{})
					case *pgproto3.Bind:
						pgBe.Send(&pgproto3.BindComplete{})
					case *pgproto3.Execute:
						switch lastQuery {
						case "BEGIN":
							txStatus = 'T'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
						case "COMMIT":
							txStatus = 'I'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("COMMIT")})
						}
					case *pgproto3.Flush:
						_ = pgBe.Flush()
					case *pgproto3.Sync:
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
						if txStatus == 'I' {
							return
						}
					}
				}
			}()
			t.Cleanup(func() { _ = proxyPg.Close() })
			return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
		},
	}

	fe, clientConn, _, _ := startSessionPair(t, t.Context(), be, 0)

	// 1. COMMIT; BEGIN; ROLLBACK; preserves tx 1's LISTEN.
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	fe.Send(&pgproto3.Query{String: "LISTEN ch_rollback"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	fe.Send(&pgproto3.Query{String: "COMMIT; BEGIN; ROLLBACK;"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	require.Equal(t, []string{`LISTEN "ch_rollback"`}, fc.Queries())

	// 2. COMMIT; BEGIN; SELECT 1/0; preserves tx 1's LISTEN despite tx 2 erroring.
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	fe.Send(&pgproto3.Query{String: "LISTEN ch_err2"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	fe.Send(&pgproto3.Query{String: "COMMIT; BEGIN; SELECT 1/0;"})
	require.NoError(t, fe.Flush())
	r := readUntilReady(t, fe, clientConn)
	require.Equal(t, byte('E'), r[len(r)-1].(*pgproto3.ReadyForQuery).TxStatus)
	require.Equal(t, []string{`LISTEN "ch_rollback"`, `LISTEN "ch_err2"`}, fc.Queries())
	fe.Send(&pgproto3.Query{String: "ROLLBACK"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	// 3. COMMIT AND CHAIN applies tx 1's LISTEN immediately, then extended pipeline
	//    LISTEN ch_p1; COMMIT; BEGIN; LISTEN ch_p2; Sync applies ch_p1 and keeps ch_p2 staged.
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	fe.Send(&pgproto3.Query{String: "LISTEN ch_chain"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	fe.Send(&pgproto3.Query{String: "COMMIT AND CHAIN"})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Equal(t, byte('T'), r[len(r)-1].(*pgproto3.ReadyForQuery).TxStatus)
	require.Equal(t, []string{`LISTEN "ch_rollback"`, `LISTEN "ch_err2"`, `LISTEN "ch_chain"`}, fc.Queries())

	fe.Send(&pgproto3.Parse{Query: "LISTEN ch_p1"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Parse{Query: "COMMIT"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Parse{Query: "BEGIN"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Parse{Query: "LISTEN ch_p2"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Equal(t, byte('T'), r[len(r)-1].(*pgproto3.ReadyForQuery).TxStatus)
	require.Equal(t, []string{`LISTEN "ch_rollback"`, `LISTEN "ch_err2"`, `LISTEN "ch_chain"`, `LISTEN "ch_p1"`}, fc.Queries())

	// Committing tx 2 now applies ch_p2.
	fe.Send(&pgproto3.Query{String: "COMMIT"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	require.Equal(t, []string{`LISTEN "ch_rollback"`, `LISTEN "ch_err2"`, `LISTEN "ch_chain"`, `LISTEN "ch_p1"`, `LISTEN "ch_p2"`}, fc.Queries())
}

func TestSessionLocalExtendedPubSubErrorAbortsUnsyncedTxAndSyncErrorForwarded(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		Dial: func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	var abortQueries atomic.Int32
	var failNextSync atomic.Bool

	be := &pubsubTestBackend{
		broker: broker,
		acquireFn: func(ctx context.Context, req LinkRequest) (link.Link, error) {
			proxyPg, fakePg := net.Pipe()
			go func() {
				defer fakePg.Close()
				pgBe := pgproto3.NewBackend(fakePg, fakePg)
				txStatus := byte('I')
				inExplicit := false
				var lastQuery string
				for {
					msg, err := pgBe.Receive()
					if err != nil {
						return
					}
					switch m := msg.(type) {
					case *pgproto3.Query:
						if m.String == ";SELECT" {
							abortQueries.Add(1)
							if inExplicit {
								txStatus = 'E'
							} else {
								txStatus = 'I'
							}
							pgBe.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: pgerrcode.SyntaxError, Message: "syntax error"})
						} else if strings.EqualFold(strings.TrimSpace(m.String), "ROLLBACK") {
							txStatus = 'I'
							inExplicit = false
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")})
						}
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
					case *pgproto3.Parse:
						lastQuery = strings.ToUpper(strings.TrimSpace(m.Query))
						pgBe.Send(&pgproto3.ParseComplete{})
					case *pgproto3.Close:
						pgBe.Send(&pgproto3.CloseComplete{})
					case *pgproto3.Bind:
						pgBe.Send(&pgproto3.BindComplete{})
					case *pgproto3.Execute:
						if lastQuery == "BEGIN" {
							inExplicit = true
							txStatus = 'T'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
						} else {
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("INSERT 0 1")})
						}
					case *pgproto3.Flush:
						_ = pgBe.Flush()
					case *pgproto3.Sync:
						if failNextSync.CompareAndSwap(true, false) {
							txStatus = 'I'
							inExplicit = false
							pgBe.Send(&pgproto3.ErrorResponse{
								Severity:            "ERROR",
								SeverityUnlocalized: "ERROR",
								Code:                pgerrcode.UniqueViolation,
								Message:             "deferred constraint violation",
							})
						}
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
						if txStatus == 'I' {
							return
						}
					}
				}
			}()
			t.Cleanup(func() { _ = proxyPg.Close() })
			return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
		},
	}

	fe, clientConn, s, _ := startSessionPair(t, t.Context(), be, 0)

	// 1. Unsynced implicit INSERT + local extended pubsub error must abort via ;SELECT and settle Idle on Sync.
	fe.Send(&pgproto3.Parse{Query: "INSERT INTO t VALUES (1)"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Parse{Query: "LISTEN ch_imp"})
	fe.Send(&pgproto3.Bind{Parameters: [][]byte{[]byte("bad")}})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r := readUntilReady(t, fe, clientConn)
	require.Equal(t, byte('I'), r[len(r)-1].(*pgproto3.ReadyForQuery).TxStatus)
	require.Equal(t, int32(1), abortQueries.Load())
	require.True(t, s.Idle())

	// 2. Unsynced explicit BEGIN + local extended pubsub error must abort via ;SELECT and return 'E' on Sync.
	fe.Send(&pgproto3.Parse{Query: "BEGIN"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Parse{Query: "LISTEN ch_exp"})
	fe.Send(&pgproto3.Bind{Parameters: [][]byte{[]byte("bad")}})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Equal(t, byte('E'), r[len(r)-1].(*pgproto3.ReadyForQuery).TxStatus)
	require.Equal(t, int32(2), abortQueries.Load())
	fe.Send(&pgproto3.Query{String: "ROLLBACK"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	// 3. Simple LISTEN after an unsynced pipeline whose Sync returns a non-FATAL ErrorResponse
	//    must forward that ErrorResponse + ReadyForQuery('I'), release the link, and not subscribe.
	failNextSync.Store(true)
	fe.Send(&pgproto3.Parse{Query: "INSERT INTO t VALUES (2)"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Flush{})
	require.NoError(t, fe.Flush())
	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	for {
		msg, err := fe.Receive()
		require.NoError(t, err)
		if _, ok := msg.(*pgproto3.CommandComplete); ok {
			break
		}
	}

	fe.Send(&pgproto3.Query{String: "LISTEN ch_after_sync_err"})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Len(t, r, 2)
	errResp, ok := r[0].(*pgproto3.ErrorResponse)
	require.True(t, ok)
	require.Equal(t, pgerrcode.UniqueViolation, errResp.Code)
	require.Equal(t, "deferred constraint violation", errResp.Message)
	require.Equal(t, byte('I'), r[1].(*pgproto3.ReadyForQuery).TxStatus)
	require.True(t, s.Idle())
	require.Empty(t, fc.Queries())
}

func TestSessionSimpleQueryAndPingClearUnsyncedPubSubExtended(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		HeartbeatInterval: -1,
		Dial:              func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	shedder := &countingLoadShedder{}
	be := &pubsubTestBackend{broker: broker, loadShedder: shedder}
	fe, clientConn, _, _ := startSessionPair(t, t.Context(), be, 0)

	// 1. Unsynced local extended LISTEN + Flush stays staged until idle -- ping commits it,
	//    clears pubsubExtendedActive (releasing handleTransaction), and clears named portals.
	fe.Send(&pgproto3.Parse{Name: "s1", Query: "LISTEN ch_ping"})
	fe.Send(&pgproto3.Bind{DestinationPortal: "p1", PreparedStatement: "s1"})
	fe.Send(&pgproto3.Execute{Portal: "p1"})
	fe.Send(&pgproto3.Flush{})
	require.NoError(t, fe.Flush())
	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	for range 3 {
		_, err := fe.Receive()
		require.NoError(t, err)
	}
	require.Empty(t, fc.Queries(), "unsynced extended Execute must stay staged before Sync/Query")

	fe.Send(&pgproto3.Query{String: "-- ping"})
	require.NoError(t, fe.Flush())
	r := readUntilReady(t, fe, clientConn)
	require.Equal(t, byte('I'), r[len(r)-1].(*pgproto3.ReadyForQuery).TxStatus)
	require.Equal(t, []string{`LISTEN "ch_ping"`}, fc.Queries())

	// Next message enters a fresh load-shedder run and can reuse portal name "p1".
	fe.Send(&pgproto3.Parse{Name: "s2", Query: "LISTEN ch_simple"})
	fe.Send(&pgproto3.Bind{DestinationPortal: "p1", PreparedStatement: "s2"})
	fe.Send(&pgproto3.Execute{Portal: "p1"})
	fe.Send(&pgproto3.Flush{})
	require.NoError(t, fe.Flush())
	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	for range 3 {
		_, err := fe.Receive()
		require.NoError(t, err)
	}
	require.Equal(t, int32(2), shedder.runs.Load(), "idle -- ping must exit handleTransaction")

	// 2. Simple LISTEN after unsynced extended LISTEN commits staged ops, applies simple ops,
	//    clears pubsubExtendedActive, and clears named portal "p1".
	fe.Send(&pgproto3.Query{String: "LISTEN ch_after"})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Equal(t, "LISTEN", string(r[0].(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, byte('I'), r[1].(*pgproto3.ReadyForQuery).TxStatus)
	require.Equal(t, []string{`LISTEN "ch_ping"`, `LISTEN "ch_simple"`, `LISTEN "ch_after"`}, fc.Queries())

	fe.Send(&pgproto3.Bind{DestinationPortal: "p1", PreparedStatement: "s2"})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.IsType(t, &pgproto3.BindComplete{}, r[0])
	require.Equal(t, int32(3), shedder.runs.Load(), "simple LISTEN must exit handleTransaction")
}

func TestSessionUnsyncedLocalExtendedDrainAndRemap(t *testing.T) {
	t.Run("drain", func(t *testing.T) {
		fc := newFakeBrokerConn()
		broker := pubsub.NewBroker(pubsub.Config{
			HeartbeatInterval: -1,
			Dial:              func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
		})
		defer broker.Close()

		ctx, cancel := context.WithCancel(t.Context())
		fe, clientConn, s, done := startSessionPair(t, ctx, &pubsubTestBackend{broker: broker}, 0)

		fe.Send(&pgproto3.Parse{Query: "LISTEN ch_drain"})
		fe.Send(&pgproto3.Bind{})
		fe.Send(&pgproto3.Execute{})
		fe.Send(&pgproto3.Flush{})
		require.NoError(t, fe.Flush())
		require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
		for range 3 {
			_, err := fe.Receive()
			require.NoError(t, err)
		}

		cancel()
		require.NoError(t, s.clientNetConn.SetReadDeadline(time.Now()))

		msg, err := fe.Receive()
		require.NoError(t, err)
		errResp, ok := msg.(*pgproto3.ErrorResponse)
		require.True(t, ok)
		require.Equal(t, pgerrcode.AdminShutdown, errResp.Code)
		require.Equal(t, drainMessage, errResp.Message)
		require.NoError(t, done())
	})

	t.Run("remap", func(t *testing.T) {
		fc1 := newFakeBrokerConn()
		oldBroker := pubsub.NewBroker(pubsub.Config{
			HeartbeatInterval: -1,
			Dial:              func(ctx context.Context) (pubsub.Conn, error) { return fc1, nil },
		})
		defer oldBroker.Close()
		newBroker := pubsub.NewBroker(pubsub.Config{HeartbeatInterval: -1})
		defer newBroker.Close()

		fe, clientConn, s, done := startSessionPair(t, t.Context(), &pubsubTestBackend{broker: oldBroker}, 0)
		fe.Send(&pgproto3.Query{String: "LISTEN ch0"})
		require.NoError(t, fe.Flush())
		_ = readUntilReady(t, fe, clientConn)

		fe.Send(&pgproto3.Parse{Query: "LISTEN ch1"})
		fe.Send(&pgproto3.Bind{})
		fe.Send(&pgproto3.Execute{})
		fe.Send(&pgproto3.Flush{})
		require.NoError(t, fe.Flush())
		require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
		for range 3 {
			_, err := fe.Receive()
			require.NoError(t, err)
		}

		s.RemapBackend(&pubsubTestBackend{broker: newBroker})
		msg, err := fe.Receive()
		require.NoError(t, err)
		errResp, ok := msg.(*pgproto3.ErrorResponse)
		require.True(t, ok)
		require.Equal(t, pgerrcode.AdminShutdown, errResp.Code)
		require.ErrorIs(t, done(), io.EOF)
		require.Eventually(t, func() bool {
			connected, chs, subs := oldBroker.Stats()
			return !connected && chs == 0 && subs == 0
		}, time.Second, 5*time.Millisecond)
	})
}

func TestSessionIdleExtendedExecuteStagedUntilSyncAndRolledBackOnError(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		HeartbeatInterval: -1,
		Dial:              func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	be := &pubsubTestBackend{
		broker: broker,
		acquireFn: func(ctx context.Context, req LinkRequest) (link.Link, error) {
			proxyPg, fakePg := net.Pipe()
			go func() {
				defer fakePg.Close()
				pgBe := pgproto3.NewBackend(fakePg, fakePg)
				var lastQuery string
				for {
					msg, err := pgBe.Receive()
					if err != nil {
						return
					}
					switch m := msg.(type) {
					case *pgproto3.Parse:
						lastQuery = strings.TrimSpace(m.Query)
						pgBe.Send(&pgproto3.ParseComplete{})
					case *pgproto3.Bind:
						pgBe.Send(&pgproto3.BindComplete{})
					case *pgproto3.Execute:
						if lastQuery == "SELECT 1/0" {
							pgBe.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "22012", Message: "division by zero"})
						} else {
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
						}
					case *pgproto3.Sync:
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
						_ = pgBe.Flush()
						return
					}
				}
			}()
			t.Cleanup(func() { _ = proxyPg.Close() })
			return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
		},
	}

	fe, clientConn, _, _ := startSessionPair(t, t.Context(), be, 0)

	// 1. Extended LISTEN followed by failing SELECT 1/0 in same implicit pipeline must NOT subscribe.
	fe.Send(&pgproto3.Parse{Query: "LISTEN ch_rollback"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Parse{Query: "SELECT 1/0"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	require.Empty(t, fc.Queries())

	// 2. Extended LISTEN followed by local Bind error must NOT subscribe on Sync.
	fe.Send(&pgproto3.Parse{Query: "LISTEN ch_badbind"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Bind{Parameters: [][]byte{[]byte("bad")}})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	require.Empty(t, fc.Queries())

	// 3. Extended LISTEN followed by succeeding SELECT 1 applies before ReadyForQuery('I').
	fe.Send(&pgproto3.Parse{Query: "LISTEN ch_commit"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Parse{Query: "SELECT 1"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	require.Equal(t, []string{`LISTEN "ch_commit"`}, fc.Queries())
}

func TestSessionUnsyncedExtendedCommitFollowedByListen(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		HeartbeatInterval: -1,
		Dial:              func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	be := &pubsubTestBackend{
		broker: broker,
		acquireFn: func(ctx context.Context, req LinkRequest) (link.Link, error) {
			proxyPg, fakePg := net.Pipe()
			go func() {
				defer fakePg.Close()
				pgBe := pgproto3.NewBackend(fakePg, fakePg)
				txStatus := byte('I')
				var lastQuery string
				for {
					msg, err := pgBe.Receive()
					if err != nil {
						return
					}
					switch m := msg.(type) {
					case *pgproto3.Query:
						switch strings.ToUpper(strings.TrimSpace(m.String)) {
						case "BEGIN":
							txStatus = 'T'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
						case "COMMIT":
							txStatus = 'I'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("COMMIT")})
						}
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
						if txStatus == 'I' {
							return
						}
					case *pgproto3.Parse:
						lastQuery = strings.ToUpper(strings.TrimSpace(m.Query))
						pgBe.Send(&pgproto3.ParseComplete{})
					case *pgproto3.Close:
						pgBe.Send(&pgproto3.CloseComplete{})
					case *pgproto3.Bind:
						pgBe.Send(&pgproto3.BindComplete{})
					case *pgproto3.Execute:
						switch lastQuery {
						case "COMMIT":
							txStatus = 'I'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("COMMIT")})
						case "COMMIT AND CHAIN":
							txStatus = 'T'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("COMMIT")})
						case "ROLLBACK":
							txStatus = 'I'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")})
						}
					case *pgproto3.Flush:
						_ = pgBe.Flush()
					case *pgproto3.Sync:
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
						if txStatus == 'I' {
							return
						}
					}
				}
			}()
			t.Cleanup(func() { _ = proxyPg.Close() })
			return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
		},
	}

	fe, clientConn, s, _ := startSessionPair(t, t.Context(), be, 0)

	// 1. Unsynced extended COMMIT followed by extended LISTEN ch2 + Sync subscribes cleanly.
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Parse{Query: "COMMIT"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Parse{Query: "LISTEN ch2"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r := readUntilReady(t, fe, clientConn)
	require.Equal(t, byte('I'), r[len(r)-1].(*pgproto3.ReadyForQuery).TxStatus)
	require.True(t, s.Idle())
	require.Equal(t, []string{`LISTEN "ch2"`}, fc.Queries())

	// 2. Unsynced extended COMMIT + Flush followed by simple Query("LISTEN ch3") subscribes cleanly.
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Parse{Query: "COMMIT"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Flush{})
	require.NoError(t, fe.Flush())
	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	for {
		msg, err := fe.Receive()
		require.NoError(t, err)
		if cc, ok := msg.(*pgproto3.CommandComplete); ok && string(cc.CommandTag) == "COMMIT" {
			break
		}
	}

	fe.Send(&pgproto3.Query{String: "LISTEN ch3"})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Equal(t, "LISTEN", string(r[0].(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, byte('I'), r[1].(*pgproto3.ReadyForQuery).TxStatus)
	require.True(t, s.Idle())
	require.Equal(t, []string{`LISTEN "ch2"`, `LISTEN "ch3"`}, fc.Queries())

	// 3. Unsynced extended COMMIT AND CHAIN followed by extended LISTEN keeps op staged until COMMIT.
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Parse{Query: "COMMIT AND CHAIN"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Parse{Query: "LISTEN ch_chain"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Equal(t, byte('T'), r[len(r)-1].(*pgproto3.ReadyForQuery).TxStatus)
	require.Equal(t, []string{`LISTEN "ch2"`, `LISTEN "ch3"`}, fc.Queries())

	fe.Send(&pgproto3.Query{String: "COMMIT"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)
	require.Equal(t, []string{`LISTEN "ch2"`, `LISTEN "ch3"`, `LISTEN "ch_chain"`}, fc.Queries())

	// 4. Unsynced extended ROLLBACK followed by extended LISTEN ch_rb + Sync subscribes cleanly.
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Parse{Query: "ROLLBACK"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Parse{Query: "LISTEN ch_rb"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Equal(t, byte('I'), r[len(r)-1].(*pgproto3.ReadyForQuery).TxStatus)
	require.True(t, s.Idle())
	require.Equal(t, []string{`LISTEN "ch2"`, `LISTEN "ch3"`, `LISTEN "ch_chain"`, `LISTEN "ch_rb"`}, fc.Queries())
}

func TestSessionRemapDuringStagedIdleExtendedListenDisconnects(t *testing.T) {
	fcOld := newFakeBrokerConn()
	oldBroker := pubsub.NewBroker(pubsub.Config{
		HeartbeatInterval: -1,
		Dial:              func(ctx context.Context) (pubsub.Conn, error) { return fcOld, nil },
	})
	defer oldBroker.Close()

	fcNew := newFakeBrokerConn()
	newBroker := pubsub.NewBroker(pubsub.Config{
		HeartbeatInterval: -1,
		Dial:              func(ctx context.Context) (pubsub.Conn, error) { return fcNew, nil },
	})
	defer newBroker.Close()

	fe, clientConn, s, done := startSessionPair(t, t.Context(), &pubsubTestBackend{broker: oldBroker}, 0)

	// Stage idle extended LISTEN without any prior subscription (pubsubSub == nil).
	fe.Send(&pgproto3.Parse{Query: "LISTEN events"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	require.NoError(t, fe.Flush())
	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
	for range 3 {
		_, err := fe.Receive()
		require.NoError(t, err)
	}

	// Remap arrives before Sync; sending Sync must disconnect with FATAL 57P01.
	s.RemapBackend(&pubsubTestBackend{broker: newBroker})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())

	msg, err := fe.Receive()
	require.NoError(t, err)
	errResp, ok := msg.(*pgproto3.ErrorResponse)
	require.True(t, ok, "expected FATAL ErrorResponse, got %#v", msg)
	require.Equal(t, "FATAL", errResp.Severity)
	require.Equal(t, pgerrcode.AdminShutdown, errResp.Code)
	require.ErrorIs(t, done(), io.EOF)
	require.Empty(t, fcOld.Queries())
	require.Empty(t, fcNew.Queries())
}

func TestSessionDiscardAllClearsPubSubSubscriptions(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		HeartbeatInterval: -1,
		Dial:              func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	be := &pubsubTestBackend{
		broker: broker,
		acquireFn: func(ctx context.Context, req LinkRequest) (link.Link, error) {
			proxyPg, fakePg := net.Pipe()
			go func() {
				defer fakePg.Close()
				pgBe := pgproto3.NewBackend(fakePg, fakePg)
				if _, err := pgBe.Receive(); err != nil {
					return
				}
				pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("DISCARD ALL")})
				pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				_ = pgBe.Flush()
			}()
			t.Cleanup(func() { _ = proxyPg.Close() })
			return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
		},
	}

	fe, clientConn, s, _ := startSessionPair(t, t.Context(), be, 0)

	fe.Send(&pgproto3.Query{String: "LISTEN ch1"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	connected, chs, subs := broker.Stats()
	require.True(t, connected)
	require.Equal(t, 1, chs)
	require.Equal(t, 1, subs)

	fe.Send(&pgproto3.Query{String: "DISCARD ALL"})
	require.NoError(t, fe.Flush())
	r := readUntilReady(t, fe, clientConn)
	require.Len(t, r, 2)
	require.Equal(t, "DISCARD ALL", string(r[0].(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, byte('I'), r[1].(*pgproto3.ReadyForQuery).TxStatus)

	connected, chs, subs = broker.Stats()
	require.False(t, connected)
	require.Equal(t, 0, chs)
	require.Equal(t, 0, subs)
	require.True(t, fc.closed.Load())
	require.False(t, s.pubsubActive.Load())
}

func TestSessionLocalListenInvalidatesBackendUnnamedStmt(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		HeartbeatInterval: -1,
		Dial:              func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	var closeUnnamedCount atomic.Int32
	be := &pubsubTestBackend{
		broker: broker,
		acquireFn: func(ctx context.Context, req LinkRequest) (link.Link, error) {
			proxyPg, fakePg := net.Pipe()
			go func() {
				defer fakePg.Close()
				pgBe := pgproto3.NewBackend(fakePg, fakePg)
				txStatus := byte('I')
				hasUnnamed := false
				for {
					msg, err := pgBe.Receive()
					if err != nil {
						return
					}
					switch m := msg.(type) {
					case *pgproto3.Query:
						switch m.String {
						case "BEGIN":
							txStatus = 'T'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
						case "ROLLBACK":
							txStatus = 'I'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")})
						}
						hasUnnamed = false
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
						if txStatus == 'I' {
							return
						}
					case *pgproto3.Parse:
						if m.Name == "" {
							hasUnnamed = true
						}
						pgBe.Send(&pgproto3.ParseComplete{})
					case *pgproto3.Close:
						if m.ObjectType == 'S' && m.Name == "" {
							hasUnnamed = false
							closeUnnamedCount.Add(1)
						}
						pgBe.Send(&pgproto3.CloseComplete{})
					case *pgproto3.Bind:
						if m.PreparedStatement == "" && !hasUnnamed {
							txStatus = 'E'
							pgBe.Send(&pgproto3.ErrorResponse{
								Severity: "ERROR",
								Code:     pgerrcode.InvalidSQLStatementName,
								Message:  "unnamed prepared statement does not exist",
							})
						} else {
							pgBe.Send(&pgproto3.BindComplete{})
						}
					case *pgproto3.Execute:
						if txStatus != 'E' {
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("INSERT 0 1")})
						}
					case *pgproto3.Flush:
						_ = pgBe.Flush()
					case *pgproto3.Sync:
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
					}
				}
			}()
			t.Cleanup(func() { _ = proxyPg.Close() })
			return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
		},
	}

	fe, clientConn, _, _ := startSessionPair(t, t.Context(), be, 0)

	// Case 1: simple Query("LISTEN ch") invalidates Postgres's unnamed statement via ProxyCloseReply.
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Parse{Query: "INSERT INTO t VALUES (1)"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Query{String: "LISTEN ch"})
	require.NoError(t, fe.Flush())
	r := readUntilReady(t, fe, clientConn)
	require.Equal(t, "LISTEN", string(r[0].(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, byte('T'), r[1].(*pgproto3.ReadyForQuery).TxStatus)

	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Len(t, r, 2, "ProxyCloseReply CloseComplete must not leak to client")
	require.Equal(t, pgerrcode.InvalidSQLStatementName, r[0].(*pgproto3.ErrorResponse).Code)
	require.Equal(t, byte('E'), r[1].(*pgproto3.ReadyForQuery).TxStatus)
	require.EqualValues(t, 1, closeUnnamedCount.Load())

	fe.Send(&pgproto3.Query{String: "ROLLBACK"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	// Case 2: unnamed Parse("LISTEN ch2") + Close('S', "") also closes Postgres's unnamed statement.
	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Parse{Query: "INSERT INTO t VALUES (2)"})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Parse{Query: "LISTEN ch2"})
	fe.Send(&pgproto3.Close{ObjectType: 'S'})
	fe.Send(&pgproto3.Bind{})
	fe.Send(&pgproto3.Execute{})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Len(t, r, 4)
	require.IsType(t, &pgproto3.ParseComplete{}, r[0])
	require.IsType(t, &pgproto3.CloseComplete{}, r[1])
	require.Equal(t, pgerrcode.InvalidSQLStatementName, r[2].(*pgproto3.ErrorResponse).Code)
	require.Equal(t, byte('E'), r[3].(*pgproto3.ReadyForQuery).TxStatus)
	require.EqualValues(t, 2, closeUnnamedCount.Load())
}

func TestSessionSimpleListenFailureAbortsUnsyncedImplicitTx(t *testing.T) {
	tests := []struct {
		name     string
		setup    func(t *testing.T) (*pubsub.Broker, string)
		wantCode string
	}{
		{
			name: "max_subscriptions_exceeded",
			setup: func(t *testing.T) (*pubsub.Broker, string) {
				fc := newFakeBrokerConn()
				b := pubsub.NewBroker(pubsub.Config{
					MaxSubscriptionsPerSession: 1,
					HeartbeatInterval:          -1,
					Dial:                       func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
				})
				t.Cleanup(b.Close)
				return b, "ch2"
			},
			wantCode: pgerrcode.ProgramLimitExceeded,
		},
		{
			name: "broker_dial_error",
			setup: func(t *testing.T) (*pubsub.Broker, string) {
				b := pubsub.NewBroker(pubsub.Config{
					HeartbeatInterval: -1,
					Dial:              func(ctx context.Context) (pubsub.Conn, error) { return nil, errors.New("dial failed") },
				})
				t.Cleanup(b.Close)
				return b, "ch1"
			},
			wantCode: pgerrcode.ConnectionFailure,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			broker, listenCh := tc.setup(t)
			var sawSync, sawAbort atomic.Bool
			be := &pubsubTestBackend{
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
							switch m := msg.(type) {
							case *pgproto3.Parse:
								pgBe.Send(&pgproto3.ParseComplete{})
							case *pgproto3.Bind:
								pgBe.Send(&pgproto3.BindComplete{})
							case *pgproto3.Execute:
								pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("INSERT 0 1")})
							case *pgproto3.Flush:
								_ = pgBe.Flush()
							case *pgproto3.Sync:
								sawSync.Store(true)
								pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
								_ = pgBe.Flush()
								return
							case *pgproto3.Query:
								if m.String == ";SELECT" {
									sawAbort.Store(true)
									pgBe.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: pgerrcode.SyntaxError, Message: "syntax error"})
									pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
									_ = pgBe.Flush()
									return
								}
							}
						}
					}()
					t.Cleanup(func() { _ = proxyPg.Close() })
					return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
				},
			}

			fe, clientConn, s, _ := startSessionPair(t, t.Context(), be, 0)
			if tc.name == "max_subscriptions_exceeded" {
				fe.Send(&pgproto3.Query{String: "LISTEN ch1"})
				require.NoError(t, fe.Flush())
				_ = readUntilReady(t, fe, clientConn)
			}

			// Start an unsynced implicit transaction with INSERT + Flush.
			fe.Send(&pgproto3.Parse{Query: "INSERT INTO t VALUES (1)"})
			fe.Send(&pgproto3.Bind{})
			fe.Send(&pgproto3.Execute{})
			fe.Send(&pgproto3.Flush{})
			require.NoError(t, fe.Flush())
			require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(2*time.Second)))
			for range 3 {
				_, err := fe.Receive()
				require.NoError(t, err)
			}

			// Failing simple LISTEN must abort the unsynced INSERT via ;SELECT instead of committing via Sync.
			fe.Send(&pgproto3.Query{String: "LISTEN " + listenCh})
			require.NoError(t, fe.Flush())
			r := readUntilReady(t, fe, clientConn)
			require.Len(t, r, 2)
			require.Equal(t, tc.wantCode, r[0].(*pgproto3.ErrorResponse).Code)
			require.Equal(t, byte('I'), r[1].(*pgproto3.ReadyForQuery).TxStatus)
			require.False(t, sawSync.Load(), "unsynced implicit tx must not be committed via Sync")
			require.True(t, sawAbort.Load(), "unsynced implicit tx must be aborted via ;SELECT")
			require.True(t, s.Idle())
			require.Nil(t, s.CurrentLink())
		})
	}
}

func TestSessionBindListenRejectsBackendNamedPortalCollision(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		HeartbeatInterval: -1,
		Dial:              func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	var sawAbort atomic.Bool
	be := &pubsubTestBackend{
		broker: broker,
		acquireFn: func(ctx context.Context, req LinkRequest) (link.Link, error) {
			proxyPg, fakePg := net.Pipe()
			go func() {
				defer fakePg.Close()
				pgBe := pgproto3.NewBackend(fakePg, fakePg)
				txStatus := byte('I')
				for {
					msg, err := pgBe.Receive()
					if err != nil {
						return
					}
					switch m := msg.(type) {
					case *pgproto3.Query:
						switch m.String {
						case "BEGIN":
							txStatus = 'T'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
						case ";SELECT":
							sawAbort.Store(true)
							txStatus = 'E'
							pgBe.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: pgerrcode.SyntaxError, Message: "syntax error"})
						}
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
					case *pgproto3.Parse:
						pgBe.Send(&pgproto3.ParseComplete{})
					case *pgproto3.Bind:
						pgBe.Send(&pgproto3.BindComplete{})
					case *pgproto3.Sync:
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
					}
				}
			}()
			t.Cleanup(func() { _ = proxyPg.Close() })
			return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
		},
	}

	fe, clientConn, s, _ := startSessionPair(t, t.Context(), be, 0)

	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	// Bind SELECT 1 to named backend portal "p1".
	fe.Send(&pgproto3.Parse{Query: "SELECT 1"})
	fe.Send(&pgproto3.Bind{DestinationPortal: "p1"})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	// Binding prepared LISTEN ch to the same portal "p1" must fail with 42P03 and abort the tx.
	fe.Send(&pgproto3.Parse{Name: "l1", Query: "LISTEN ch"})
	fe.Send(&pgproto3.Bind{DestinationPortal: "p1", PreparedStatement: "l1"})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r := readUntilReady(t, fe, clientConn)
	require.Len(t, r, 3)
	require.IsType(t, &pgproto3.ParseComplete{}, r[0])
	require.Equal(t, pgerrcode.DuplicateCursor, r[1].(*pgproto3.ErrorResponse).Code)
	require.Equal(t, byte('E'), r[2].(*pgproto3.ReadyForQuery).TxStatus)
	require.True(t, sawAbort.Load())
	require.Empty(t, s.pubsubPortals)
	require.Empty(t, fc.Queries())
}

func TestSessionBindListenAfterSQLCloseCursor(t *testing.T) {
	fc := newFakeBrokerConn()
	broker := pubsub.NewBroker(pubsub.Config{
		HeartbeatInterval: -1,
		Dial:              func(ctx context.Context) (pubsub.Conn, error) { return fc, nil },
	})
	defer broker.Close()

	be := &pubsubTestBackend{
		broker: broker,
		acquireFn: func(ctx context.Context, req LinkRequest) (link.Link, error) {
			proxyPg, fakePg := net.Pipe()
			go func() {
				defer fakePg.Close()
				pgBe := pgproto3.NewBackend(fakePg, fakePg)
				txStatus := byte('I')
				for {
					msg, err := pgBe.Receive()
					if err != nil {
						return
					}
					switch m := msg.(type) {
					case *pgproto3.Query:
						switch m.String {
						case "BEGIN":
							txStatus = 'T'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
						case "CLOSE p1":
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("CLOSE CURSOR")})
						case "COMMIT":
							txStatus = 'I'
							pgBe.Send(&pgproto3.CommandComplete{CommandTag: []byte("COMMIT")})
						}
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
					case *pgproto3.Parse:
						pgBe.Send(&pgproto3.ParseComplete{})
					case *pgproto3.Bind:
						pgBe.Send(&pgproto3.BindComplete{})
					case *pgproto3.Sync:
						pgBe.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
						_ = pgBe.Flush()
					}
				}
			}()
			t.Cleanup(func() { _ = proxyPg.Close() })
			return link.NewFrontendLink(pgproto3.NewFrontend(proxyPg, proxyPg)), nil
		},
	}

	fe, clientConn, _, _ := startSessionPair(t, t.Context(), be, 0)

	fe.Send(&pgproto3.Query{String: "BEGIN"})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	// Bind SELECT 1 to named backend portal "p1", then close it via SQL CLOSE.
	fe.Send(&pgproto3.Parse{Query: "SELECT 1"})
	fe.Send(&pgproto3.Bind{DestinationPortal: "p1"})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	_ = readUntilReady(t, fe, clientConn)

	fe.Send(&pgproto3.Query{String: "CLOSE p1"})
	require.NoError(t, fe.Flush())
	r := readUntilReady(t, fe, clientConn)
	require.Len(t, r, 2)
	require.Equal(t, "CLOSE CURSOR", string(r[0].(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, byte('T'), r[1].(*pgproto3.ReadyForQuery).TxStatus)

	// Reusing portal "p1" for prepared LISTEN ch must succeed without a false 42P03 error.
	fe.Send(&pgproto3.Parse{Name: "l1", Query: "LISTEN ch"})
	fe.Send(&pgproto3.Bind{DestinationPortal: "p1", PreparedStatement: "l1"})
	fe.Send(&pgproto3.Execute{Portal: "p1"})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Len(t, r, 4)
	require.IsType(t, &pgproto3.ParseComplete{}, r[0])
	require.IsType(t, &pgproto3.BindComplete{}, r[1])
	require.Equal(t, "LISTEN", string(r[2].(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, byte('T'), r[3].(*pgproto3.ReadyForQuery).TxStatus)

	fe.Send(&pgproto3.Query{String: "COMMIT"})
	require.NoError(t, fe.Flush())
	r = readUntilReady(t, fe, clientConn)
	require.Len(t, r, 2)
	require.Equal(t, "COMMIT", string(r[0].(*pgproto3.CommandComplete).CommandTag))
	require.Equal(t, byte('I'), r[1].(*pgproto3.ReadyForQuery).TxStatus)
	require.Equal(t, []string{`LISTEN "ch"`}, fc.Queries())
}
