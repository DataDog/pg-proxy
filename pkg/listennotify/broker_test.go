// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package listennotify

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	pgproxy "github.com/DataDog/pg-proxy"
	"github.com/DataDog/pg-proxy/pkg/sessionsql"
)

// fakeConn simulates a PostgreSQL wire connection for unit testing Broker.
type fakeConn struct {
	mu        sync.Mutex
	queries   []string
	recvCh    chan recvItem
	closed    atomic.Bool
	closeCh   chan struct{}
	closeOnce sync.Once
	autoReply bool
	onQuery   func(sql string, fc *fakeConn)
	sendErr   error
}

type recvItem struct {
	msg pgproto3.BackendMessage
	err error
}

func newFakeConn() *fakeConn {
	return &fakeConn{
		recvCh:    make(chan recvItem, 64),
		closeCh:   make(chan struct{}),
		autoReply: true,
	}
}

func (fc *fakeConn) SendQuery(_ context.Context, sql string) error {
	if fc.closed.Load() {
		return io.EOF
	}
	fc.mu.Lock()
	fc.queries = append(fc.queries, sql)
	err := fc.sendErr
	onQuery := fc.onQuery
	auto := fc.autoReply
	fc.mu.Unlock()
	if err != nil {
		return err
	}
	if onQuery != nil {
		onQuery(sql, fc)
		return nil
	}
	if auto {
		tag := "LISTEN"
		if strings.HasPrefix(sql, "UNLISTEN") {
			tag = "UNLISTEN"
		}
		fc.push(&pgproto3.CommandComplete{CommandTag: []byte(tag)}, nil)
		fc.push(&pgproto3.ReadyForQuery{TxStatus: 'I'}, nil)
	}
	return nil
}

func (fc *fakeConn) push(msg pgproto3.BackendMessage, err error) {
	select {
	case fc.recvCh <- recvItem{msg: msg, err: err}:
	case <-fc.closeCh:
	}
}

func (fc *fakeConn) Receive() (pgproto3.BackendMessage, error) {
	select {
	case item := <-fc.recvCh:
		return item.msg, item.err
	case <-fc.closeCh:
		return nil, io.EOF
	}
}

func (fc *fakeConn) Close() error {
	fc.closed.Store(true)
	fc.closeOnce.Do(func() { close(fc.closeCh) })
	return nil
}

func (fc *fakeConn) Queries() []string {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return slices.Clone(fc.queries)
}

type testSub struct {
	ch           chan Notification
	evicted      chan EvictReason
	evictCnt     atomic.Int32
	rejectReason EvictReason
}

func newTestSub(queueCap int) *testSub {
	return &testSub{
		ch:           make(chan Notification, queueCap),
		evicted:      make(chan EvictReason, 4),
		rejectReason: EvictQueueOverflow,
	}
}

func (s *testSub) Deliver(n Notification) EvictReason {
	select {
	case s.ch <- n:
		return 0
	default:
		return s.rejectReason
	}
}

func (s *testSub) Evict(reason EvictReason) {
	s.evictCnt.Add(1)
	select {
	case s.evicted <- reason:
	default:
	}
}

type metricEvent struct {
	name string
	tags []string
	val  float64
}

type recordingMetrics struct {
	pgproxy.NoopMetrics
	mu     sync.Mutex
	counts []metricEvent
	gauges []metricEvent
	dists  []metricEvent
}

func (m *recordingMetrics) Count(name string, value int64, tags []string, _ float64) error {
	m.mu.Lock()
	m.counts = append(m.counts, metricEvent{name: name, tags: slices.Clone(tags), val: float64(value)})
	m.mu.Unlock()
	return nil
}

func (m *recordingMetrics) Gauge(name string, value float64, tags []string, _ float64) error {
	m.mu.Lock()
	m.gauges = append(m.gauges, metricEvent{name: name, tags: slices.Clone(tags), val: value})
	m.mu.Unlock()
	return nil
}

func (m *recordingMetrics) Distribution(name string, value float64, tags []string, _ float64) error {
	m.mu.Lock()
	m.dists = append(m.dists, metricEvent{name: name, tags: slices.Clone(tags), val: value})
	m.mu.Unlock()
	return nil
}

func (m *recordingMetrics) hasCountWithTag(name, tag string) bool {
	want := pgproxy.MetricName(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ev := range m.counts {
		if ev.name == want && slices.Contains(ev.tags, tag) {
			return true
		}
	}
	return false
}

func TestQueueBudget(t *testing.T) {
	b := NewQueueBudget(100)
	require.Equal(t, int64(100), b.Cap())
	require.Equal(t, int64(0), b.Bytes())

	require.True(t, b.Reserve(60))
	require.Equal(t, int64(60), b.Bytes())
	require.False(t, b.Reserve(41))
	require.Equal(t, int64(60), b.Bytes())
	require.True(t, b.Reserve(40))
	require.Equal(t, int64(100), b.Bytes())

	b.Release(40)
	require.Equal(t, int64(60), b.Bytes())
	b.Release(60)
	require.Equal(t, int64(0), b.Bytes())

	def := NewQueueBudget(0)
	require.Equal(t, DefaultGlobalQueueMaxBytes, def.Cap())
}

func TestBrokerRefCountLifecycle(t *testing.T) {
	var dials atomic.Int32
	var connsMu sync.Mutex
	var conns []*fakeConn

	broker := NewBroker(Config{
		Dial: func(ctx context.Context) (Conn, error) {
			dials.Add(1)
			fc := newFakeConn()
			connsMu.Lock()
			conns = append(conns, fc)
			connsMu.Unlock()
			return fc, nil
		},
	})
	defer broker.Close()

	// Lazy: 0 dials before any subscription.
	require.Equal(t, int32(0), dials.Load())
	connected, chs, subs := broker.Stats()
	require.False(t, connected)
	require.Equal(t, 0, chs)
	require.Equal(t, 0, subs)

	sub1 := newTestSub(16)
	sub2 := newTestSub(16)

	// 0 -> 1 dials lazily and executes LISTEN.
	require.NoError(t, broker.Subscribe(t.Context(), sub1, "orders"))
	require.Equal(t, int32(1), dials.Load())
	require.Equal(t, []string{`LISTEN "orders"`}, conns[0].Queries())

	// Duplicate subscribe for same subscriber is idempotent no-op.
	require.NoError(t, broker.Subscribe(t.Context(), sub1, "orders"))
	require.Equal(t, []string{`LISTEN "orders"`}, conns[0].Queries())

	// 1 -> 2 is a no-op on Postgres.
	require.NoError(t, broker.Subscribe(t.Context(), sub2, "orders"))
	require.Equal(t, []string{`LISTEN "orders"`}, conns[0].Queries())
	connected, chs, subs = broker.Stats()
	require.True(t, connected)
	require.Equal(t, 1, chs)
	require.Equal(t, 2, subs)

	// Fan-out delivers to both subscribers.
	conns[0].push(&pgproto3.NotificationResponse{PID: 42, Channel: "orders", Payload: "id=1"}, nil)
	for _, s := range []*testSub{sub1, sub2} {
		select {
		case n := <-s.ch:
			require.Equal(t, Notification{PID: 42, Channel: "orders", Payload: "id=1"}, n)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for notification")
		}
	}

	// 2 -> 1 is a no-op on Postgres.
	require.NoError(t, broker.Unsubscribe(t.Context(), sub1, "orders"))
	require.Equal(t, []string{`LISTEN "orders"`}, conns[0].Queries())
	require.False(t, conns[0].closed.Load())

	// 1 -> 0 while another channel is active sends UNLISTEN and keeps conn open.
	require.NoError(t, broker.Subscribe(t.Context(), sub2, "other"))
	require.NoError(t, broker.Unsubscribe(t.Context(), sub2, "orders"))
	require.Equal(t, []string{`LISTEN "orders"`, `LISTEN "other"`, `UNLISTEN "orders"`}, conns[0].Queries())
	require.False(t, conns[0].closed.Load())

	// Dropping the last channel lazily closes the broker connection directly.
	require.NoError(t, broker.Unsubscribe(t.Context(), sub2, "other"))
	require.True(t, conns[0].closed.Load())
	connected, chs, subs = broker.Stats()
	require.False(t, connected)
	require.Equal(t, 0, chs)
	require.Equal(t, 0, subs)

	// Next subscribe re-opens lazily.
	require.NoError(t, broker.Subscribe(t.Context(), sub1, "orders"))
	require.Equal(t, int32(2), dials.Load())
	require.Equal(t, []string{`LISTEN "orders"`}, conns[1].Queries())
}

func TestBrokerSubscribeWaitsForListenBeforeReturning(t *testing.T) {
	gate := make(chan struct{})
	fc := newFakeConn()
	fc.autoReply = false
	fc.onQuery = func(sql string, c *fakeConn) {
		go func() {
			<-gate
			// Push a notification BEFORE ReadyForQuery to verify the subscriber
			// is already registered and does not miss it.
			c.push(&pgproto3.NotificationResponse{PID: 7, Channel: "fast", Payload: "early"}, nil)
			c.push(&pgproto3.CommandComplete{CommandTag: []byte("LISTEN")}, nil)
			c.push(&pgproto3.ReadyForQuery{TxStatus: 'I'}, nil)
		}()
	}

	broker := NewBroker(Config{
		Dial: func(ctx context.Context) (Conn, error) { return fc, nil },
	})
	defer broker.Close()

	sub1 := newTestSub(16)
	sub2 := newTestSub(16)

	done1 := make(chan error, 1)
	done2 := make(chan error, 1)
	go func() { done1 <- broker.Subscribe(t.Context(), sub1, "fast") }()
	// Give sub1 time to start LISTEN, then have sub2 also subscribe concurrently.
	require.Eventually(t, func() bool { return len(fc.Queries()) == 1 }, time.Second, 5*time.Millisecond)
	go func() { done2 <- broker.Subscribe(t.Context(), sub2, "fast") }()

	// Neither sub1 nor sub2 may return while LISTEN is still in flight.
	select {
	case <-done1:
		t.Fatal("sub1 returned before LISTEN completed")
	case <-done2:
		t.Fatal("sub2 returned before LISTEN completed")
	case <-time.After(30 * time.Millisecond):
	}

	close(gate)
	require.NoError(t, <-done1)
	require.NoError(t, <-done2)

	// sub1 received the notification that arrived right before ReadyForQuery.
	select {
	case n := <-sub1.ch:
		require.Equal(t, "early", n.Payload)
	case <-time.After(time.Second):
		t.Fatal("sub1 missed early notification")
	}
	// Only one LISTEN was sent to Postgres.
	require.Equal(t, []string{`LISTEN "fast"`}, fc.Queries())
}

func TestBrokerSlowSubscriberEvictionDoesNotBlockHealthy(t *testing.T) {
	fc := newFakeConn()
	broker := NewBroker(Config{
		Dial: func(ctx context.Context) (Conn, error) { return fc, nil },
	})
	defer broker.Close()

	slow := newTestSub(1) // capacity 1, never drained
	healthy := newTestSub(64)

	require.NoError(t, broker.Subscribe(t.Context(), slow, "updates"))
	require.NoError(t, broker.Subscribe(t.Context(), healthy, "updates"))

	// Send 10 notifications; slow fills on #1 and overflows on #2.
	for i := range 10 {
		fc.push(&pgproto3.NotificationResponse{PID: uint32(i), Channel: "updates", Payload: "msg"}, nil)
	}

	// Healthy subscriber must receive all 10 notifications promptly.
	for range 10 {
		select {
		case <-healthy.ch:
		case <-time.After(time.Second):
			t.Fatal("healthy subscriber blocked or missed notification")
		}
	}

	// Slow subscriber must be evicted exactly once and removed from broker.
	select {
	case reason := <-slow.evicted:
		require.Equal(t, EvictQueueOverflow, reason)
	case <-time.After(time.Second):
		t.Fatal("slow subscriber was not evicted")
	}
	require.Eventually(t, func() bool {
		return !broker.IsSubscribed(slow, "updates")
	}, time.Second, 5*time.Millisecond)
	require.Equal(t, int32(1), slow.evictCnt.Load())
	// Healthy subscriber remains subscribed and channel was NOT unlistened.
	require.True(t, broker.IsSubscribed(healthy, "updates"))
	require.Equal(t, []string{`LISTEN "updates"`}, fc.Queries())
}

func TestBrokerDisconnectEvictsAllAndRedialsLazily(t *testing.T) {
	var dials atomic.Int32
	var mu sync.Mutex
	var conns []*fakeConn

	broker := NewBroker(Config{
		Dial: func(ctx context.Context) (Conn, error) {
			dials.Add(1)
			fc := newFakeConn()
			mu.Lock()
			conns = append(conns, fc)
			mu.Unlock()
			return fc, nil
		},
	})
	defer broker.Close()

	sub1 := newTestSub(16)
	sub2 := newTestSub(16)
	require.NoError(t, broker.Subscribe(t.Context(), sub1, "ch1"))
	require.NoError(t, broker.Subscribe(t.Context(), sub2, "ch2"))

	// Simulate primary failover / unexpected broker disconnect.
	conns[0].push(nil, errors.New("connection reset by peer"))

	for _, s := range []*testSub{sub1, sub2} {
		select {
		case reason := <-s.evicted:
			require.Equal(t, EvictBrokerDisconnect, reason)
		case <-time.After(time.Second):
			t.Fatal("subscriber was not evicted on broker disconnect")
		}
	}

	require.Eventually(t, func() bool {
		connected, chs, subs := broker.Stats()
		return !connected && chs == 0 && subs == 0
	}, time.Second, 5*time.Millisecond)

	// Re-subscribing lazily opens a fresh connection.
	sub3 := newTestSub(16)
	require.NoError(t, broker.Subscribe(t.Context(), sub3, "ch1"))
	require.Equal(t, int32(2), dials.Load())
	require.Equal(t, []string{`LISTEN "ch1"`}, conns[1].Queries())
}

func TestBrokerGuardrailsAndMetrics(t *testing.T) {
	rec := &recordingMetrics{}
	t.Cleanup(pgproxy.Bootstrap(pgproxy.Dependencies{Metrics: rec}))

	var failDial atomic.Bool
	fc := newFakeConn()
	broker := NewBroker(Config{
		MaxChannels:                2,
		MaxSubscriptionsPerSession: 2,
		HeartbeatInterval:          -1,
		MetricTags:                 []string{"database:app", "database_cluster:main"},
		Dial: func(ctx context.Context) (Conn, error) {
			if failDial.Load() {
				return nil, errors.New("dial failed")
			}
			return fc, nil
		},
	})
	defer broker.Close()

	sub1 := newTestSub(8)
	sub2 := newTestSub(8)

	failDial.Store(true)
	require.Error(t, broker.Subscribe(t.Context(), sub1, "c1"))
	require.True(t, rec.hasCountWithTag(MetricBrokerConnectAttempts, "outcome:error"))
	failDial.Store(false)

	require.NoError(t, broker.Subscribe(t.Context(), sub1, "c1"))
	require.True(t, rec.hasCountWithTag(MetricBrokerConnectAttempts, "outcome:success"))
	require.NoError(t, broker.Subscribe(t.Context(), sub1, "c2"))
	// Session limit reached for sub1.
	require.ErrorIs(t, broker.Subscribe(t.Context(), sub1, "c3"), ErrMaxSubscriptionsExceeded)
	require.True(t, rec.hasCountWithTag(MetricRejected, "reason:max_subscriptions"))

	// sub2 can still subscribe to an existing channel c1 (doesn't add a new DB channel).
	require.NoError(t, broker.Subscribe(t.Context(), sub2, "c1"))
	// sub2 trying a brand-new 3rd channel hits MaxChannels.
	require.ErrorIs(t, broker.Subscribe(t.Context(), sub2, "c3"), ErrMaxChannelsExceeded)
	require.True(t, rec.hasCountWithTag(MetricRejected, "reason:max_channels"))

	broker.Close()
	require.ErrorIs(t, broker.Subscribe(t.Context(), sub2, "c1"), ErrBrokerClosed)
	require.True(t, rec.hasCountWithTag(MetricRejected, "reason:broker_closed"))
}

func TestBrokerUnsubscribeAllDropsMultipleChannels(t *testing.T) {
	fc := newFakeConn()
	broker := NewBroker(Config{
		Dial: func(ctx context.Context) (Conn, error) { return fc, nil },
	})
	defer broker.Close()

	keep := newTestSub(8)
	sub := newTestSub(8)
	require.NoError(t, broker.Subscribe(t.Context(), keep, "keep"))
	require.NoError(t, broker.Subscribe(t.Context(), sub, "b"))
	require.NoError(t, broker.Subscribe(t.Context(), sub, "a"))
	broker.UnsubscribeAll(sub)

	// Batched into one multi-statement UNLISTEN when other channels remain.
	require.Equal(t, []string{`LISTEN "keep"`, `LISTEN "b"`, `LISTEN "a"`, `UNLISTEN "a"; UNLISTEN "b"`}, fc.Queries())
	require.False(t, fc.closed.Load())

	// Dropping the last subscriber closes the connection immediately.
	broker.UnsubscribeAll(keep)
	require.True(t, fc.closed.Load())
}

func TestBrokerSubscribeDisconnectEvictsExistingSubscriberAndIgnoresCanceledCtx(t *testing.T) {
	fc := newFakeConn()
	broker := NewBroker(Config{
		Dial: func(ctx context.Context) (Conn, error) { return fc, nil },
	})
	defer broker.Close()

	sub := newTestSub(8)
	require.NoError(t, broker.Subscribe(t.Context(), sub, "orders"))

	// Pre-cancelled context must fail without touching the shared broker connection.
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, broker.Subscribe(canceledCtx, sub, "payments"), context.Canceled)
	require.True(t, broker.IsSubscribed(sub, "orders"))
	require.False(t, fc.closed.Load())

	// Transport error during a new LISTEN must also evict sub since it held "orders".
	fc.mu.Lock()
	fc.sendErr = errors.New("broken pipe")
	fc.mu.Unlock()
	require.Error(t, broker.Subscribe(t.Context(), sub, "payments"))
	select {
	case reason := <-sub.evicted:
		require.Equal(t, EvictBrokerDisconnect, reason)
	case <-time.After(time.Second):
		t.Fatal("existing subscriber was not evicted after broker disconnect during Subscribe")
	}
}

func TestBrokerHeartbeatEvictsOnDemotedPrimary(t *testing.T) {
	rec := &recordingMetrics{}
	t.Cleanup(pgproxy.Bootstrap(pgproxy.Dependencies{Metrics: rec}))

	var inRecovery atomic.Bool
	var probes atomic.Int32

	fc := newFakeConn()
	fc.autoReply = false
	fc.onQuery = func(sql string, c *fakeConn) {
		if sql == heartbeatQuery {
			probes.Add(1)
			val := []byte("f")
			if inRecovery.Load() {
				val = []byte("t")
			}
			c.push(&pgproto3.RowDescription{}, nil)
			c.push(&pgproto3.DataRow{Values: [][]byte{val}}, nil)
			c.push(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}, nil)
			c.push(&pgproto3.ReadyForQuery{TxStatus: 'I'}, nil)
			return
		}
		c.push(&pgproto3.CommandComplete{CommandTag: []byte("LISTEN")}, nil)
		c.push(&pgproto3.ReadyForQuery{TxStatus: 'I'}, nil)
	}

	broker := NewBroker(Config{
		HeartbeatInterval: 15 * time.Millisecond,
		HeartbeatTimeout:  200 * time.Millisecond,
		Dial:              func(ctx context.Context) (Conn, error) { return fc, nil },
	})
	defer broker.Close()

	sub := newTestSub(8)
	require.NoError(t, broker.Subscribe(t.Context(), sub, "orders"))

	// Wait for at least two healthy probes ("f") and confirm subscriber stays active.
	require.Eventually(t, func() bool { return probes.Load() >= 2 }, time.Second, 5*time.Millisecond)
	select {
	case reason := <-sub.evicted:
		t.Fatalf("healthy primary probe unexpectedly evicted subscriber: %v", reason)
	default:
	}

	// Simulate demotion to standby (pg_is_in_recovery() == "t") without TCP close.
	inRecovery.Store(true)

	select {
	case reason := <-sub.evicted:
		require.Equal(t, EvictBrokerDisconnect, reason)
	case <-time.After(time.Second):
		t.Fatal("subscriber was not evicted when primary entered recovery")
	}
	require.True(t, fc.closed.Load())
	require.True(t, rec.hasCountWithTag(MetricBrokerDisconnects, "reason:demoted_primary"))
	require.Eventually(t, func() bool {
		connected, chs, subs := broker.Stats()
		return !connected && chs == 0 && subs == 0
	}, time.Second, 5*time.Millisecond)
}

func TestBrokerHeartbeatEvictsOnBlackholedPrimary(t *testing.T) {
	rec := &recordingMetrics{}
	t.Cleanup(pgproxy.Bootstrap(pgproxy.Dependencies{Metrics: rec}))

	fc := newFakeConn()
	fc.autoReply = false
	fc.onQuery = func(sql string, c *fakeConn) {
		if sql == heartbeatQuery {
			// Blackhole: never reply to heartbeat.
			return
		}
		c.push(&pgproto3.CommandComplete{CommandTag: []byte("LISTEN")}, nil)
		c.push(&pgproto3.ReadyForQuery{TxStatus: 'I'}, nil)
	}

	broker := NewBroker(Config{
		HeartbeatInterval: 15 * time.Millisecond,
		HeartbeatTimeout:  40 * time.Millisecond,
		Dial:              func(ctx context.Context) (Conn, error) { return fc, nil },
	})
	defer broker.Close()

	sub := newTestSub(8)
	require.NoError(t, broker.Subscribe(t.Context(), sub, "orders"))

	select {
	case reason := <-sub.evicted:
		require.Equal(t, EvictBrokerDisconnect, reason)
	case <-time.After(time.Second):
		t.Fatal("subscriber was not evicted when primary blackholed heartbeat")
	}
	require.True(t, fc.closed.Load())
	require.True(t, rec.hasCountWithTag(MetricBrokerDisconnects, "reason:heartbeat_timeout"))
	require.Eventually(t, func() bool {
		connected, chs, subs := broker.Stats()
		return !connected && chs == 0 && subs == 0
	}, time.Second, 5*time.Millisecond)
}

func TestBrokerReadLoopErrorUnblocksBlockedSendQuery(t *testing.T) {
	sendStarted := make(chan struct{})
	fc := newFakeConn()
	fc.autoReply = false
	fc.onQuery = func(sql string, c *fakeConn) {
		if strings.Contains(sql, `"ch1"`) {
			c.push(&pgproto3.CommandComplete{CommandTag: []byte("LISTEN")}, nil)
			c.push(&pgproto3.ReadyForQuery{TxStatus: 'I'}, nil)
			return
		}
		// Simulate a stalled Write under bc.cmdMu until Close() runs.
		close(sendStarted)
		<-c.closeCh
	}

	broker := NewBroker(Config{
		HeartbeatInterval: -1,
		Dial:              func(ctx context.Context) (Conn, error) { return fc, nil },
	})
	defer broker.Close()

	sub := newTestSub(8)
	require.NoError(t, broker.Subscribe(t.Context(), sub, "ch1"))

	errCh := make(chan error, 1)
	go func() {
		errCh <- broker.Subscribe(t.Context(), sub, "ch2")
	}()

	<-sendStarted
	// Inject a readLoop error while SendQuery is blocked inside bc.cmdMu.
	fc.push(nil, errors.New("connection reset"))

	select {
	case err := <-errCh:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("readLoop error did not close connection to unblock SendQuery")
	}
}

func TestBrokerValidateOpsFreedChannels(t *testing.T) {
	fc := newFakeConn()
	broker := NewBroker(Config{
		MaxChannels:                1,
		MaxSubscriptionsPerSession: 2,
		Dial:                       func(ctx context.Context) (Conn, error) { return fc, nil },
	})
	defer broker.Close()

	sub1 := newTestSub(8)
	sub2 := newTestSub(8)
	require.NoError(t, broker.Subscribe(t.Context(), sub1, "ch1"))

	listen := func(ch string) sessionsql.PubSubOp {
		return sessionsql.PubSubOp{Kind: sessionsql.PubSubListen, Channel: ch}
	}
	unlisten := func(ch string) sessionsql.PubSubOp {
		return sessionsql.PubSubOp{Kind: sessionsql.PubSubUnlisten, Channel: ch}
	}
	unlistenAll := sessionsql.PubSubOp{Kind: sessionsql.PubSubUnlistenAll}

	// Sole subscriber freeing ch1 via UNLISTEN or UNLISTEN * frees its MaxChannels slot.
	require.NoError(t, broker.ValidateOps(sub1, nil, []sessionsql.PubSubOp{unlisten("ch1"), listen("ch2")}))
	require.NoError(t, broker.ValidateOps(sub1, nil, []sessionsql.PubSubOp{unlistenAll, listen("ch2")}))
	require.NoError(t, broker.ValidateOps(sub1, []sessionsql.PubSubOp{unlisten("ch1")}, []sessionsql.PubSubOp{listen("ch2")}))

	// Re-listening ch1 after ch2 took the freed slot exceeds MaxChannels.
	require.ErrorIs(t,
		broker.ValidateOps(sub1, nil, []sessionsql.PubSubOp{unlisten("ch1"), listen("ch2"), listen("ch1")}),
		ErrMaxChannelsExceeded,
	)

	// When another subscriber still listens on ch1, UNLISTEN ch1 does not free the broker slot.
	require.NoError(t, broker.Subscribe(t.Context(), sub2, "ch1"))
	require.ErrorIs(t,
		broker.ValidateOps(sub1, nil, []sessionsql.PubSubOp{unlisten("ch1"), listen("ch2")}),
		ErrMaxChannelsExceeded,
	)
}

func TestBrokerApplyOpsAtomicAndRollback(t *testing.T) {
	var failListen atomic.Bool
	var connsMu sync.Mutex
	var conns []*fakeConn
	newConn := func() *fakeConn {
		fc := newFakeConn()
		fc.autoReply = false
		fc.onQuery = func(sql string, c *fakeConn) {
			if failListen.Load() && strings.HasPrefix(sql, "LISTEN ") {
				c.push(&pgproto3.ErrorResponse{
					Severity:            "ERROR",
					SeverityUnlocalized: "ERROR",
					Code:                "42601",
					Message:             "simulated listen error",
				}, nil)
				c.push(&pgproto3.ReadyForQuery{TxStatus: 'I'}, nil)
				return
			}
			tag := "LISTEN"
			if strings.HasPrefix(sql, "UNLISTEN") {
				tag = "UNLISTEN"
			}
			c.push(&pgproto3.CommandComplete{CommandTag: []byte(tag)}, nil)
			c.push(&pgproto3.ReadyForQuery{TxStatus: 'I'}, nil)
		}
		connsMu.Lock()
		conns = append(conns, fc)
		connsMu.Unlock()
		return fc
	}

	broker := NewBroker(Config{
		MaxChannels:                2,
		MaxSubscriptionsPerSession: 2,
		HeartbeatInterval:          -1,
		Dial:                       func(ctx context.Context) (Conn, error) { return newConn(), nil },
	})
	defer broker.Close()

	listen := func(ch string) sessionsql.PubSubOp {
		return sessionsql.PubSubOp{Kind: sessionsql.PubSubListen, Channel: ch}
	}
	unlisten := func(ch string) sessionsql.PubSubOp {
		return sessionsql.PubSubOp{Kind: sessionsql.PubSubUnlisten, Channel: ch}
	}
	unlistenAll := sessionsql.PubSubOp{Kind: sessionsql.PubSubUnlistenAll}

	sub1 := newTestSub(8)
	sub2 := newTestSub(8)

	// Net no-op validates limits without dialing.
	require.NoError(t, broker.ApplyOps(t.Context(), sub1, []sessionsql.PubSubOp{listen("a"), unlisten("a")}))
	connected, chs, subs := broker.Stats()
	require.False(t, connected)
	require.Equal(t, 0, chs)
	require.Equal(t, 0, subs)

	// Batched LISTEN sends a single multi-statement query.
	require.NoError(t, broker.ApplyOps(t.Context(), sub1, []sessionsql.PubSubOp{listen("b"), listen("a")}))
	require.Equal(t, []string{`LISTEN "a"; LISTEN "b"`}, conns[0].Queries())

	// Non-fatal PgError on LISTEN rolls back additions and preserves prior removals.
	failListen.Store(true)
	require.Error(t, broker.ApplyOps(t.Context(), sub1, []sessionsql.PubSubOp{unlisten("a"), listen("c")}))
	failListen.Store(false)
	require.True(t, broker.IsSubscribed(sub1, "a"))
	require.True(t, broker.IsSubscribed(sub1, "b"))
	require.False(t, broker.IsSubscribed(sub1, "c"))

	// Atomic replace at MaxChannels=2: UNLISTEN a; LISTEN c succeeds under one opMu hold.
	require.NoError(t, broker.ApplyOps(t.Context(), sub1, []sessionsql.PubSubOp{unlisten("a"), listen("c")}))
	require.False(t, broker.IsSubscribed(sub1, "a"))
	require.True(t, broker.IsSubscribed(sub1, "b"))
	require.True(t, broker.IsSubscribed(sub1, "c"))

	// UNLISTEN *; LISTEN d swaps all channels atomically.
	require.NoError(t, broker.ApplyOps(t.Context(), sub1, []sessionsql.PubSubOp{unlistenAll, listen("d")}))
	require.Equal(t, []string{"d"}, broker.SubscribedChannels(sub1))

	// Concurrent ApplyOps racing on MaxChannels=2: one wins completely, the other
	// fails with ErrMaxChannelsExceeded and zero partial subscriptions.
	require.NoError(t, broker.ApplyOps(t.Context(), sub1, []sessionsql.PubSubOp{unlistenAll}))
	var wg sync.WaitGroup
	errs := make([]error, 2)
	wg.Go(func() { errs[0] = broker.ApplyOps(t.Context(), sub2, []sessionsql.PubSubOp{listen("e"), listen("f")}) })
	wg.Go(func() { errs[1] = broker.ApplyOps(t.Context(), sub1, []sessionsql.PubSubOp{listen("g")}) })
	wg.Wait()
	if errs[0] == nil {
		require.ErrorIs(t, errs[1], ErrMaxChannelsExceeded)
		require.Equal(t, 2, broker.SubscriptionCount(sub2))
		require.Equal(t, 0, broker.SubscriptionCount(sub1))
	} else {
		require.NoError(t, errs[1])
		require.ErrorIs(t, errs[0], ErrMaxChannelsExceeded)
		require.Equal(t, 1, broker.SubscriptionCount(sub1))
		require.Equal(t, 0, broker.SubscriptionCount(sub2), "failed batch must not partially subscribe")
	}
}

func TestBrokerEnsureConnectedRelease(t *testing.T) {
	var mu sync.Mutex
	var conns []*fakeConn
	broker := NewBroker(Config{
		HeartbeatInterval: 10 * time.Millisecond,
		Dial: func(ctx context.Context) (Conn, error) {
			fc := newFakeConn()
			fc.autoReply = false
			fc.onQuery = func(sql string, c *fakeConn) {
				if sql == heartbeatQuery {
					c.push(&pgproto3.RowDescription{}, nil)
					c.push(&pgproto3.DataRow{Values: [][]byte{[]byte("f")}}, nil)
					c.push(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}, nil)
					c.push(&pgproto3.ReadyForQuery{TxStatus: 'I'}, nil)
					return
				}
				tag := "LISTEN"
				if strings.HasPrefix(sql, "UNLISTEN") {
					tag = "UNLISTEN"
				}
				c.push(&pgproto3.CommandComplete{CommandTag: []byte(tag)}, nil)
				c.push(&pgproto3.ReadyForQuery{TxStatus: 'I'}, nil)
			}
			mu.Lock()
			conns = append(conns, fc)
			mu.Unlock()
			return fc, nil
		},
	})
	defer broker.Close()

	// Releasing an unused EnsureConnected closes the connection and leaks 0 goroutines.
	release, err := broker.EnsureConnected(t.Context())
	require.NoError(t, err)
	connected, chs, subs := broker.Stats()
	require.True(t, connected)
	require.Equal(t, 0, chs)
	require.Equal(t, 0, subs)

	release()
	release() // idempotent
	require.True(t, conns[0].closed.Load())
	connected, _, _ = broker.Stats()
	require.False(t, connected)
	goleak.VerifyNone(t)

	// Releasing after a subscriber registers keeps the connection open.
	release, err = broker.EnsureConnected(t.Context())
	require.NoError(t, err)
	sub := newTestSub(8)
	require.NoError(t, broker.Subscribe(t.Context(), sub, "orders"))
	require.Len(t, conns, 2)

	release()
	require.False(t, conns[1].closed.Load())
	connected, chs, subs = broker.Stats()
	require.True(t, connected)
	require.Equal(t, 1, chs)
	require.Equal(t, 1, subs)

	// An active preflight keeps the connection open across Unsubscribe until released.
	release, err = broker.EnsureConnected(t.Context())
	require.NoError(t, err)
	require.NoError(t, broker.Unsubscribe(t.Context(), sub, "orders"))
	require.False(t, conns[1].closed.Load())
	require.Equal(t, []string{`LISTEN "orders"`, `UNLISTEN "orders"`}, conns[1].Queries())

	release()
	require.True(t, conns[1].closed.Load())
	connected, _, _ = broker.Stats()
	require.False(t, connected)
	goleak.VerifyNone(t)
}
