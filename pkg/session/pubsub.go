// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	pgproxy "github.com/DataDog/pg-proxy"
	"github.com/DataDog/pg-proxy/pkg/actions"
	"github.com/DataDog/pg-proxy/pkg/listennotify"
	"github.com/DataDog/pg-proxy/pkg/query"
	"github.com/DataDog/pg-proxy/pkg/sessionsql"
)

const (
	pubsubWriteTimeout         = 5 * time.Second
	pubsubEvictionWriteTimeout = 500 * time.Millisecond
	queuedEntryOverhead        = 48
	pubsubMaxBatchCount        = 256
	pubsubMaxBatchBytes        = 64 << 10 // 64 KiB
	maxBackendUnwrapDepth      = 256
)

var errSubscriberEvicted = errors.New("listen/notify subscriber evicted")

// ListenNotifyBackend is an optional interface implemented by backends that
// support multiplexed LISTEN/UNLISTEN via a per-cluster listennotify.Broker.
type ListenNotifyBackend interface {
	ListenNotifyBroker() *listennotify.Broker
	ListenNotifyEnabled() bool
}

type queuedNotification struct {
	notification listennotify.Notification
	enqueuedAt   time.Time
	bytes        int64
}

// notificationQueue is a mutex-guarded, dynamically-grown FIFO queue bounded by
// per-subscriber bytes, global QueueBudget bytes, and oldest-entry lag. It
// holds zero allocated entries when idle and releases its backing slice once
// drained empty.
type notificationQueue struct {
	mu             sync.Mutex
	items          []queuedNotification
	head           int
	bytes          int64
	highWaterBytes int64
	maxBytes       int64
	maxLag         time.Duration
	budget         *listennotify.QueueBudget
	closed         bool
}

func newNotificationQueue(maxBytes int64, maxLag time.Duration, budget *listennotify.QueueBudget) notificationQueue {
	return notificationQueue{
		maxBytes: maxBytes,
		maxLag:   maxLag,
		budget:   budget,
	}
}

func (q *notificationQueue) enqueue(n listennotify.Notification, now time.Time) (reason listennotify.EvictReason, wake bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return listennotify.EvictBrokerClosed, false
	}
	if q.maxLag > 0 && q.head < len(q.items) && now.Sub(q.items[q.head].enqueuedAt) > q.maxLag {
		q.closed = true
		return listennotify.EvictSlowLag, false
	}
	entryBytes := queuedEntryOverhead + int64(len(n.Channel)+len(n.Payload))
	if entryBytes > q.maxBytes-q.bytes {
		q.closed = true
		return listennotify.EvictQueueOverflow, false
	}
	if q.budget != nil && !q.budget.Reserve(entryBytes) {
		q.closed = true
		return listennotify.EvictGlobalBudget, false
	}
	q.bytes += entryBytes
	if q.bytes > q.highWaterBytes {
		q.highWaterBytes = q.bytes
	}
	wasEmpty := q.head == len(q.items)
	q.items = append(q.items, queuedNotification{
		notification: n,
		enqueuedAt:   now,
		bytes:        entryBytes,
	})
	return 0, wasEmpty
}

func (q *notificationQueue) dequeueBatch(dst []queuedNotification, maxCount int, maxBytes int64, now time.Time) ([]queuedNotification, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.head == len(q.items) {
		return dst[:0], false
	}
	if q.maxLag > 0 && now.Sub(q.items[q.head].enqueuedAt) > q.maxLag {
		q.closed = true
		return dst[:0], true
	}
	batch := dst[:0]
	var freedBytes int64
	var batchWireBytes int64
	for q.head < len(q.items) && len(batch) < maxCount {
		item := q.items[q.head]
		wireBytes := int64(11 + len(item.notification.Channel) + len(item.notification.Payload))
		if len(batch) > 0 && batchWireBytes+wireBytes > maxBytes {
			break
		}
		batch = append(batch, item)
		q.items[q.head] = queuedNotification{}
		q.head++
		freedBytes += item.bytes
		batchWireBytes += wireBytes
	}
	q.bytes -= freedBytes
	if q.bytes < 0 {
		q.bytes = 0
	}
	if q.head == len(q.items) {
		q.items = nil
		q.head = 0
	} else if q.head >= 64 && q.head*2 >= len(q.items) {
		remaining := copy(q.items, q.items[q.head:])
		clear(q.items[remaining:])
		q.items = q.items[:remaining]
		q.head = 0
	}
	if q.budget != nil && freedBytes > 0 {
		q.budget.Release(freedBytes)
	}
	return batch, false
}

func (q *notificationQueue) oldestEnqueuedAt() (time.Time, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.head == len(q.items) {
		return time.Time{}, false
	}
	return q.items[q.head].enqueuedAt, true
}

func (q *notificationQueue) closeAndRelease() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	freed := q.bytes
	q.bytes = 0
	q.items = nil
	q.head = 0
	if q.budget != nil && freed > 0 {
		q.budget.Release(freed)
	}
	return q.highWaterBytes
}

// sessionSubscriber adapts a Session to listennotify.Subscriber with a
// byte-capped, lag-bounded notification queue and a dedicated async writer
// goroutine started lazily on the session's first LISTEN.
type sessionSubscriber struct {
	session *Session
	broker  *listennotify.Broker
	queue   notificationQueue
	wakeCh  chan struct{}

	paused   atomic.Bool
	resumeCh chan struct{}
	inWrite  atomic.Bool

	evictOnce     sync.Once
	evictCh       chan struct{}
	evictReason   atomic.Uint32
	highWaterOnce sync.Once

	stopping atomic.Bool
	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}
}

func newSessionSubscriber(s *Session, broker *listennotify.Broker) *sessionSubscriber {
	sub := &sessionSubscriber{
		session:  s,
		broker:   broker,
		queue:    newNotificationQueue(broker.SubscriberQueueMaxBytes(), broker.SubscriberMaxLag(), broker.GlobalQueueBudget()),
		wakeCh:   make(chan struct{}, 1),
		resumeCh: make(chan struct{}, 1),
		evictCh:  make(chan struct{}),
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
	if s.link.held() || s.flushingReply {
		sub.paused.Store(true)
	}
	go sub.writeLoop()
	return sub
}

// Deliver enqueues n without blocking. Returning 0 means accepted; returning a
// non-zero EvictReason signals that the notification was rejected (queue byte
// overflow, global budget exhaustion, or lag exceeded) so the broker evicts
// this subscriber. Once rejected, the subscriber is latched as evicted so no
// later notification can slip through and create a silent gap.
func (sub *sessionSubscriber) Deliver(n listennotify.Notification) listennotify.EvictReason {
	if r := listennotify.EvictReason(sub.evictReason.Load()); r != 0 {
		return r
	}
	if sub.stopping.Load() {
		return listennotify.EvictBrokerClosed
	}
	reason, wake := sub.queue.enqueue(n, time.Now())
	if reason != 0 {
		if reason.IsSlowSubscriber() {
			sub.evictReason.CompareAndSwap(0, uint32(reason))
			sub.session.pubsubEvicted.CompareAndSwap(0, uint32(reason))
		}
		return reason
	}
	if wake {
		select {
		case sub.wakeCh <- struct{}{}:
		default:
		}
	}
	return 0
}

// Evict is called by the broker outside broker locks when this subscriber must
// disconnect (queue overflow, global budget, lag exceeded, broker disconnect,
// or shutdown).
func (sub *sessionSubscriber) Evict(reason listennotify.EvictReason) {
	sub.evictOnce.Do(func() {
		sub.evictReason.Store(uint32(reason))
		sub.session.pubsubEvicted.Store(uint32(reason))
		sub.queue.closeAndRelease()
		close(sub.evictCh)
		if reason == listennotify.EvictWriteFailed {
			sub.session.pubsubFatalSent.Store(true)
			sub.session.clientDisconnected.Store(true)
			sub.session.forceCloseClientConn()
		} else if sub.inWrite.Load() && sub.session.clientNetConn != nil {
			// Bound any already-blocked Write on a dead/stalled peer so
			// writeLoop finishes cleanly or times out promptly.
			_ = sub.session.clientNetConn.SetWriteDeadline(time.Now().Add(pubsubEvictionWriteTimeout))
		}
	})
}

func (sub *sessionSubscriber) setPaused(paused bool) {
	prev := sub.paused.Swap(paused)
	if prev && !paused {
		select {
		case sub.resumeCh <- struct{}{}:
		default:
		}
	}
}

func (sub *sessionSubscriber) stop() {
	sub.stopping.Store(true)
	sub.stopOnce.Do(func() { close(sub.stopCh) })
}

func (sub *sessionSubscriber) releaseAndRecordHighWater() {
	highWater := sub.queue.closeAndRelease()
	sub.highWaterOnce.Do(func() {
		sub.broker.RecordSubscriberHighWater(highWater)
	})
}

func shouldSendFatalForEviction(reason listennotify.EvictReason) bool {
	switch reason {
	case listennotify.EvictQueueOverflow,
		listennotify.EvictGlobalBudget,
		listennotify.EvictSlowLag,
		listennotify.EvictBrokerDisconnect,
		listennotify.EvictBrokerClosed:
		return true
	default:
		return false
	}
}

func (sub *sessionSubscriber) maybeHandleEvictionOnStop() {
	reason := listennotify.EvictReason(sub.evictReason.Load())
	if shouldSendFatalForEviction(reason) {
		sub.handleEviction()
	}
}

func (sub *sessionSubscriber) evictSlowLagFromWriteLoop() {
	if sub.evictReason.CompareAndSwap(0, uint32(listennotify.EvictSlowLag)) {
		sub.session.pubsubEvicted.CompareAndSwap(0, uint32(listennotify.EvictSlowLag))
		sub.queue.closeAndRelease()
		sub.broker.RecordSlowSubscriberEviction(sub, listennotify.EvictSlowLag)
		sub.handleEviction()
		sub.broker.UnsubscribeAll(sub)
		return
	}
	sub.handleEviction()
}

// waitWhilePaused sleeps until the subscriber is unpaused, stopped, evicted,
// or the oldest buffered notification exceeds SubscriberMaxLag. Returns true
// when writeLoop should exit.
func (sub *sessionSubscriber) waitWhilePaused() bool {
	for sub.paused.Load() {
		oldestAt, hasItems := sub.queue.oldestEnqueuedAt()
		if hasItems && sub.queue.maxLag > 0 {
			remaining := sub.queue.maxLag - time.Since(oldestAt)
			if remaining <= 0 {
				sub.evictSlowLagFromWriteLoop()
				return true
			}
			timer := time.NewTimer(remaining)
			select {
			case <-sub.stopCh:
				timer.Stop()
				sub.maybeHandleEvictionOnStop()
				return true
			case <-sub.evictCh:
				timer.Stop()
				sub.handleEviction()
				return true
			case <-sub.resumeCh:
				timer.Stop()
				return false
			case <-timer.C:
			}
			continue
		}
		select {
		case <-sub.stopCh:
			sub.maybeHandleEvictionOnStop()
			return true
		case <-sub.evictCh:
			sub.handleEviction()
			return true
		case <-sub.resumeCh:
			return false
		case <-sub.wakeCh:
		}
	}
	return false
}

func (sub *sessionSubscriber) writeLoop() {
	defer func() {
		sub.releaseAndRecordHighWater()
		close(sub.doneCh)
	}()
	var buf []byte
	var batch []queuedNotification
	for {
		select {
		case <-sub.stopCh:
			sub.maybeHandleEvictionOnStop()
			return
		case <-sub.evictCh:
			sub.handleEviction()
			return
		default:
		}

		if sub.paused.Load() {
			if sub.waitWhilePaused() {
				return
			}
			continue
		}

		var lagExceeded bool
		batch, lagExceeded = sub.queue.dequeueBatch(batch, pubsubMaxBatchCount, pubsubMaxBatchBytes, time.Now())
		if lagExceeded {
			sub.evictSlowLagFromWriteLoop()
			return
		}
		if len(batch) == 0 {
			if sub.paused.Load() {
				continue
			}
			select {
			case <-sub.stopCh:
				sub.maybeHandleEvictionOnStop()
				return
			case <-sub.evictCh:
				sub.handleEviction()
				return
			case <-sub.wakeCh:
			case <-sub.resumeCh:
			}
			continue
		}

		if err := sub.flushNotifications(batch, &buf); err != nil {
			if errors.Is(err, errSubscriberEvicted) {
				sub.handleEviction()
				return
			}
			if sub.stopping.Load() {
				sub.maybeHandleEvictionOnStop()
				return
			}
			// Client write failed or timed out mid-frame: suppress FATAL on a
			// potentially torn wire and close silently.
			sub.session.pubsubFatalSent.Store(true)
			sub.session.clientDisconnected.Store(true)
			sub.session.forceCloseClientConn()
			if sub.evictReason.CompareAndSwap(0, uint32(listennotify.EvictWriteFailed)) {
				sub.session.pubsubEvicted.CompareAndSwap(0, uint32(listennotify.EvictWriteFailed))
				sub.broker.RecordSlowSubscriberEviction(sub, listennotify.EvictWriteFailed)
			}
			sub.broker.UnsubscribeAll(sub)
			return
		}
	}
}

func (sub *sessionSubscriber) flushNotifications(batch []queuedNotification, buf *[]byte) error {
	s := sub.session
	if s.clientNetConn == nil {
		var sent bool
		s.clientWriteMu.Lock()
		if sub.evictReason.Load() != 0 {
			s.clientWriteMu.Unlock()
			return errSubscriberEvicted
		}
		for _, item := range batch {
			n := item.notification
			if !sub.broker.IsSubscribed(sub, n.Channel) {
				continue
			}
			s.clientConn.Send(&pgproto3.NotificationResponse{PID: n.PID, Channel: n.Channel, Payload: n.Payload})
			sent = true
		}
		var err error
		if sent {
			err = s.clientConn.Flush()
		}
		s.clientWriteMu.Unlock()
		return err
	}

	b := (*buf)[:0]
	var err error
	for _, item := range batch {
		n := item.notification
		if !sub.broker.IsSubscribed(sub, n.Channel) {
			continue
		}
		b, err = (&pgproto3.NotificationResponse{PID: n.PID, Channel: n.Channel, Payload: n.Payload}).Encode(b)
		if err != nil {
			return err
		}
	}
	if len(b) == 0 {
		return nil
	}

	s.clientWriteMu.Lock()
	sub.inWrite.Store(true)
	if sub.evictReason.Load() != 0 {
		sub.inWrite.Store(false)
		s.clientWriteMu.Unlock()
		return errSubscriberEvicted
	}
	_ = s.clientNetConn.SetWriteDeadline(time.Now().Add(pubsubWriteTimeout))
	if sub.evictReason.Load() != 0 {
		_ = s.clientNetConn.SetWriteDeadline(time.Now().Add(pubsubEvictionWriteTimeout))
	}
	_, writeErr := s.clientNetConn.Write(b)
	sub.inWrite.Store(false)
	if writeErr == nil {
		_ = s.clientNetConn.SetWriteDeadline(time.Time{})
	}
	s.clientWriteMu.Unlock()

	if cap(b) <= maxRetainedReplyBufCap {
		*buf = b[:0]
	} else {
		*buf = nil
	}
	return writeErr
}

func pubSubEvictionErrorResponse(reason listennotify.EvictReason) *pgproto3.ErrorResponse {
	msg := "terminating connection due to listen/notify broker disconnect"
	switch reason {
	case listennotify.EvictQueueOverflow:
		msg = "listen/notify queue overflow; reconnect and resync"
	case listennotify.EvictGlobalBudget:
		msg = "listen/notify global queue budget exceeded; reconnect and resync"
	case listennotify.EvictSlowLag:
		msg = "listen/notify subscriber lag exceeded; reconnect and resync"
	case listennotify.EvictBrokerClosed:
		msg = drainMessage
	}
	return &pgproto3.ErrorResponse{
		Severity: "FATAL",
		Code:     pgerrcode.AdminShutdown,
		Message:  msg,
	}
}

func (sub *sessionSubscriber) handleEviction() {
	reason := listennotify.EvictReason(sub.evictReason.Load())
	if !shouldSendFatalForEviction(reason) {
		sub.session.forceCloseClientConn()
		return
	}
	sub.session.writeFatalAndCloseForPubSub(pubSubEvictionErrorResponse(reason))
}

func (s *Session) finishPubSubEviction() error {
	// Ensure writeLoop delivers any pending FATAL 57P01 and closes the client
	// connection before handleOneMessage tears down the session.
	s.stopPubSubSubscriber()
	reason := listennotify.EvictReason(s.pubsubEvicted.Load())
	if shouldSendFatalForEviction(reason) {
		s.writeFatalAndCloseForPubSub(pubSubEvictionErrorResponse(reason))
	} else {
		s.forceCloseClientConn()
	}
	return fmt.Errorf("session evicted by listen/notify broker: %w", io.EOF)
}

func (s *Session) writeFatalAndCloseForPubSub(errResp *pgproto3.ErrorResponse) {
	if !s.pubsubFatalSent.CompareAndSwap(false, true) {
		s.forceCloseClientConn()
		return
	}
	s.clientWriteMu.Lock()
	if s.clientNetConn != nil {
		if buf, err := errResp.Encode(nil); err == nil {
			_ = s.clientNetConn.SetWriteDeadline(time.Now().Add(pubsubEvictionWriteTimeout))
			_, _ = s.clientNetConn.Write(buf)
			_ = s.clientNetConn.SetWriteDeadline(time.Time{})
		}
	} else {
		s.clientConn.Send(errResp)
		_ = s.clientConn.Flush()
	}
	s.clientWriteMu.Unlock()
	s.forceCloseClientConn()
}

func (s *Session) forceCloseClientConn() {
	if s.clientNetConn != nil {
		_ = s.clientNetConn.Close()
	}
}

func (s *Session) setPubSubPaused(paused bool) {
	if s.pubsubSub != nil {
		s.pubsubSub.setPaused(paused)
	}
}

func (s *Session) listenNotifyState() (*listennotify.Broker, bool, error) {
	b := s.backend
	for range maxBackendUnwrapDepth {
		if b == nil {
			return nil, false, nil
		}
		if lnb, ok := b.(ListenNotifyBackend); ok {
			return lnb.ListenNotifyBroker(), lnb.ListenNotifyEnabled(), nil
		}
		u, ok := b.(interface{ Unwrap() Backend })
		if !ok {
			return nil, false, nil
		}
		b = u.Unwrap()
	}
	return nil, false, fmt.Errorf("backend unwrap chain exceeded maximum depth of %d", maxBackendUnwrapDepth)
}

func (s *Session) pubsubBroker() (*listennotify.Broker, error) {
	broker, _, err := s.listenNotifyState()
	return broker, err
}

func (s *Session) ensurePubSubSubscriber(broker *listennotify.Broker) *sessionSubscriber {
	if s.pubsubSub == nil {
		s.pubsubSub = newSessionSubscriber(s, broker)
		s.pubsubActive.Store(true)
	}
	return s.pubsubSub
}

func (s *Session) stopPubSubSubscriber() {
	sub := s.pubsubSub
	if sub == nil {
		return
	}
	s.pubsubSub = nil
	s.pubsubActive.Store(false)
	sub.broker.UnsubscribeAll(sub)
	sub.stop()

	// Allow an in-flight notification frame a brief window to finish cleanly
	// before interrupting it with a write deadline, so we don't split a wire
	// frame right before drain/remap sends FATAL 57P01.
	timer := time.NewTimer(pubsubEvictionWriteTimeout)
	defer timer.Stop()
	select {
	case <-sub.doneCh:
		return
	case <-timer.C:
	}
	// Interrupted mid-write: suppress subsequent FATAL writes on a potentially
	// partial frame and force-close the socket instead.
	s.pubsubFatalSent.Store(true)
	s.clientDisconnected.Store(true)
	if s.clientNetConn != nil {
		_ = s.clientNetConn.SetWriteDeadline(time.Now())
	}
	s.forceCloseClientConn()
	<-sub.doneCh
}

func (s *Session) resetPendingPubSubTxState() {
	s.pendingPubSubOps = nil
	s.pendingPubSubInExplicitTx = false
	s.pendingPubSubErrored = false
}

func (s *Session) closePubSub() {
	s.resetPendingPubSubTxState()
	s.pubsubExtendedActive = false
	s.unsyncedTxEnded = false
	s.pubsubPortals = nil
	s.stopPubSubSubscriber()
}

func (s *Session) clearPubSubPortals() {
	clear(s.pubsubPortals)
}

func noBrokerListenErrorResponse(enabled bool) *pgproto3.ErrorResponse {
	msg := "LISTEN is not enabled on this proxy"
	if enabled {
		msg = "LISTEN is enabled but not supported by this backend pool"
	}
	return &pgproto3.ErrorResponse{
		Severity: "ERROR",
		Code:     pgerrcode.FeatureNotSupported,
		Message:  msg,
	}
}

func (s *Session) recordNoBrokerListenRejected(enabled bool) {
	tag := "reason:disabled"
	if enabled {
		tag = "reason:unsupported_backend"
	}
	s.metrics.Count(
		listennotify.MetricRejected,
		1,
		newMetricTags(appendTags(s.obsVals.metricTags, tag)),
	)
}

func (s *Session) handleNoBrokerListenNotifyMessage(msg pgproto3.FrontendMessage, enabled bool) (bool, error) {
	switch m := msg.(type) {
	case *pgproto3.Query:
		ops, ok := sessionsql.ParsePubSub(m.String)
		if !ok {
			if !s.link.held() {
				s.pubsubExtendedActive = false
				s.clearPubSubPortals()
			} else {
				// A simple Query destroys the unnamed portal in PostgreSQL.
				delete(s.pubsubPortals, "")
			}
			return false, nil
		}
		return true, s.handleNoBrokerSimpleQuery(m, ops, enabled)

	case *pgproto3.Parse:
		op, ok := sessionsql.ParseSinglePubSub(m.Query)
		if !ok {
			if m.Name == "" {
				delete(s.pubsubStmts, "")
			} else if _, exists := s.pubsubStmts[m.Name]; exists {
				return true, s.handlePubSubDuplicateStmt(m)
			}
			return false, nil
		}
		if op.Kind == sessionsql.PubSubListen {
			return true, s.rejectNoBrokerListenExtended(m, enabled)
		}
		return true, s.handlePubSubParse(m, op)

	case *pgproto3.Describe:
		if m.ObjectType == 'S' {
			if _, ok := s.pubsubStmts[m.Name]; ok {
				return true, s.handlePubSubDescribeStmt(m)
			}
		}
		if m.ObjectType == 'P' {
			if _, ok := s.pubsubPortals[m.Name]; ok {
				return true, s.handlePubSubDescribePortal(m)
			}
		}
		return false, nil

	case *pgproto3.Bind:
		if op, ok := s.pubsubStmts[m.PreparedStatement]; ok {
			return true, s.handlePubSubBind(m, op)
		}
		if m.DestinationPortal == "" {
			delete(s.pubsubPortals, "")
		} else if _, exists := s.pubsubPortals[m.DestinationPortal]; exists {
			return true, s.handlePubSubDuplicatePortal(m)
		}
		return false, nil

	case *pgproto3.Execute:
		if op, ok := s.pubsubPortals[m.Portal]; ok {
			if op.Kind == sessionsql.PubSubListen {
				return true, s.rejectNoBrokerListenExtended(m, enabled)
			}
			return true, s.handleNoBrokerUnlistenExecute(m, op)
		}
		return false, nil

	case *pgproto3.Close:
		if m.ObjectType == 'S' {
			if _, ok := s.pubsubStmts[m.Name]; ok {
				return true, s.handlePubSubCloseStmt(m)
			}
		}
		if m.ObjectType == 'P' {
			if _, ok := s.pubsubPortals[m.Name]; ok {
				return true, s.handlePubSubClosePortal(m)
			}
		}
		return false, nil

	case *pgproto3.Flush:
		if !s.link.held() && s.pubsubExtendedActive {
			s.observePubSubFrontendMessage(m)
			return true, nil
		}
		return false, nil

	case *pgproto3.Sync:
		if !s.link.held() && s.pubsubExtendedActive {
			s.observePubSubFrontendMessage(m)
			s.pubsubExtendedActive = false
			s.clearPubSubPortals()
			s.obsVals.traceState.FinishRootTrace()
			return true, s.sendLocalPubSubReply(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		}
		return false, nil
	}
	return false, nil
}

func (s *Session) handleNoBrokerSimpleQuery(q *pgproto3.Query, ops []sessionsql.PubSubOp, enabled bool) error {
	s.pubsubExtendedActive = false
	if s.link.held() {
		if s.link.TxStatus() == query.InErroredTransaction {
			s.clearPubSubPortals()
			return s.forwardNormalClientMessage(q)
		}
		discarded, err := s.flushPendingPgBeforePubSub()
		if err != nil {
			return err
		}
		if discarded {
			return nil
		}
		if s.link.held() && s.link.TxStatus() == query.InErroredTransaction {
			s.clearPubSubPortals()
			return s.forwardNormalClientMessage(q)
		}
	}

	if hasPubSubListen(ops) {
		s.observePubSubFrontendMessage(q)
		s.recordQueryObserved()
		s.invalidateUnnamedStmt()
		s.clearPubSubPortals()
		s.recordNoBrokerListenRejected(enabled)

		txStatus := query.Idle
		if s.link.held() {
			if abortErr := s.abortBackendTxOnLocalPubSubError(); abortErr != nil {
				return abortErr
			}
			txStatus = s.link.TxStatus()
			if s.link.Idle() {
				s.invalidatePendingStmts(false)
				s.releaseCurrentLink(false)
			}
		}
		errResp := noBrokerListenErrorResponse(enabled)
		s.obsVals.traceState.FinishRootTrace(errors.New(errResp.Message))
		return s.sendLocalPubSubReply(
			errResp,
			&pgproto3.ReadyForQuery{TxStatus: txStatusByte(txStatus)},
		)
	}

	if s.link.held() && (s.link.TxStatus() == query.Idle || s.unsyncedTxEnded) {
		syncErrResp, err := s.syncHeldIdleLinkBeforeSimplePubSub(nil)
		if err != nil {
			return err
		}
		if syncErrResp != nil {
			status := query.Idle
			if s.link.held() {
				status = s.link.TxStatus()
			} else {
				s.clearPubSubPortals()
			}
			s.obsVals.traceState.FinishRootTrace(pgconn.ErrorResponseToPgError(syncErrResp))
			return s.sendLocalPubSubReply(
				syncErrResp,
				&pgproto3.ReadyForQuery{TxStatus: txStatusByte(status)},
			)
		}
	}

	if s.link.held() && s.link.TxStatus() == query.InErroredTransaction {
		s.clearPubSubPortals()
		return s.forwardNormalClientMessage(q)
	}

	s.observePubSubFrontendMessage(q)
	s.recordQueryObserved()
	if s.link.held() {
		s.invalidateUnnamedStmtOnHeldLink()
	} else {
		s.invalidateUnnamedStmt()
	}
	s.clearPubSubPortals()

	txStatus := query.Idle
	if s.link.held() {
		txStatus = s.link.TxStatus()
	}
	replies := make([]pgproto3.BackendMessage, 0, len(ops)+1)
	for _, op := range ops {
		replies = append(replies, pubSubCommandComplete(op))
	}
	replies = append(replies, &pgproto3.ReadyForQuery{TxStatus: txStatusByte(txStatus)})
	s.obsVals.traceState.FinishRootTrace()
	return s.sendLocalPubSubReply(replies...)
}

func (s *Session) rejectNoBrokerListenExtended(msg pgproto3.FrontendMessage, enabled bool) error {
	if s.link.held() && s.link.TxStatus() == query.InErroredTransaction {
		return s.forwardNormalClientMessage(msg)
	}
	discarded, err := s.flushPendingPgBeforePubSub()
	if err != nil {
		return err
	}
	if discarded {
		return nil
	}
	if s.link.held() && s.link.TxStatus() == query.InErroredTransaction {
		return s.forwardNormalClientMessage(msg)
	}
	s.observePubSubFrontendMessage(msg)
	if _, isParse := msg.(*pgproto3.Parse); isParse {
		s.recordQueryObserved()
	}
	s.recordNoBrokerListenRejected(enabled)
	return s.finishLocalExtendedError(noBrokerListenErrorResponse(enabled))
}

func (s *Session) handleNoBrokerUnlistenExecute(m *pgproto3.Execute, op sessionsql.PubSubOp) error {
	discarded, err := s.flushPendingPgBeforePubSub()
	if err != nil {
		return err
	}
	if discarded {
		return nil
	}
	s.observePubSubFrontendMessage(m)
	if s.link.held() && s.link.TxStatus() == query.InErroredTransaction {
		return s.finishLocalExtendedError(inFailedSQLTransactionErrorResponse())
	}
	if !s.link.held() {
		s.pubsubExtendedActive = true
	}
	return s.sendLocalPubSubReply(pubSubCommandComplete(op))
}

// handlePubSubMessage intercepts LISTEN / UNLISTEN / UNLISTEN * statements
// (both simple and extended query protocol). When no broker is configured,
// LISTEN is rejected with SQLSTATE 0A000 instead of passing through to a pooled
// backend while UNLISTEN / UNLISTEN * succeed locally as no-ops. It returns
// (true, err) if msg was completely handled locally.
func (s *Session) handlePubSubMessage(msg pgproto3.FrontendMessage) (bool, error) {
	if s.discardUntilSync {
		if _, isSync := msg.(*pgproto3.Sync); isSync && !s.link.held() {
			s.pubsubExtendedActive = false
			s.clearPubSubPortals()
		}
		return false, nil
	}
	broker, enabled, err := s.listenNotifyState()
	if err != nil {
		return true, err
	}
	if broker == nil {
		return s.handleNoBrokerListenNotifyMessage(msg, enabled)
	}

	switch m := msg.(type) {
	case *pgproto3.Query:
		ops, ok := sessionsql.ParsePubSub(m.String)
		if !ok {
			if !s.link.held() {
				s.pubsubExtendedActive = false
				s.clearPubSubPortals()
				if len(s.pendingPubSubOps) > 0 {
					pending := s.pendingPubSubOps
					s.resetPendingPubSubTxState()
					if err := s.applyPubSubOps(broker, pending); err != nil {
						if s.pubsubEvicted.Load() != 0 {
							return true, s.finishPubSubEviction()
						}
						s.observePubSubFrontendMessage(m)
						s.obsVals.traceState.FinishRootTrace(err)
						return true, s.sendLocalPubSubReply(
							pubSubErrorResponse(err),
							&pgproto3.ReadyForQuery{TxStatus: 'I'},
						)
					}
				}
			} else {
				// A simple Query destroys the unnamed portal in PostgreSQL.
				delete(s.pubsubPortals, "")
			}
			return false, nil
		}
		return true, s.handlePubSubSimpleQuery(broker, m, ops)

	case *pgproto3.Parse:
		op, ok := sessionsql.ParseSinglePubSub(m.Query)
		if !ok {
			// Non-pubsub Parse: clear any stale unnamed pubsub statement (even when
			// AutoPreparedStmtsEnabled skips invalidateUnnamedStmt) and reject named
			// collisions with local pubsub statements.
			if m.Name == "" {
				delete(s.pubsubStmts, "")
			} else if _, exists := s.pubsubStmts[m.Name]; exists {
				return true, s.handlePubSubDuplicateStmt(m)
			}
			return false, nil
		}
		return true, s.handlePubSubParse(m, op)

	case *pgproto3.Describe:
		if m.ObjectType == 'S' {
			if _, ok := s.pubsubStmts[m.Name]; ok {
				return true, s.handlePubSubDescribeStmt(m)
			}
		}
		if m.ObjectType == 'P' {
			if _, ok := s.pubsubPortals[m.Name]; ok {
				return true, s.handlePubSubDescribePortal(m)
			}
		}
		return false, nil

	case *pgproto3.Bind:
		if op, ok := s.pubsubStmts[m.PreparedStatement]; ok {
			return true, s.handlePubSubBind(m, op)
		}
		// Non-pubsub Bind: clear any stale unnamed pubsub portal so Execute("")
		// runs the new portal on Postgres instead of a previous LISTEN portal,
		// and reject collisions with an existing named pubsub portal.
		if m.DestinationPortal == "" {
			delete(s.pubsubPortals, "")
		} else if _, exists := s.pubsubPortals[m.DestinationPortal]; exists {
			return true, s.handlePubSubDuplicatePortal(m)
		}
		return false, nil

	case *pgproto3.Execute:
		if op, ok := s.pubsubPortals[m.Portal]; ok {
			return true, s.handlePubSubExecute(broker, m, op)
		}
		return false, nil

	case *pgproto3.Close:
		if m.ObjectType == 'S' {
			if _, ok := s.pubsubStmts[m.Name]; ok {
				return true, s.handlePubSubCloseStmt(m)
			}
		}
		if m.ObjectType == 'P' {
			if _, ok := s.pubsubPortals[m.Name]; ok {
				return true, s.handlePubSubClosePortal(m)
			}
		}
		return false, nil

	case *pgproto3.Flush:
		if !s.link.held() && s.pubsubExtendedActive {
			s.observePubSubFrontendMessage(m)
			return true, nil
		}
		return false, nil

	case *pgproto3.Sync:
		if !s.link.held() && s.pubsubExtendedActive {
			s.observePubSubFrontendMessage(m)
			s.pubsubExtendedActive = false
			s.clearPubSubPortals()
			if len(s.pendingPubSubOps) > 0 {
				ops := s.pendingPubSubOps
				s.resetPendingPubSubTxState()
				if err := s.applyPubSubOps(broker, ops); err != nil {
					if s.pubsubEvicted.Load() != 0 {
						return true, s.finishPubSubEviction()
					}
					s.obsVals.traceState.FinishRootTrace(err)
					return true, s.sendLocalPubSubReply(
						pubSubErrorResponse(err),
						&pgproto3.ReadyForQuery{TxStatus: 'I'},
					)
				}
			}
			s.obsVals.traceState.FinishRootTrace()
			return true, s.sendLocalPubSubReply(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		}
		return false, nil
	}
	return false, nil
}

func (s *Session) observePubSubFrontendMessage(msg pgproto3.FrontendMessage) {
	s.obsVals.traceState.AddMessage(msg)
	s.notifyFrontendMessage(msg)
}

func (s *Session) sendLocalPubSubReply(msgs ...pgproto3.BackendMessage) error {
	for _, msg := range msgs {
		s.notifyBackendMessage(msg)
	}
	s.clientWriteMu.Lock()
	for _, msg := range msgs {
		s.clientConn.Send(msg)
	}
	err := s.clientConn.Flush()
	s.clientWriteMu.Unlock()
	if err != nil {
		s.clientDisconnected.Store(true)
		return fmt.Errorf("error flushing proxied msg(s) to client: %w", err)
	}
	s.notifyClientFlushSucceeded()
	return nil
}

// flushPendingPgBeforePubSub drains any buffered PG messages on the held link
// so replies stay in strict wire order and any prior error enters discardUntilSync.
func (s *Session) flushPendingPgBeforePubSub() (discarded bool, err error) {
	if !s.link.held() || s.link.NextExpectation() == query.NoReply {
		return false, nil
	}
	s.link.Send(&pgproto3.Flush{}, query.NoReply)
	return s.flushPostgres()
}

func inFailedSQLTransactionErrorResponse() *pgproto3.ErrorResponse {
	return &pgproto3.ErrorResponse{
		Severity: "ERROR",
		Code:     pgerrcode.InFailedSQLTransaction,
		Message:  "current transaction is aborted, commands ignored until end of transaction block",
	}
}

func isFatalSeverity(unlocalized, localized string) bool {
	sev := cmp.Or(unlocalized, localized)
	return sev == "FATAL" || sev == "PANIC"
}

// drainCommittedLinkOnPubSubApplyErr consumes an immediately-following
// ReadyForQuery after applyPubSubOps fails on CommandComplete("COMMIT"), so a
// healthy idle pooled backend connection can be returned to the pool instead
// of being destroyed as tx_open by close().
func (s *Session) drainCommittedLinkOnPubSubApplyErr(action query.PgMessageAction) {
	if action.ResolveReplyExpectation {
		s.link.ResolveNextExpectation()
	}
	next := s.link.NextExpectation()
	if next != query.QueryReply && next != query.SyncReply {
		return
	}
	for {
		msg, err := s.link.Receive()
		if err != nil {
			return
		}
		switch m := msg.(type) {
		case *pgproto3.CopyInResponse, *pgproto3.CopyBothResponse:
			return
		case *pgproto3.ErrorResponse:
			if isFatalSeverity(m.SeverityUnlocalized, m.Severity) {
				return
			}
		case *pgproto3.ReadyForQuery:
			status, err := query.TxStatusFromByte(m.TxStatus)
			if err != nil {
				return
			}
			s.link.ResolveNextExpectation()
			s.link.HandleReadyForQuery(status)
			if s.link.Idle() {
				s.invalidatePendingStmts(false)
				s.releaseCurrentLink(false)
			}
			return
		}
	}
}

// invalidateUnnamedStmtOnHeldLink forgets the session's unnamed prepared
// statement and, when the held backend link currently has an unnamed statement
// prepared on Postgres, queues Close('S', "") with ProxyCloseReply so Postgres
// drops it without forwarding CloseComplete to the client.
func (s *Session) invalidateUnnamedStmtOnHeldLink() {
	s.invalidateUnnamedStmt()
	if s.link.held() && s.unnamedStmtOnLink {
		s.unnamedStmtOnLink = false
		s.link.Send(&pgproto3.Close{ObjectType: 'S'}, query.ProxyCloseReply)
	}
}

func hasPubSubListen(ops []sessionsql.PubSubOp) bool {
	for _, op := range ops {
		if op.Kind == sessionsql.PubSubListen {
			return true
		}
	}
	return false
}

// abortBackendTxOnLocalPubSubError aborts any active (explicit or unsynced
// implicit) Postgres transaction on the held link and drops any staged ops
// when a local pubsub error occurs, matching PostgreSQL's transaction-abort
// semantics.
func (s *Session) abortBackendTxOnLocalPubSubError() error {
	s.clearPubSubPortals()
	s.clearBackendPortals()
	s.resetPendingPubSubTxState()
	if !s.link.held() || s.link.TxStatus() == query.InErroredTransaction {
		return nil
	}
	// Send a minimal syntax error on the held backend link and silently drain
	// its ErrorResponse + ReadyForQuery ('I' for rolled-back implicit tx, 'E'
	// for aborted explicit tx) without forwarding to the client.
	// A simple Query destroys any unnamed prepared statement on that backend link.
	s.unnamedStmtOnLink = false
	s.link.Send(&pgproto3.Query{String: ";SELECT"}, query.QueryReply)
	if err := s.link.Flush(); err != nil {
		return fmt.Errorf("error aborting backend transaction after local pubsub error: %w", err)
	}
	for {
		msg, err := s.link.Receive()
		if err != nil {
			return fmt.Errorf("error draining backend transaction abort: %w", err)
		}
		if er, ok := msg.(*pgproto3.ErrorResponse); ok && isFatalSeverity(er.SeverityUnlocalized, er.Severity) {
			return pgconn.ErrorResponseToPgError(er)
		}
		if rfq, ok := msg.(*pgproto3.ReadyForQuery); ok {
			status, err := query.TxStatusFromByte(rfq.TxStatus)
			if err != nil {
				return err
			}
			s.link.ResolveNextExpectation()
			s.link.HandleReadyForQuery(status)
			s.unsyncedTxEnded = false
			return nil
		}
	}
}

func (s *Session) finishLocalExtendedError(errResp *pgproto3.ErrorResponse) error {
	s.resetPendingPubSubTxState()
	s.pubsubExtendedActive = false
	s.clearPubSubPortals()
	if s.link.held() && s.link.TxStatus() != query.InErroredTransaction {
		if err := s.abortBackendTxOnLocalPubSubError(); err != nil {
			return err
		}
	}
	s.setDiscardUntilSync(true)
	if err := s.sendLocalPubSubReply(errResp); err != nil {
		return err
	}
	if !s.link.held() {
		return s.drainUntilSync()
	}
	return nil
}

// syncHeldIdleLinkBeforeSimplePubSub settles an unsynced extended-query pipeline
// on a held backend link (where TxStatus is still Idle because no Sync was sent
// yet) by sending Sync and draining to ReadyForQuery. If Postgres reports a
// non-FATAL ErrorResponse during Sync, it is cloned and returned so the caller
// forwards it to the client and aborts the simple pubsub query. Otherwise, if
// the backend is idle after Sync, any staged pubsub ops from the completed
// implicit transaction are applied and the link is released cleanly.
func (s *Session) syncHeldIdleLinkBeforeSimplePubSub(broker *listennotify.Broker) (*pgproto3.ErrorResponse, error) {
	s.link.Send(&pgproto3.Sync{}, query.SyncReply)
	if err := s.link.Flush(); err != nil {
		return nil, fmt.Errorf("error syncing backend link before simple pubsub query: %w", err)
	}
	var syncErrResp *pgproto3.ErrorResponse
	for {
		msg, err := s.link.Receive()
		if err != nil {
			return nil, fmt.Errorf("error draining backend sync before simple pubsub query: %w", err)
		}
		switch m := msg.(type) {
		case *pgproto3.ErrorResponse:
			if isFatalSeverity(m.SeverityUnlocalized, m.Severity) {
				return nil, pgconn.ErrorResponseToPgError(m)
			}
			if syncErrResp == nil {
				cp := *m
				cp.UnknownFields = maps.Clone(m.UnknownFields)
				syncErrResp = &cp
			}
			if len(s.pendingPubSubOps) > 0 {
				s.resetPendingPubSubTxState()
				s.pendingPubSubErrored = true
			}
		case *pgproto3.ReadyForQuery:
			status, err := query.TxStatusFromByte(m.TxStatus)
			if err != nil {
				return nil, err
			}
			s.link.ResolveNextExpectation()
			s.link.HandleReadyForQuery(status)
			s.unsyncedTxEnded = false
			switch status {
			case query.Idle:
				s.clearPubSubPortals()
				s.clearBackendPortals()
				ops := s.pendingPubSubOps
				inExplicit := s.pendingPubSubInExplicitTx
				errored := s.pendingPubSubErrored
				s.resetPendingPubSubTxState()
				s.invalidatePendingStmts(false)
				s.releaseCurrentLink(false)
				if syncErrResp != nil {
					return syncErrResp, nil
				}
				if broker != nil && len(ops) > 0 && !inExplicit && !errored {
					if err := s.applyPubSubOps(broker, ops); err != nil {
						return nil, fmt.Errorf("error applying committed listen/unlisten ops: %w", err)
					}
				}
			case query.InTransaction:
				if len(s.pendingPubSubOps) > 0 {
					s.pendingPubSubInExplicitTx = true
				}
				s.pendingPubSubErrored = false
			case query.InErroredTransaction:
				s.clearPubSubPortals()
				s.clearBackendPortals()
				s.resetPendingPubSubTxState()
			}
			return syncErrResp, nil
		}
	}
}

func (s *Session) handlePubSubSimpleQuery(broker *listennotify.Broker, q *pgproto3.Query, ops []sessionsql.PubSubOp) error {
	s.pubsubExtendedActive = false
	if s.link.held() {
		if s.link.TxStatus() == query.InErroredTransaction {
			s.clearPubSubPortals()
			return s.forwardNormalClientMessage(q)
		}
		discarded, err := s.flushPendingPgBeforePubSub()
		if err != nil {
			return err
		}
		if discarded {
			return nil
		}
		if s.link.held() && (s.link.TxStatus() == query.Idle || s.unsyncedTxEnded) {
			// Pre-check broker limits and reachability BEFORE sending Sync so a
			// failing simple LISTEN aborts any unsynced implicit transaction
			// instead of committing it.
			var releasePreflight func()
			preErr := broker.ValidateOps(s.pubsubSub, s.pendingPubSubOps, ops)
			if preErr == nil && hasPubSubListen(ops) {
				releasePreflight, preErr = broker.EnsureConnected(context.Background())
				if releasePreflight != nil {
					defer releasePreflight()
				}
			}
			if preErr != nil {
				s.observePubSubFrontendMessage(q)
				s.recordQueryObserved()
				s.invalidateUnnamedStmt()
				s.clearPubSubPortals()
				if abortErr := s.abortBackendTxOnLocalPubSubError(); abortErr != nil {
					return abortErr
				}
				txStatus := query.Idle
				if s.link.held() {
					txStatus = s.link.TxStatus()
					if s.link.Idle() {
						s.invalidatePendingStmts(false)
						s.releaseCurrentLink(false)
					}
				}
				if s.pubsubEvicted.Load() != 0 {
					return s.finishPubSubEviction()
				}
				s.obsVals.traceState.FinishRootTrace(preErr)
				return s.sendLocalPubSubReply(
					pubSubErrorResponse(preErr),
					&pgproto3.ReadyForQuery{TxStatus: txStatusByte(txStatus)},
				)
			}

			syncErrResp, err := s.syncHeldIdleLinkBeforeSimplePubSub(broker)
			if err != nil {
				if s.pubsubEvicted.Load() != 0 {
					return s.finishPubSubEviction()
				}
				return err
			}
			if syncErrResp != nil {
				status := query.Idle
				if s.link.held() {
					status = s.link.TxStatus()
				} else {
					s.clearPubSubPortals()
				}
				s.obsVals.traceState.FinishRootTrace(pgconn.ErrorResponseToPgError(syncErrResp))
				return s.sendLocalPubSubReply(
					syncErrResp,
					&pgproto3.ReadyForQuery{TxStatus: txStatusByte(status)},
				)
			}
		}
	}

	if s.link.held() {
		if s.link.TxStatus() == query.InErroredTransaction {
			s.clearPubSubPortals()
			return s.forwardNormalClientMessage(q)
		}

		s.observePubSubFrontendMessage(q)
		s.recordQueryObserved()
		s.clearPubSubPortals()

		if err := broker.ValidateOps(s.pubsubSub, s.pendingPubSubOps, ops); err != nil {
			s.invalidateUnnamedStmt()
			if abortErr := s.abortBackendTxOnLocalPubSubError(); abortErr != nil {
				return abortErr
			}
			s.obsVals.traceState.FinishRootTrace(err)
			return s.sendLocalPubSubReply(
				pubSubErrorResponse(err),
				&pgproto3.ReadyForQuery{TxStatus: txStatusByte(s.link.TxStatus())},
			)
		}
		s.invalidateUnnamedStmtOnHeldLink()
		s.stagePubSubOps(ops)
		replies := make([]pgproto3.BackendMessage, 0, len(ops)+1)
		for _, op := range ops {
			replies = append(replies, pubSubCommandComplete(op))
		}
		replies = append(replies, &pgproto3.ReadyForQuery{TxStatus: txStatusByte(s.link.TxStatus())})
		s.obsVals.traceState.FinishRootTrace()
		return s.sendLocalPubSubReply(replies...)
	}

	// Idle autocommit: commit any prior unsynced implicit extended ops first,
	// then pre-validate and apply this batch atomically with zero pooled checkouts.
	s.observePubSubFrontendMessage(q)
	s.recordQueryObserved()
	s.invalidateUnnamedStmt()
	s.clearPubSubPortals()

	if len(s.pendingPubSubOps) > 0 {
		pending := s.pendingPubSubOps
		s.resetPendingPubSubTxState()
		if err := s.applyPubSubOps(broker, pending); err != nil {
			if s.pubsubEvicted.Load() != 0 {
				return s.finishPubSubEviction()
			}
			s.obsVals.traceState.FinishRootTrace(err)
			return s.sendLocalPubSubReply(
				pubSubErrorResponse(err),
				&pgproto3.ReadyForQuery{TxStatus: 'I'},
			)
		}
	}

	if err := broker.ValidateOps(s.pubsubSub, nil, ops); err != nil {
		s.obsVals.traceState.FinishRootTrace(err)
		return s.sendLocalPubSubReply(
			pubSubErrorResponse(err),
			&pgproto3.ReadyForQuery{TxStatus: 'I'},
		)
	}
	if err := s.applyPubSubOps(broker, ops); err != nil {
		if s.pubsubEvicted.Load() != 0 {
			return s.finishPubSubEviction()
		}
		s.obsVals.traceState.FinishRootTrace(err)
		return s.sendLocalPubSubReply(
			pubSubErrorResponse(err),
			&pgproto3.ReadyForQuery{TxStatus: 'I'},
		)
	}
	replies := make([]pgproto3.BackendMessage, 0, len(ops)+1)
	for _, op := range ops {
		replies = append(replies, pubSubCommandComplete(op))
	}
	replies = append(replies, &pgproto3.ReadyForQuery{TxStatus: 'I'})
	s.obsVals.traceState.FinishRootTrace()
	return s.sendLocalPubSubReply(replies...)
}

func (s *Session) handlePubSubParse(m *pgproto3.Parse, op sessionsql.PubSubOp) error {
	if s.link.held() && s.link.TxStatus() == query.InErroredTransaction {
		return s.forwardNormalClientMessage(m)
	}
	discarded, err := s.flushPendingPgBeforePubSub()
	if err != nil {
		return err
	}
	if discarded {
		return nil
	}
	if s.link.held() && s.link.TxStatus() == query.InErroredTransaction {
		return s.forwardNormalClientMessage(m)
	}

	s.observePubSubFrontendMessage(m)
	s.recordQueryObserved()

	if m.Name != "" {
		_, dupLocal := s.pubsubStmts[m.Name]
		if dupLocal || s.pStmtState.FindKnownNamedStmtFromClientName(m.Name) != nil {
			return s.finishLocalExtendedError(actions.BuildPreparedStatementAlreadyExistsErrorResponse(m.Name))
		}
	} else {
		s.invalidateUnnamedStmtOnHeldLink()
		if s.autoPreparedStatementsEnabled() {
			s.pStmtState.DeallocateNamedStmtFromClientName("")
		}
	}

	if s.pubsubStmts == nil {
		s.pubsubStmts = make(map[string]sessionsql.PubSubOp, 4)
	}
	s.pubsubStmts[m.Name] = op
	if !s.link.held() {
		s.pubsubExtendedActive = true
	}
	return s.sendLocalPubSubReply(&pgproto3.ParseComplete{})
}

func (s *Session) handlePubSubDuplicateStmt(m *pgproto3.Parse) error {
	discarded, err := s.flushPendingPgBeforePubSub()
	if err != nil {
		return err
	}
	if discarded {
		return nil
	}
	s.observePubSubFrontendMessage(m)
	if s.link.held() && s.link.TxStatus() == query.InErroredTransaction {
		return s.finishLocalExtendedError(inFailedSQLTransactionErrorResponse())
	}
	return s.finishLocalExtendedError(actions.BuildPreparedStatementAlreadyExistsErrorResponse(m.Name))
}

func (s *Session) handlePubSubDuplicatePortal(m *pgproto3.Bind) error {
	discarded, err := s.flushPendingPgBeforePubSub()
	if err != nil {
		return err
	}
	if discarded {
		return nil
	}
	s.observePubSubFrontendMessage(m)
	if s.link.held() && s.link.TxStatus() == query.InErroredTransaction {
		return s.finishLocalExtendedError(inFailedSQLTransactionErrorResponse())
	}
	return s.finishLocalExtendedError(&pgproto3.ErrorResponse{
		Severity: "ERROR",
		Code:     pgerrcode.DuplicateCursor,
		Message:  fmt.Sprintf("cursor %q already exists", m.DestinationPortal),
	})
}

func (s *Session) handlePubSubDescribeStmt(m *pgproto3.Describe) error {
	discarded, err := s.flushPendingPgBeforePubSub()
	if err != nil {
		return err
	}
	if discarded {
		return nil
	}
	s.observePubSubFrontendMessage(m)
	if s.link.held() && s.link.TxStatus() == query.InErroredTransaction {
		return s.finishLocalExtendedError(inFailedSQLTransactionErrorResponse())
	}
	if !s.link.held() {
		s.pubsubExtendedActive = true
	}
	return s.sendLocalPubSubReply(&pgproto3.ParameterDescription{}, &pgproto3.NoData{})
}

func (s *Session) handlePubSubDescribePortal(m *pgproto3.Describe) error {
	discarded, err := s.flushPendingPgBeforePubSub()
	if err != nil {
		return err
	}
	if discarded {
		return nil
	}
	s.observePubSubFrontendMessage(m)
	if s.link.held() && s.link.TxStatus() == query.InErroredTransaction {
		return s.finishLocalExtendedError(inFailedSQLTransactionErrorResponse())
	}
	if !s.link.held() {
		s.pubsubExtendedActive = true
	}
	return s.sendLocalPubSubReply(&pgproto3.NoData{})
}

func (s *Session) handlePubSubBind(m *pgproto3.Bind, op sessionsql.PubSubOp) error {
	discarded, err := s.flushPendingPgBeforePubSub()
	if err != nil {
		return err
	}
	if discarded {
		return nil
	}
	s.observePubSubFrontendMessage(m)
	if s.link.held() && s.link.TxStatus() == query.InErroredTransaction {
		return s.finishLocalExtendedError(inFailedSQLTransactionErrorResponse())
	}
	if m.DestinationPortal != "" {
		_, dupLocal := s.pubsubPortals[m.DestinationPortal]
		_, dupBackend := s.backendPortals[m.DestinationPortal]
		if dupLocal || dupBackend {
			return s.finishLocalExtendedError(&pgproto3.ErrorResponse{
				Severity: "ERROR",
				Code:     pgerrcode.DuplicateCursor,
				Message:  fmt.Sprintf("cursor %q already exists", m.DestinationPortal),
			})
		}
	}
	if len(m.Parameters) > 0 {
		return s.finishLocalExtendedError(&pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     pgerrcode.ProtocolViolation,
			Message:  fmt.Sprintf("bind message supplies %d parameters, but prepared statement requires 0", len(m.Parameters)),
		})
	}
	if s.pubsubPortals == nil {
		s.pubsubPortals = make(map[string]sessionsql.PubSubOp, 2)
	}
	s.pubsubPortals[m.DestinationPortal] = op
	if !s.link.held() {
		s.pubsubExtendedActive = true
	}
	return s.sendLocalPubSubReply(&pgproto3.BindComplete{})
}

func (s *Session) handlePubSubExecute(broker *listennotify.Broker, m *pgproto3.Execute, op sessionsql.PubSubOp) error {
	discarded, err := s.flushPendingPgBeforePubSub()
	if err != nil {
		return err
	}
	if discarded {
		return nil
	}
	s.observePubSubFrontendMessage(m)
	if s.link.held() && s.link.TxStatus() == query.InErroredTransaction {
		return s.finishLocalExtendedError(inFailedSQLTransactionErrorResponse())
	}
	ops := []sessionsql.PubSubOp{op}
	if err := broker.ValidateOps(s.pubsubSub, s.pendingPubSubOps, ops); err != nil {
		return s.finishLocalExtendedError(pubSubErrorResponse(err))
	}
	s.stagePubSubOps(ops)
	if !s.link.held() {
		s.pubsubExtendedActive = true
	}
	return s.sendLocalPubSubReply(pubSubCommandComplete(op))
}

func (s *Session) handlePubSubCloseStmt(m *pgproto3.Close) error {
	discarded, err := s.flushPendingPgBeforePubSub()
	if err != nil {
		return err
	}
	if discarded {
		return nil
	}
	s.observePubSubFrontendMessage(m)
	delete(s.pubsubStmts, m.Name)
	if m.Name == "" && s.autoPreparedStatementsEnabled() {
		s.pStmtState.DeallocateNamedStmtFromClientName("")
	}
	if !s.link.held() {
		s.pubsubExtendedActive = true
	}
	return s.sendLocalPubSubReply(&pgproto3.CloseComplete{})
}

func (s *Session) handlePubSubClosePortal(m *pgproto3.Close) error {
	discarded, err := s.flushPendingPgBeforePubSub()
	if err != nil {
		return err
	}
	if discarded {
		return nil
	}
	s.observePubSubFrontendMessage(m)
	delete(s.pubsubPortals, m.Name)
	if !s.link.held() {
		s.pubsubExtendedActive = true
	}
	return s.sendLocalPubSubReply(&pgproto3.CloseComplete{})
}

func (s *Session) stagePubSubOps(ops []sessionsql.PubSubOp) {
	s.pendingPubSubOps = append(s.pendingPubSubOps, ops...)
	if s.link.held() && s.link.TxStatus() == query.InTransaction && !s.unsyncedTxEnded {
		s.pendingPubSubInExplicitTx = true
	}
}

// applyPubSubOps applies ops atomically on broker using a detached background
// context (bounded by the broker's command timeout) so cancelling one session
// context during drain can never tear down the shared broker connection for
// other clients.
func (s *Session) applyPubSubOps(broker *listennotify.Broker, ops []sessionsql.PubSubOp) error {
	if len(ops) == 0 {
		return nil
	}
	if s.pubsubEvicted.Load() != 0 {
		return io.EOF
	}
	sub := s.pubsubSub
	if sub == nil {
		hasListen := false
		for _, op := range ops {
			if op.Kind == sessionsql.PubSubListen {
				hasListen = true
				break
			}
		}
		if !hasListen {
			return nil
		}
		sub = s.ensurePubSubSubscriber(broker)
	}
	defer func() {
		if s.pubsubEvicted.Load() == 0 && s.pubsubSub != nil && broker.SubscriptionCount(s.pubsubSub) == 0 {
			s.stopPubSubSubscriber()
		}
	}()
	return broker.ApplyOps(context.Background(), sub, ops)
}

func pubSubCommandComplete(op sessionsql.PubSubOp) *pgproto3.CommandComplete {
	if op.Kind == sessionsql.PubSubListen {
		return &pgproto3.CommandComplete{CommandTag: []byte("LISTEN")}
	}
	return &pgproto3.CommandComplete{CommandTag: []byte("UNLISTEN")}
}

func pubSubErrorResponse(err error) *pgproto3.ErrorResponse {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return &pgproto3.ErrorResponse{
			Severity: pgErr.Severity,
			Code:     pgErr.Code,
			Message:  pgErr.Message,
			Detail:   pgErr.Detail,
			Hint:     pgErr.Hint,
		}
	}
	code := pgerrcode.ConnectionFailure
	if errors.Is(err, listennotify.ErrMaxChannelsExceeded) || errors.Is(err, listennotify.ErrMaxSubscriptionsExceeded) {
		code = pgerrcode.ProgramLimitExceeded
	}
	return &pgproto3.ErrorResponse{
		Severity: "ERROR",
		Code:     code,
		Message:  err.Error(),
	}
}

func txStatusByte(status query.TxStatus) byte {
	switch status {
	case query.InTransaction:
		return 'T'
	case query.InErroredTransaction:
		return 'E'
	default:
		return 'I'
	}
}

func (s *Session) forwardNormalClientMessage(msg pgproto3.FrontendMessage) error {
	action, err := s.DecideClientMessageAction(msg)
	if err != nil {
		return fmt.Errorf("error processing client message: %w", err)
	}
	return s.handleAction(action)
}

func (s *Session) disconnectPubSubOnRemap() {
	s.closePubSub()
	s.releaseCurrentLink(false)
	s.pubsubClosedOnRemap = true
	pgproxy.Logger().Warn("disconnecting listening session due to backend remap", "session_id", s.pid)
	s.writeFatalAndCloseForPubSub(&pgproto3.ErrorResponse{
		Severity: "FATAL",
		Code:     pgerrcode.AdminShutdown,
		Message:  drainMessage,
	})
	s.close(nil)
}
