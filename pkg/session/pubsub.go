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
	"github.com/DataDog/pg-proxy/pkg/pubsub"
	"github.com/DataDog/pg-proxy/pkg/query"
	"github.com/DataDog/pg-proxy/pkg/sessionsql"
)

const (
	pubsubWriteTimeout         = 5 * time.Second
	pubsubEvictionWriteTimeout = 500 * time.Millisecond
	pubsubMaxBatchSize         = 32
)

// PubSubBackend is an optional interface implemented by backends that support
// multiplexed LISTEN/UNLISTEN via a per-cluster pubsub.Broker.
type PubSubBackend interface {
	PubSubBroker() *pubsub.Broker
}

// sessionSubscriber adapts a Session to pubsub.Subscriber with a bounded
// notification queue and a dedicated async writer goroutine started lazily on
// the session's first LISTEN.
type sessionSubscriber struct {
	session *Session
	broker  *pubsub.Broker
	queue   chan pubsub.Notification

	evictOnce            sync.Once
	evictCh              chan struct{}
	evictReason          atomic.Uint32
	slowEvictionRecorded atomic.Bool

	stopping atomic.Bool
	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}
}

func newSessionSubscriber(s *Session, broker *pubsub.Broker) *sessionSubscriber {
	sub := &sessionSubscriber{
		session: s,
		broker:  broker,
		queue:   make(chan pubsub.Notification, broker.SubscriberQueueSize()),
		evictCh: make(chan struct{}),
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
	go sub.writeLoop()
	return sub
}

// Deliver enqueues n without blocking. Returning false signals queue overflow
// (or closed subscriber) so the broker evicts this slow subscriber. Once a
// notification cannot be enqueued, the subscriber is immediately latched as
// evicted so no later notification can slip through and create a silent gap.
func (sub *sessionSubscriber) Deliver(n pubsub.Notification) bool {
	if sub.evictReason.Load() != 0 || sub.stopping.Load() {
		return false
	}
	select {
	case <-sub.stopCh:
		return false
	case sub.queue <- n:
		return true
	default:
		sub.evictReason.CompareAndSwap(0, uint32(pubsub.EvictSlowSubscriber))
		return false
	}
}

// Evict is called by the broker outside broker locks when this subscriber must
// disconnect (slow-subscriber overflow, broker backend disconnect, or shutdown).
func (sub *sessionSubscriber) Evict(reason pubsub.EvictReason) {
	sub.evictOnce.Do(func() {
		sub.evictReason.Store(uint32(reason))
		sub.session.pubsubEvicted.Store(uint32(reason))
		close(sub.evictCh)
		if reason == pubsub.EvictSlowSubscriber {
			sub.slowEvictionRecorded.Store(true)
			// Slow/stalled client: mark disconnected and close immediately so
			// writeLoop and Session.Run's Receive() unblock without waiting.
			sub.session.clientDisconnected.Store(true)
			sub.session.forceCloseClientConn()
		}
	})
}

func (sub *sessionSubscriber) stop() {
	sub.stopping.Store(true)
	sub.stopOnce.Do(func() { close(sub.stopCh) })
}

func (sub *sessionSubscriber) maybeHandleEvictionOnStop() {
	reason := pubsub.EvictReason(sub.evictReason.Load())
	if reason == pubsub.EvictBrokerDisconnect || reason == pubsub.EvictBrokerClosed {
		sub.handleEviction()
	}
}

func (sub *sessionSubscriber) writeLoop() {
	defer close(sub.doneCh)
	var buf []byte
	for {
		select {
		case <-sub.stopCh:
			sub.maybeHandleEvictionOnStop()
			return
		case <-sub.evictCh:
			sub.handleEviction()
			return
		case n := <-sub.queue:
			select {
			case <-sub.stopCh:
				sub.maybeHandleEvictionOnStop()
				return
			case <-sub.evictCh:
				sub.handleEviction()
				return
			default:
			}
			if err := sub.flushNotifications(n, &buf); err != nil {
				if sub.stopping.Load() {
					sub.maybeHandleEvictionOnStop()
					return
				}
				// Client write failed or timed out: treat as slow/dead subscriber.
				sub.evictReason.CompareAndSwap(0, uint32(pubsub.EvictSlowSubscriber))
				sub.session.pubsubEvicted.CompareAndSwap(0, uint32(pubsub.EvictSlowSubscriber))
				sub.session.clientDisconnected.Store(true)
				sub.session.forceCloseClientConn()
				if sub.slowEvictionRecorded.CompareAndSwap(false, true) {
					sub.broker.RecordSlowSubscriberEviction(sub)
				}
				sub.broker.UnsubscribeAll(sub)
				return
			}
		}
	}
}

func (sub *sessionSubscriber) flushNotifications(first pubsub.Notification, buf *[]byte) error {
	s := sub.session
	if s.clientNetConn == nil {
		msg := &pgproto3.NotificationResponse{PID: first.PID, Channel: first.Channel, Payload: first.Payload}
		s.clientWriteMu.Lock()
		s.clientConn.Send(msg)
		err := s.clientConn.Flush()
		s.clientWriteMu.Unlock()
		return err
	}

	b := (*buf)[:0]
	var err error
	b, err = (&pgproto3.NotificationResponse{PID: first.PID, Channel: first.Channel, Payload: first.Payload}).Encode(b)
	if err != nil {
		return err
	}
	// Coalesce any immediately queued notifications into one write.
batch:
	for range pubsubMaxBatchSize - 1 {
		select {
		case next := <-sub.queue:
			b, err = (&pgproto3.NotificationResponse{PID: next.PID, Channel: next.Channel, Payload: next.Payload}).Encode(b)
			if err != nil {
				return err
			}
		default:
			break batch
		}
	}
	s.clientWriteMu.Lock()
	_ = s.clientNetConn.SetWriteDeadline(time.Now().Add(pubsubWriteTimeout))
	_, writeErr := s.clientNetConn.Write(b)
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

func pubSubEvictionErrorResponse(reason pubsub.EvictReason) *pgproto3.ErrorResponse {
	errResp := &pgproto3.ErrorResponse{
		Severity: "FATAL",
		Code:     pgerrcode.AdminShutdown,
		Message:  "terminating connection due to listen/notify broker disconnect",
	}
	if reason == pubsub.EvictBrokerClosed {
		errResp.Message = drainMessage
	}
	return errResp
}

func (sub *sessionSubscriber) handleEviction() {
	reason := pubsub.EvictReason(sub.evictReason.Load())
	if reason == pubsub.EvictSlowSubscriber {
		return
	}
	sub.session.writeFatalAndCloseForPubSub(pubSubEvictionErrorResponse(reason))
}

func (s *Session) finishPubSubEviction() error {
	// Ensure writeLoop delivers any pending FATAL 57P01 and closes the client
	// connection before handleOneMessage tears down the session.
	s.stopPubSubSubscriber()
	reason := pubsub.EvictReason(s.pubsubEvicted.Load())
	if reason == pubsub.EvictBrokerDisconnect || reason == pubsub.EvictBrokerClosed {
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

func (s *Session) pubsubBroker() *pubsub.Broker {
	if pb, ok := s.backend.(PubSubBackend); ok {
		return pb.PubSubBroker()
	}
	return nil
}

func (s *Session) ensurePubSubSubscriber(broker *pubsub.Broker) *sessionSubscriber {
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

// handlePubSubMessage intercepts LISTEN / UNLISTEN / UNLISTEN * statements
// (both simple and extended query protocol) when the session's backend provides
// a pubsub.Broker. It returns (true, err) if msg was completely handled locally.
func (s *Session) handlePubSubMessage(msg pgproto3.FrontendMessage) (bool, error) {
	if s.discardUntilSync {
		if _, isSync := msg.(*pgproto3.Sync); isSync && !s.link.held() {
			s.pubsubExtendedActive = false
			s.clearPubSubPortals()
		}
		return false, nil
	}
	broker := s.pubsubBroker()
	if broker == nil {
		return false, nil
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
func (s *Session) syncHeldIdleLinkBeforeSimplePubSub(broker *pubsub.Broker) (*pgproto3.ErrorResponse, error) {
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
				if len(ops) > 0 && !inExplicit && !errored {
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

func (s *Session) handlePubSubSimpleQuery(broker *pubsub.Broker, q *pgproto3.Query, ops []sessionsql.PubSubOp) error {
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

func (s *Session) handlePubSubExecute(broker *pubsub.Broker, m *pgproto3.Execute, op sessionsql.PubSubOp) error {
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
func (s *Session) applyPubSubOps(broker *pubsub.Broker, ops []sessionsql.PubSubOp) error {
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
	if errors.Is(err, pubsub.ErrMaxChannelsExceeded) || errors.Is(err, pubsub.ErrMaxSubscriptionsExceeded) {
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
