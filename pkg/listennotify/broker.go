// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

// Package listennotify multiplexes PostgreSQL LISTEN/UNLISTEN subscriptions
// across transaction-pooled client sessions using at most one dedicated primary
// backend connection per cluster.
package listennotify

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	pgproxy "github.com/DataDog/pg-proxy"
	"github.com/DataDog/pg-proxy/pkg/sessionsql"
)

const (
	// DefaultMaxChannelsPerDB is the default cap on distinct LISTEN channels per broker.
	DefaultMaxChannelsPerDB = 1000
	// DefaultMaxSubscriptionsPerSession is the default cap on active channels per session.
	DefaultMaxSubscriptionsPerSession = 100
	// DefaultSubscriberQueueMaxBytes is the default per-session notification queue byte cap.
	DefaultSubscriberQueueMaxBytes int64 = 4 << 20 // 4 MiB
	// DefaultSubscriberMaxLag is the default max age of the oldest unread notification
	// before a slow subscriber is evicted.
	DefaultSubscriberMaxLag = 30 * time.Second
	// DefaultGlobalQueueMaxBytes is the default proxy-wide cap on buffered notification bytes.
	DefaultGlobalQueueMaxBytes int64 = 256 << 20 // 256 MiB
	// DefaultHeartbeatInterval is how often the broker probes its dedicated
	// primary connection with SELECT pg_is_in_recovery().
	DefaultHeartbeatInterval = 5 * time.Second
	// DefaultHeartbeatTimeout bounds each heartbeat probe before treating the
	// broker connection as dead.
	DefaultHeartbeatTimeout = 3 * time.Second

	defaultCommandTimeout = 10 * time.Second
	heartbeatQuery        = "SELECT pg_is_in_recovery();"

	disconnectReasonSocketError      = "socket_error"
	disconnectReasonDemotedPrimary   = "demoted_primary"
	disconnectReasonHeartbeatTimeout = "heartbeat_timeout"
	disconnectReasonFatalError       = "fatal_error"
)

var (
	// ErrBrokerClosed is returned when subscribing to a closed broker.
	ErrBrokerClosed = errors.New("listen/notify broker is closed")
	// ErrMaxChannelsExceeded is returned when a broker reaches MaxChannels.
	ErrMaxChannelsExceeded = errors.New("maximum number of LISTEN channels per database reached")
	// ErrMaxSubscriptionsExceeded is returned when a session reaches MaxSubscriptionsPerSession.
	ErrMaxSubscriptionsExceeded = errors.New("maximum number of LISTEN subscriptions per session reached")
	// ErrNoDialer is returned when a broker has no configured primary dialer.
	ErrNoDialer = errors.New("listen/notify broker has no primary dialer configured")
)

// Notification is an immutable copy of a PostgreSQL NotificationResponse.
type Notification struct {
	PID     uint32
	Channel string
	Payload string
}

// EvictReason explains why the broker evicted a subscriber session.
// Zero means no eviction (notification accepted).
type EvictReason uint8

const (
	// EvictQueueOverflow means the subscriber exceeded SubscriberQueueMaxBytes.
	EvictQueueOverflow EvictReason = iota + 1
	// EvictGlobalBudget means the shared GlobalQueueBudget was exceeded.
	EvictGlobalBudget
	// EvictSlowLag means the oldest buffered notification exceeded SubscriberMaxLag.
	EvictSlowLag
	// EvictWriteFailed means writing notifications to the client socket failed or timed out.
	EvictWriteFailed
	// EvictBrokerDisconnect means the broker's dedicated primary connection dropped.
	EvictBrokerDisconnect
	// EvictBrokerClosed means the broker was shut down.
	EvictBrokerClosed
)

// IsSlowSubscriber reports whether r is a per-subscriber slowness or write failure.
func (r EvictReason) IsSlowSubscriber() bool {
	switch r {
	case EvictQueueOverflow, EvictGlobalBudget, EvictSlowLag, EvictWriteFailed:
		return true
	default:
		return false
	}
}

func (r EvictReason) String() string {
	switch r {
	case EvictQueueOverflow:
		return "overflow"
	case EvictGlobalBudget:
		return "global_budget"
	case EvictSlowLag:
		return "lag"
	case EvictWriteFailed:
		return "write_error"
	case EvictBrokerDisconnect:
		return "broker_disconnect"
	case EvictBrokerClosed:
		return "broker_closed"
	default:
		return "unknown"
	}
}

// Subscriber receives fanned-out notifications from a Broker.
type Subscriber interface {
	// Deliver enqueues n without blocking. Returning 0 means accepted; returning
	// a non-zero EvictReason signals that the notification was rejected and the
	// broker must evict this subscriber when reason.IsSlowSubscriber() is true.
	Deliver(n Notification) EvictReason
	// Evict notifies the subscriber that it has been removed from all channels
	// and must disconnect its client session. Evict is always invoked outside
	// Broker locks and must not block.
	Evict(reason EvictReason)
}

// Config configures a Broker for one backend cluster.
type Config struct {
	MaxChannels                int
	MaxSubscriptionsPerSession int
	// SubscriberQueueMaxBytes bounds buffered notification bytes per subscriber.
	// Non-positive values use DefaultSubscriberQueueMaxBytes (4 MiB).
	SubscriberQueueMaxBytes int64
	// SubscriberMaxLag bounds how long the oldest unread notification may sit
	// queued before a subscriber is evicted. Non-positive values use DefaultSubscriberMaxLag (30s).
	SubscriberMaxLag time.Duration
	// GlobalQueueBudget optionally shares a global buffered-byte cap across
	// multiple brokers. Nil creates a per-broker budget with DefaultGlobalQueueMaxBytes.
	GlobalQueueBudget *QueueBudget
	// HeartbeatInterval controls how often the broker probes its dedicated
	// primary connection with SELECT pg_is_in_recovery() to detect silent
	// blackholes or a demoted primary. Zero uses DefaultHeartbeatInterval;
	// negative disables periodic heartbeats.
	HeartbeatInterval time.Duration
	// HeartbeatTimeout bounds each heartbeat probe. Zero uses DefaultHeartbeatTimeout.
	HeartbeatTimeout time.Duration
	Dial             DialFunc
	MetricTags       []string
}

// Broker multiplexes LISTEN/UNLISTEN subscriptions for one cluster over
// at most one lazily-opened dedicated primary PostgreSQL connection.
type Broker struct {
	maxChannels             int
	maxSubsPerSession       int
	subscriberQueueMaxBytes int64
	subscriberMaxLag        time.Duration
	queueBudget             *QueueBudget
	heartbeatInterval       time.Duration
	heartbeatTimeout        time.Duration
	dial                    DialFunc
	tags                    []string

	// opMu serializes control-plane mutations (Subscribe, Unsubscribe,
	// UnsubscribeAll, dial, close, and connection-loss recovery).
	opMu       sync.Mutex
	closed     bool
	closedFlag atomic.Bool
	conn       *brokerConn
	preflights int

	// subMu guards only the in-memory channel/subscriber maps so readLoop
	// fan-out never contends with opMu (which may be waiting on Postgres I/O).
	// Lock ordering: always opMu -> subMu, never subMu -> opMu.
	subMu    sync.RWMutex
	channels map[string]map[Subscriber]struct{}
	bySub    map[Subscriber]map[string]struct{}
	evicting map[Subscriber]struct{}

	// connActive mirrors whether b.conn != nil for lock-free gauge export.
	connActive atomic.Bool

	// wg tracks readLoop and slow-subscriber eviction goroutines so Close
	// waits for all background goroutines to exit cleanly.
	wg sync.WaitGroup
}

// NewBroker constructs a Broker with lazy connection lifecycle (no connection
// is opened until the first Subscribe call).
func NewBroker(cfg Config) *Broker {
	maxCh := cfg.MaxChannels
	if maxCh <= 0 {
		maxCh = DefaultMaxChannelsPerDB
	}
	maxSubs := cfg.MaxSubscriptionsPerSession
	if maxSubs <= 0 {
		maxSubs = DefaultMaxSubscriptionsPerSession
	}
	maxQueueBytes := cfg.SubscriberQueueMaxBytes
	if maxQueueBytes <= 0 {
		maxQueueBytes = DefaultSubscriberQueueMaxBytes
	}
	maxLag := cfg.SubscriberMaxLag
	if maxLag <= 0 {
		maxLag = DefaultSubscriberMaxLag
	}
	budget := cfg.GlobalQueueBudget
	if budget == nil {
		budget = NewQueueBudget(DefaultGlobalQueueMaxBytes)
	}
	hbInterval := cfg.HeartbeatInterval
	if hbInterval == 0 {
		hbInterval = DefaultHeartbeatInterval
	}
	hbTimeout := cfg.HeartbeatTimeout
	if hbTimeout <= 0 {
		hbTimeout = DefaultHeartbeatTimeout
	}
	return &Broker{
		maxChannels:             maxCh,
		maxSubsPerSession:       maxSubs,
		subscriberQueueMaxBytes: maxQueueBytes,
		subscriberMaxLag:        maxLag,
		queueBudget:             budget,
		heartbeatInterval:       hbInterval,
		heartbeatTimeout:        hbTimeout,
		dial:                    cfg.Dial,
		tags:                    slices.Clone(cfg.MetricTags),
		channels:                make(map[string]map[Subscriber]struct{}),
		bySub:                   make(map[Subscriber]map[string]struct{}),
		evicting:                make(map[Subscriber]struct{}),
	}
}

// MaxChannels returns the configured per-cluster distinct channel cap.
func (b *Broker) MaxChannels() int { return b.maxChannels }

// MaxSubscriptionsPerSession returns the configured per-session channel cap.
func (b *Broker) MaxSubscriptionsPerSession() int { return b.maxSubsPerSession }

// SubscriberQueueMaxBytes returns the configured per-session notification byte cap.
func (b *Broker) SubscriberQueueMaxBytes() int64 { return b.subscriberQueueMaxBytes }

// SubscriberMaxLag returns the configured max lag for unread notifications.
func (b *Broker) SubscriberMaxLag() time.Duration { return b.subscriberMaxLag }

// GlobalQueueBudget returns the shared byte budget used by this broker's subscribers.
func (b *Broker) GlobalQueueBudget() *QueueBudget { return b.queueBudget }

// QueueBytes returns the global bytes currently buffered across queues sharing
// this broker's QueueBudget.
func (b *Broker) QueueBytes() int64 { return b.queueBudget.Bytes() }

// Stats returns a snapshot of (brokerConnected, subscribedChannels, subscriberSessions).
func (b *Broker) Stats() (connected bool, channels int, sessions int) {
	b.subMu.RLock()
	channels = len(b.channels)
	sessions = len(b.bySub)
	b.subMu.RUnlock()
	return b.connActive.Load(), channels, sessions
}

// ExportStats emits the broker's current gauges.
func (b *Broker) ExportStats() {
	connected, channels, sessions := b.Stats()
	connVal := 0.0
	if connected {
		connVal = 1.0
	}
	_ = pgproxy.Metrics().Gauge(MetricBrokerConnections, connVal, b.tags, 1)
	_ = pgproxy.Metrics().Gauge(MetricSubscribedChannels, float64(channels), b.tags, 1)
	_ = pgproxy.Metrics().Gauge(MetricSubscriberSessions, float64(sessions), b.tags, 1)
	_ = pgproxy.Metrics().Gauge(MetricQueueBytes, float64(b.queueBudget.Bytes()), b.tags, 1)
}

func (b *Broker) tagsWith(tag string) []string {
	tags := make([]string, len(b.tags)+1)
	copy(tags, b.tags)
	tags[len(b.tags)] = tag
	return tags
}

// RecordSubscriberHighWater emits the peak buffered notification bytes for a
// closing subscriber session.
func (b *Broker) RecordSubscriberHighWater(bytes int64) {
	_ = pgproxy.Metrics().Distribution(MetricSubscriberQueueHighWaterBytes, float64(bytes), b.tags, 1)
}

// RecordSlowSubscriberEviction increments the slow-subscriber eviction counter
// at most once while sub is registered on the broker.
func (b *Broker) RecordSlowSubscriberEviction(sub Subscriber, reason EvictReason) {
	b.subMu.Lock()
	_, active := b.bySub[sub]
	_, already := b.evicting[sub]
	if active && !already {
		b.evicting[sub] = struct{}{}
	}
	b.subMu.Unlock()
	if active && !already {
		b.recordSlowSubscriberEviction(reason)
	}
}

func (b *Broker) recordSlowSubscriberEviction(reason EvictReason) {
	_ = pgproxy.Metrics().Count(MetricSlowSubscriberEvictions, 1, b.tagsWith("reason:"+reason.String()), 1)
}

func (b *Broker) recordRejection(err error) {
	var reason string
	switch {
	case errors.Is(err, ErrMaxChannelsExceeded):
		reason = "max_channels"
	case errors.Is(err, ErrMaxSubscriptionsExceeded):
		reason = "max_subscriptions"
	case errors.Is(err, ErrBrokerClosed):
		reason = "broker_closed"
	default:
		return
	}
	_ = pgproxy.Metrics().Count(MetricRejected, 1, b.tagsWith("reason:"+reason), 1)
}

// SubscriptionCount returns how many channels sub is currently subscribed to.
func (b *Broker) SubscriptionCount(sub Subscriber) int {
	b.subMu.RLock()
	n := len(b.bySub[sub])
	b.subMu.RUnlock()
	return n
}

// IsSubscribed reports whether sub is currently subscribed to channel.
func (b *Broker) IsSubscribed(sub Subscriber, channel string) bool {
	b.subMu.RLock()
	_, ok := b.bySub[sub][channel]
	b.subMu.RUnlock()
	return ok
}

// SubscribedChannels returns a snapshot of the channel names sub is currently subscribed to.
func (b *Broker) SubscribedChannels(sub Subscriber) []string {
	b.subMu.RLock()
	defer b.subMu.RUnlock()
	return slices.Collect(maps.Keys(b.bySub[sub]))
}

// ValidateOps checks whether applying newOps for sub (after any previously
// staged priorOps) would violate MaxSubscriptionsPerSession or MaxChannels,
// or fail because the broker is closed, without mutating broker state.
func (b *Broker) ValidateOps(sub Subscriber, priorOps, newOps []sessionsql.PubSubOp) error {
	b.subMu.RLock()
	_, err := b.validateOpsLocked(sub, priorOps, newOps)
	b.subMu.RUnlock()
	if err != nil {
		b.recordRejection(err)
	}
	return err
}

// EnsureConnected verifies that the broker is open and its dedicated primary
// connection is established (lazily dialing if needed), without subscribing to
// any channel. The returned release function must be called when the caller
// finishes or abandons the preflight; if no channels are subscribed when the
// last preflight releases, the unused broker connection is closed.
func (b *Broker) EnsureConnected(ctx context.Context) (release func(), err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.opMu.Lock()
	defer b.opMu.Unlock()
	if b.closed {
		b.recordRejection(ErrBrokerClosed)
		return nil, ErrBrokerClosed
	}
	if _, err := b.ensureConnLocked(ctx); err != nil {
		return nil, err
	}
	b.preflights++
	return sync.OnceFunc(func() {
		b.opMu.Lock()
		defer b.opMu.Unlock()
		b.preflights--
		if b.preflights == 0 && b.conn != nil {
			b.subMu.RLock()
			empty := len(b.channels) == 0
			b.subMu.RUnlock()
			if empty {
				b.closeConnLocked(b.conn)
				b.ExportStats()
			}
		}
	}), nil
}

// validateOpsLocked simulates applying priorOps then newOps for sub and returns
// sub's resulting desired channel set. Caller must hold b.subMu (read or write).
func (b *Broker) validateOpsLocked(sub Subscriber, priorOps, newOps []sessionsql.PubSubOp) (map[string]struct{}, error) {
	origSub := b.bySub[sub]
	subActive := make(map[string]struct{}, len(origSub)+len(priorOps)+len(newOps))
	maps.Copy(subActive, origSub)
	newBrokerChans := make(map[string]struct{})
	freedBrokerChans := make(map[string]struct{})
	apply := func(ops []sessionsql.PubSubOp) error {
		for _, op := range ops {
			switch op.Kind {
			case sessionsql.PubSubListen:
				if op.Channel == "" {
					return errors.New("empty channel name")
				}
				if b.closedFlag.Load() {
					return ErrBrokerClosed
				}
				if _, already := subActive[op.Channel]; !already {
					if len(subActive)+1 > b.maxSubsPerSession {
						return ErrMaxSubscriptionsExceeded
					}
					if _, freed := freedBrokerChans[op.Channel]; freed {
						if len(b.channels)-len(freedBrokerChans)+len(newBrokerChans)+1 > b.maxChannels {
							return ErrMaxChannelsExceeded
						}
						delete(freedBrokerChans, op.Channel)
					} else if len(b.channels[op.Channel]) == 0 {
						if _, pending := newBrokerChans[op.Channel]; !pending {
							if len(b.channels)-len(freedBrokerChans)+len(newBrokerChans)+1 > b.maxChannels {
								return ErrMaxChannelsExceeded
							}
							newBrokerChans[op.Channel] = struct{}{}
						}
					}
					subActive[op.Channel] = struct{}{}
				}
			case sessionsql.PubSubUnlisten:
				if _, active := subActive[op.Channel]; active {
					delete(subActive, op.Channel)
					delete(newBrokerChans, op.Channel)
					if _, hadOriginal := origSub[op.Channel]; hadOriginal && len(b.channels[op.Channel]) == 1 {
						freedBrokerChans[op.Channel] = struct{}{}
					}
				}
			case sessionsql.PubSubUnlistenAll:
				for ch := range subActive {
					if _, hadOriginal := origSub[ch]; hadOriginal && len(b.channels[ch]) == 1 {
						freedBrokerChans[ch] = struct{}{}
					}
				}
				clear(subActive)
				clear(newBrokerChans)
			}
		}
		return nil
	}
	if err := apply(priorOps); err != nil {
		return nil, err
	}
	if err := apply(newOps); err != nil {
		return nil, err
	}
	return subActive, nil
}

// ApplyOps atomically validates and applies a batch of LISTEN/UNLISTEN/UNLISTEN *
// operations for sub under a single opMu hold so concurrent sessions cannot race
// on MaxChannels and multi-statement batches never partially apply.
func (b *Broker) ApplyOps(ctx context.Context, sub Subscriber, ops []sessionsql.PubSubOp) error {
	if len(ops) == 0 {
		return nil
	}
	hasListen := false
	for _, op := range ops {
		if op.Kind == sessionsql.PubSubListen {
			if op.Channel == "" {
				return errors.New("empty channel name")
			}
			hasListen = true
		}
	}
	if sub == nil {
		if hasListen {
			return errors.New("nil subscriber")
		}
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	toEvict, err := b.applyOps(ctx, sub, ops, hasListen)
	for _, other := range toEvict {
		other.Evict(EvictBrokerDisconnect)
	}
	return err
}

func (b *Broker) applyOps(ctx context.Context, sub Subscriber, ops []sessionsql.PubSubOp, hasListen bool) ([]Subscriber, error) {
	b.opMu.Lock()
	defer b.opMu.Unlock()

	if b.closed {
		if hasListen {
			b.recordRejection(ErrBrokerClosed)
			return nil, ErrBrokerClosed
		}
		return nil, nil
	}

	b.subMu.RLock()
	desired, err := b.validateOpsLocked(sub, nil, ops)
	if err != nil {
		b.subMu.RUnlock()
		b.recordRejection(err)
		return nil, err
	}
	origSub := b.bySub[sub]
	hadPriorSubs := len(origSub) > 0
	var toAdd, toRemove []string
	for ch := range desired {
		if _, already := origSub[ch]; !already {
			toAdd = append(toAdd, ch)
		}
	}
	for ch := range origSub {
		if _, keep := desired[ch]; !keep {
			toRemove = append(toRemove, ch)
		}
	}
	b.subMu.RUnlock()

	if len(toAdd) == 0 && len(toRemove) == 0 {
		return nil, nil
	}
	slices.Sort(toAdd)
	slices.Sort(toRemove)

	var bc *brokerConn
	if len(toAdd) > 0 {
		bc, err = b.ensureConnLocked(ctx)
		if err != nil {
			return nil, err
		}
	} else {
		bc = b.conn
	}

	// Register all additions before executing LISTEN so no notifications arriving
	// between Postgres executing LISTEN and ReadyForQuery are missed. Defer
	// removals until LISTEN succeeds so a non-fatal SQL error rolls back cleanly
	// without losing sub's prior subscriptions.
	var listenNeeded []string
	if len(toAdd) > 0 {
		b.subMu.Lock()
		if b.bySub[sub] == nil {
			b.bySub[sub] = make(map[string]struct{}, len(toAdd))
		}
		for _, ch := range toAdd {
			subs := b.channels[ch]
			if len(subs) == 0 {
				listenNeeded = append(listenNeeded, ch)
			}
			if subs == nil {
				subs = make(map[Subscriber]struct{})
				b.channels[ch] = subs
			}
			subs[sub] = struct{}{}
			b.bySub[sub][ch] = struct{}{}
		}
		b.subMu.Unlock()
	}

	if len(listenNeeded) > 0 {
		execCtx, cancel := withDefaultTimeout(ctx)
		execErr := bc.exec(execCtx, buildListenNotifySQL("LISTEN", listenNeeded))
		cancel()
		if execErr != nil {
			if pgErr, ok := errors.AsType[*pgconn.PgError](execErr); ok && !isFatalSeverity(pgErr.SeverityUnlocalized, pgErr.Severity) {
				b.subMu.Lock()
				for _, ch := range toAdd {
					b.removeSubChannelLocked(sub, ch)
				}
				empty := len(b.channels) == 0
				b.subMu.Unlock()
				if empty && b.preflights == 0 && b.conn == bc {
					b.closeConnLocked(bc)
				}
				b.ExportStats()
				return nil, execErr
			}
			var exclude Subscriber
			if !hadPriorSubs {
				exclude = sub
			}
			toEvict := b.dropConnAndClearLocked(bc, exclude, disconnectReasonForErr(execErr))
			b.ExportStats()
			return toEvict, execErr
		}
	}

	var unlistenNeeded []string
	var empty bool
	if len(toRemove) > 0 {
		b.subMu.Lock()
		for _, ch := range toRemove {
			if b.removeSubChannelLocked(sub, ch) {
				unlistenNeeded = append(unlistenNeeded, ch)
			}
		}
		empty = len(b.channels) == 0
		b.subMu.Unlock()
	}

	if empty && b.preflights == 0 && bc != nil && b.conn == bc {
		b.closeConnLocked(bc)
	} else if len(unlistenNeeded) > 0 && bc != nil && b.conn == bc {
		execCtx, cancel := withDefaultTimeout(ctx)
		execErr := bc.exec(execCtx, buildListenNotifySQL("UNLISTEN", unlistenNeeded))
		cancel()
		if execErr != nil {
			var toEvict []Subscriber
			if b.conn == bc {
				toEvict = b.dropConnAndClearLocked(bc, nil, disconnectReasonForErr(execErr))
			}
			b.ExportStats()
			return toEvict, execErr
		}
	}

	b.ExportStats()
	return nil, nil
}

func buildListenNotifySQL(verb string, channels []string) string {
	var sb strings.Builder
	for i, ch := range channels {
		if i > 0 {
			sb.WriteString("; ")
		}
		sb.WriteString(verb)
		sb.WriteByte(' ')
		sb.WriteString(sessionsql.QuoteIdentifier(ch))
	}
	return sb.String()
}

// Subscribe registers sub on normalized channel. If the channel's reference
// count transitions 0 -> 1, LISTEN <quoted> is executed on the dedicated
// primary connection BEFORE Subscribe returns nil so no post-LISTEN
// notifications can be missed.
func (b *Broker) Subscribe(ctx context.Context, sub Subscriber, channel string) error {
	if sub == nil {
		return errors.New("nil subscriber")
	}
	if channel == "" {
		return errors.New("empty channel name")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	toEvict, err := b.subscribe(ctx, sub, channel)
	for _, other := range toEvict {
		other.Evict(EvictBrokerDisconnect)
	}
	return err
}

func (b *Broker) subscribe(ctx context.Context, sub Subscriber, channel string) ([]Subscriber, error) {
	b.opMu.Lock()
	defer b.opMu.Unlock()

	if b.closed {
		b.recordRejection(ErrBrokerClosed)
		return nil, ErrBrokerClosed
	}

	// Fast idempotency and limit checks under subMu.
	b.subMu.RLock()
	subChans := b.bySub[sub]
	if _, already := subChans[channel]; already {
		b.subMu.RUnlock()
		return nil, nil
	}
	if len(subChans) >= b.maxSubsPerSession {
		b.subMu.RUnlock()
		b.recordRejection(ErrMaxSubscriptionsExceeded)
		return nil, ErrMaxSubscriptionsExceeded
	}
	existingCount := len(b.channels[channel])
	if existingCount == 0 && len(b.channels) >= b.maxChannels {
		b.subMu.RUnlock()
		b.recordRejection(ErrMaxChannelsExceeded)
		return nil, ErrMaxChannelsExceeded
	}
	b.subMu.RUnlock()

	// Lazily dial the dedicated primary connection on the first subscription.
	bc, err := b.ensureConnLocked(ctx)
	if err != nil {
		return nil, err
	}

	// Insert into the channel table BEFORE sending LISTEN so any notification
	// arriving between Postgres executing LISTEN and ReadyForQuery is delivered.
	b.subMu.Lock()
	subs := b.channels[channel]
	needListen := len(subs) == 0
	if subs == nil {
		subs = make(map[Subscriber]struct{})
		b.channels[channel] = subs
	}
	subs[sub] = struct{}{}
	if b.bySub[sub] == nil {
		b.bySub[sub] = make(map[string]struct{})
	}
	b.bySub[sub][channel] = struct{}{}
	hadOtherSubs := len(b.bySub[sub]) > 1
	b.subMu.Unlock()

	if !needListen {
		b.ExportStats()
		return nil, nil
	}

	sql := "LISTEN " + sessionsql.QuoteIdentifier(channel)
	execCtx, cancel := withDefaultTimeout(ctx)
	defer cancel()
	if err := bc.exec(execCtx, sql); err != nil {
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && !isFatalSeverity(pgErr.SeverityUnlocalized, pgErr.Severity) {
			// Non-fatal SQL error: connection is still synced; roll back just this channel.
			b.subMu.Lock()
			b.removeSubChannelLocked(sub, channel)
			empty := len(b.channels) == 0
			b.subMu.Unlock()
			if empty && b.preflights == 0 && b.conn == bc {
				b.closeConnLocked(bc)
			}
			b.ExportStats()
			return nil, err
		}
		// Transport error, timeout, or FATAL: drop broker connection and evict
		// all affected subscribers so no notifications are silently missed.
		// If sub already held other subscriptions on this broker, evict sub too
		// rather than leaving it connected with silently dropped channels.
		var exclude Subscriber
		if !hadOtherSubs {
			exclude = sub
		}
		toEvict := b.dropConnAndClearLocked(bc, exclude, disconnectReasonForErr(err))
		b.ExportStats()
		return toEvict, err
	}

	b.ExportStats()
	return nil, nil
}

// Unsubscribe removes sub from normalized channel. If the channel's reference
// count transitions 1 -> 0 while other channels remain active, UNLISTEN <quoted>
// is executed on the broker connection. If total subscriptions drop to 0, the
// broker connection is closed immediately.
func (b *Broker) Unsubscribe(ctx context.Context, sub Subscriber, channel string) error {
	if sub == nil || channel == "" {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Fast path: nothing to do if sub is not subscribed to channel.
	b.subMu.RLock()
	_, ok := b.bySub[sub][channel]
	b.subMu.RUnlock()
	if !ok {
		return nil
	}

	toEvict, err := b.unsubscribe(ctx, sub, channel)
	for _, other := range toEvict {
		other.Evict(EvictBrokerDisconnect)
	}
	return err
}

func (b *Broker) unsubscribe(ctx context.Context, sub Subscriber, channel string) ([]Subscriber, error) {
	b.opMu.Lock()
	defer b.opMu.Unlock()

	b.subMu.Lock()
	if _, still := b.bySub[sub][channel]; !still {
		b.subMu.Unlock()
		return nil, nil
	}
	dropped := b.removeSubChannelLocked(sub, channel)
	empty := len(b.channels) == 0
	b.subMu.Unlock()

	var toEvict []Subscriber
	if empty && b.preflights == 0 && b.conn != nil {
		b.closeConnLocked(b.conn)
	} else if dropped && b.conn != nil {
		bc := b.conn
		execCtx, cancel := withDefaultTimeout(ctx)
		defer cancel()
		if err := bc.exec(execCtx, "UNLISTEN "+sessionsql.QuoteIdentifier(channel)); err != nil {
			if b.conn == bc {
				toEvict = b.dropConnAndClearLocked(bc, nil, disconnectReasonForErr(err))
			}
			b.ExportStats()
			return toEvict, err
		}
	}

	b.ExportStats()
	return nil, nil
}

// UnsubscribeAll removes sub from all subscribed channels, closing the broker
// connection immediately when total subscriptions reach 0, or issuing a single
// batched UNLISTEN statement for any channels whose ref-count dropped 1 -> 0.
func (b *Broker) UnsubscribeAll(sub Subscriber) {
	if sub == nil {
		return
	}

	// Fast path: non-listening sessions avoid opMu entirely.
	b.subMu.RLock()
	_, hasSubs := b.bySub[sub]
	_, isEvicting := b.evicting[sub]
	b.subMu.RUnlock()
	if !hasSubs && !isEvicting {
		return
	}

	for _, other := range b.unsubscribeAll(sub) {
		other.Evict(EvictBrokerDisconnect)
	}
}

func (b *Broker) unsubscribeAll(sub Subscriber) []Subscriber {
	b.opMu.Lock()
	defer b.opMu.Unlock()

	b.subMu.Lock()
	delete(b.evicting, sub)
	subChans := b.bySub[sub]
	if len(subChans) == 0 {
		delete(b.bySub, sub)
		b.subMu.Unlock()
		return nil
	}
	var dropped []string
	for ch := range subChans {
		if subs := b.channels[ch]; subs != nil {
			delete(subs, sub)
			if len(subs) == 0 {
				delete(b.channels, ch)
				dropped = append(dropped, ch)
			}
		}
	}
	delete(b.bySub, sub)
	empty := len(b.channels) == 0
	b.subMu.Unlock()

	var toEvict []Subscriber
	if empty && b.preflights == 0 && b.conn != nil {
		b.closeConnLocked(b.conn)
	} else if len(dropped) > 0 && b.conn != nil {
		slices.Sort(dropped)
		bc := b.conn
		execCtx, cancel := context.WithTimeout(context.Background(), defaultCommandTimeout)
		defer cancel()
		if err := bc.exec(execCtx, buildListenNotifySQL("UNLISTEN", dropped)); err != nil {
			if b.conn == bc {
				toEvict = b.dropConnAndClearLocked(bc, nil, disconnectReasonForErr(err))
			}
		}
	}

	b.ExportStats()
	return toEvict
}

// Close shuts down the broker, closes its dedicated connection, evicts all
// remaining subscribers, and waits for all background goroutines to exit.
func (b *Broker) Close() {
	b.opMu.Lock()
	if b.closed {
		b.opMu.Unlock()
		return
	}
	b.closed = true
	b.closedFlag.Store(true)
	bc := b.conn
	b.conn = nil
	b.connActive.Store(false)

	b.subMu.Lock()
	subs := slices.Collect(maps.Keys(b.bySub))
	clear(b.channels)
	clear(b.bySub)
	clear(b.evicting)
	b.subMu.Unlock()

	if bc != nil {
		bc.close()
	}
	if bc != nil || len(subs) > 0 {
		b.ExportStats()
	}
	b.opMu.Unlock()

	for _, sub := range subs {
		sub.Evict(EvictBrokerClosed)
	}

	// Wait outside opMu so any racing readLoop/eviction goroutine can complete.
	b.wg.Wait()
}

// removeSubChannelLocked removes (sub, ch) from maps. Caller must hold subMu.Lock.
// Returns true if ch's ref-count dropped to 0.
func (b *Broker) removeSubChannelLocked(sub Subscriber, ch string) bool {
	if subChans := b.bySub[sub]; subChans != nil {
		delete(subChans, ch)
		if len(subChans) == 0 {
			delete(b.bySub, sub)
		}
	}
	if subs := b.channels[ch]; subs != nil {
		delete(subs, sub)
		if len(subs) == 0 {
			delete(b.channels, ch)
			return true
		}
	}
	return false
}

// ensureConnLocked returns the live brokerConn or dials a new one. Caller holds opMu.
func (b *Broker) ensureConnLocked(ctx context.Context) (*brokerConn, error) {
	if b.conn != nil {
		return b.conn, nil
	}
	if b.dial == nil {
		return nil, ErrNoDialer
	}
	dialCtx, cancel := withDefaultTimeout(ctx)
	defer cancel()
	raw, err := b.dial(dialCtx)
	if err != nil {
		_ = pgproxy.Metrics().Count(MetricBrokerConnectAttempts, 1, b.tagsWith("outcome:error"), 1)
		return nil, fmt.Errorf("dialing listen/notify broker connection: %w", err)
	}
	_ = pgproxy.Metrics().Count(MetricBrokerConnectAttempts, 1, b.tagsWith("outcome:success"), 1)
	bc := &brokerConn{
		conn:   raw,
		stopCh: make(chan struct{}),
	}
	b.conn = bc
	b.connActive.Store(true)
	b.wg.Go(func() { b.readLoop(bc) })
	if b.heartbeatInterval > 0 {
		b.wg.Go(func() { b.heartbeatLoop(bc) })
	}
	return bc, nil
}

// closeConnLocked cleanly closes bc (intended close, no disconnect metric/eviction).
// Caller holds opMu.
func (b *Broker) closeConnLocked(bc *brokerConn) {
	if b.conn == bc {
		b.conn = nil
		b.connActive.Store(false)
	}
	bc.close()
}

func disconnectReasonForErr(err error) string {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && isFatalSeverity(pgErr.SeverityUnlocalized, pgErr.Severity) {
		return disconnectReasonFatalError
	}
	return disconnectReasonSocketError
}

// dropConnAndClearLocked handles an unexpected error on bc: closes bc, clears
// all subscriptions, records the disconnect metric, and returns all subscribers
// (except exclude) to evict after releasing opMu. Caller holds opMu.
func (b *Broker) dropConnAndClearLocked(bc *brokerConn, exclude Subscriber, reason string) []Subscriber {
	if b.conn != bc {
		return nil
	}
	b.conn = nil
	b.connActive.Store(false)
	bc.close()

	b.subMu.Lock()
	toEvict := make([]Subscriber, 0, len(b.bySub))
	for sub := range b.bySub {
		if sub != exclude {
			toEvict = append(toEvict, sub)
		}
	}
	clear(b.channels)
	clear(b.bySub)
	clear(b.evicting)
	b.subMu.Unlock()

	_ = pgproxy.Metrics().Count(MetricBrokerDisconnects, 1, b.tagsWith("reason:"+reason), 1)
	return toEvict
}

func (b *Broker) handleConnLost(bc *brokerConn, err error, reason string) {
	b.opMu.Lock()
	toEvict := b.dropConnAndClearLocked(bc, nil, reason)
	if len(toEvict) > 0 || err != nil {
		b.ExportStats()
	}
	b.opMu.Unlock()

	if len(toEvict) > 0 {
		pgproxy.Logger().Warn("listen/notify broker connection lost; evicting subscribed sessions",
			"evicted_sessions", len(toEvict), "reason", reason, "error", err)
	}
	for _, sub := range toEvict {
		sub.Evict(EvictBrokerDisconnect)
	}
}

func (b *Broker) heartbeatLoop(bc *brokerConn) {
	ticker := time.NewTicker(b.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-bc.stopCh:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), b.heartbeatTimeout)
			res := bc.execQuery(ctx, heartbeatQuery)
			cancel()

			if bc.closing.Load() {
				return
			}
			var lostErr error
			var reason string
			switch {
			case res.err != nil:
				lostErr = fmt.Errorf("broker heartbeat failed: %w", res.err)
				if errors.Is(res.err, context.DeadlineExceeded) {
					reason = disconnectReasonHeartbeatTimeout
				} else {
					reason = disconnectReasonForErr(res.err)
				}
			case res.scalar != "f":
				lostErr = fmt.Errorf("broker backend is no longer primary (pg_is_in_recovery=%q)", res.scalar)
				reason = disconnectReasonDemotedPrimary
			default:
				continue
			}

			// Close bc before handleConnLost so any Subscribe/Unsubscribe
			// blocked on this dead socket under opMu wakes immediately.
			bc.close()
			b.handleConnLost(bc, lostErr, reason)
			return
		}
	}
}

func (b *Broker) readLoop(bc *brokerConn) {
	var cmdErr error
	var cmdScalar string
	sawScalar := false
	for {
		msg, err := bc.conn.Receive()
		if err != nil {
			_ = bc.conn.Close()
			bc.failAllPending(err)
			if !bc.closing.Load() {
				b.handleConnLost(bc, err, disconnectReasonSocketError)
			}
			return
		}
		switch m := msg.(type) {
		case *pgproto3.NotificationResponse:
			// Copy fields immediately: pgproto3.Frontend reuses its struct across Receive calls.
			b.fanOut(Notification{
				PID:     m.PID,
				Channel: m.Channel,
				Payload: m.Payload,
			})
		case *pgproto3.DataRow:
			if !sawScalar && len(m.Values) > 0 && m.Values[0] != nil {
				cmdScalar = string(m.Values[0])
				sawScalar = true
			}
		case *pgproto3.ErrorResponse:
			pgErr := pgconn.ErrorResponseToPgError(m)
			if isFatalSeverity(m.SeverityUnlocalized, m.Severity) {
				_ = bc.conn.Close()
				bc.failAllPending(pgErr)
				if !bc.closing.Load() {
					b.handleConnLost(bc, pgErr, disconnectReasonFatalError)
				}
				return
			}
			cmdErr = pgErr
		case *pgproto3.ReadyForQuery:
			bc.resolveNextPending(cmdResult{scalar: cmdScalar, err: cmdErr})
			cmdErr = nil
			cmdScalar = ""
			sawScalar = false
		case *pgproto3.RowDescription, *pgproto3.CommandComplete, *pgproto3.EmptyQueryResponse,
			*pgproto3.NoticeResponse, *pgproto3.ParameterStatus:
			// Expected protocol messages; no action needed.
		}
	}
}

type slowEviction struct {
	sub    Subscriber
	reason EvictReason
}

func (b *Broker) fanOut(n Notification) {
	var delivered int64
	var slow []slowEviction

	b.subMu.RLock()
	subs := b.channels[n.Channel]
	for sub := range subs {
		if reason := sub.Deliver(n); reason == 0 {
			delivered++
		} else if reason.IsSlowSubscriber() {
			slow = append(slow, slowEviction{sub: sub, reason: reason})
		}
	}
	b.subMu.RUnlock()

	if delivered > 0 {
		_ = pgproxy.Metrics().Count(MetricNotificationsFannedOut, delivered, b.tags, 1)
	}
	if len(slow) == 0 {
		return
	}

	var toSpawn []slowEviction
	b.subMu.Lock()
	for _, ev := range slow {
		if _, exists := b.bySub[ev.sub]; !exists {
			continue
		}
		if _, already := b.evicting[ev.sub]; already {
			continue
		}
		b.evicting[ev.sub] = struct{}{}
		toSpawn = append(toSpawn, ev)
	}
	b.subMu.Unlock()

	for _, ev := range toSpawn {
		b.wg.Go(func() { b.evictSlowSubscriber(ev.sub, ev.reason) })
	}
}

func (b *Broker) evictSlowSubscriber(sub Subscriber, reason EvictReason) {
	b.recordSlowSubscriberEviction(reason)
	sub.Evict(reason)
	b.UnsubscribeAll(sub)
}

func withDefaultTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, defaultCommandTimeout)
}

type cmdResult struct {
	scalar string
	err    error
}

type pendingCmd struct {
	done chan cmdResult
}

type brokerConn struct {
	conn    Conn
	closing atomic.Bool
	stopCh  chan struct{}
	cmdMu   sync.Mutex
	deadErr error
	pending []*pendingCmd
}

func (bc *brokerConn) exec(ctx context.Context, sql string) error {
	return bc.execQuery(ctx, sql).err
}

func (bc *brokerConn) execQuery(ctx context.Context, sql string) cmdResult {
	if err := ctx.Err(); err != nil {
		return cmdResult{err: err}
	}
	bc.cmdMu.Lock()
	if bc.deadErr != nil {
		err := bc.deadErr
		bc.cmdMu.Unlock()
		return cmdResult{err: err}
	}
	if bc.closing.Load() {
		bc.cmdMu.Unlock()
		return cmdResult{err: io.EOF}
	}
	cmd := &pendingCmd{done: make(chan cmdResult, 1)}
	bc.pending = append(bc.pending, cmd)
	err := bc.conn.SendQuery(ctx, sql)
	if err != nil {
		if n := len(bc.pending); n > 0 && bc.pending[n-1] == cmd {
			bc.pending = bc.pending[:n-1]
		}
		bc.cmdMu.Unlock()
		return cmdResult{err: err}
	}
	bc.cmdMu.Unlock()

	select {
	case res := <-cmd.done:
		return res
	case <-bc.stopCh:
		return cmdResult{err: io.EOF}
	case <-ctx.Done():
		return cmdResult{err: ctx.Err()}
	}
}

func isFatalSeverity(unlocalized, localized string) bool {
	sev := cmp.Or(unlocalized, localized)
	return sev == "FATAL" || sev == "PANIC"
}

func (bc *brokerConn) resolveNextPending(res cmdResult) {
	bc.cmdMu.Lock()
	var cmd *pendingCmd
	if len(bc.pending) > 0 {
		cmd = bc.pending[0]
		bc.pending[0] = nil
		bc.pending = bc.pending[1:]
		if len(bc.pending) == 0 {
			bc.pending = bc.pending[:0]
		}
	}
	bc.cmdMu.Unlock()
	if cmd != nil {
		cmd.done <- res
	}
}

func (bc *brokerConn) failAllPending(err error) {
	bc.cmdMu.Lock()
	if bc.deadErr == nil {
		bc.deadErr = err
	}
	pending := bc.pending
	bc.pending = nil
	bc.cmdMu.Unlock()
	for _, cmd := range pending {
		cmd.done <- cmdResult{err: err}
	}
}

func (bc *brokerConn) close() {
	if bc.closing.CompareAndSwap(false, true) {
		close(bc.stopCh)
		_ = bc.conn.Close()
		bc.failAllPending(io.EOF)
	}
}
