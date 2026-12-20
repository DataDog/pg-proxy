// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package listennotify

const (
	// MetricBrokerConnections is a gauge (0 or 1 per cluster) reporting whether
	// the cluster's dedicated LISTEN/NOTIFY broker connection is active.
	MetricBrokerConnections = "pg_proxy.listen_notify.broker_connections"
	// MetricSubscribedChannels is a gauge reporting the number of distinct
	// channels currently listened to by this cluster's broker.
	MetricSubscribedChannels = "pg_proxy.listen_notify.subscribed_channels"
	// MetricSubscriberSessions is a gauge reporting the number of client
	// sessions with at least one active channel subscription on this broker.
	MetricSubscriberSessions = "pg_proxy.listen_notify.subscriber_sessions"
	// MetricQueueBytes is a gauge reporting global bytes currently buffered
	// across all subscriber queues sharing this broker's queue budget.
	MetricQueueBytes = "pg_proxy.listen_notify.queue_bytes"
	// MetricSubscriberQueueHighWaterBytes is a distribution emitted when a
	// listening session closes, recording its peak buffered notification bytes.
	MetricSubscriberQueueHighWaterBytes = "pg_proxy.listen_notify.subscriber_queue_high_water_bytes"
	// MetricNotificationsFannedOut counts notification deliveries enqueued
	// to subscribed client sessions.
	MetricNotificationsFannedOut = "pg_proxy.listen_notify.notifications_fanned_out"
	// MetricSlowSubscriberEvictions counts subscriber sessions evicted for
	// slowness or client write failures, tagged with
	// reason:overflow|global_budget|lag|write_error.
	MetricSlowSubscriberEvictions = "pg_proxy.listen_notify.slow_subscriber_evictions"
	// MetricRejected counts LISTEN/UNLISTEN operations rejected by limits or
	// broker state, tagged with
	// reason:max_channels|max_subscriptions|unsupported_backend|disabled|broker_closed.
	MetricRejected = "pg_proxy.listen_notify.rejected"
	// MetricBrokerDisconnects counts unexpected broker backend connection drops
	// that evicted subscribed sessions, tagged with
	// reason:socket_error|demoted_primary|heartbeat_timeout|fatal_error.
	MetricBrokerDisconnects = "pg_proxy.listen_notify.broker_disconnects"
	// MetricBrokerConnectAttempts counts dedicated broker connection dial
	// attempts, tagged with outcome:success|error.
	MetricBrokerConnectAttempts = "pg_proxy.listen_notify.broker_connect_attempts"
)
