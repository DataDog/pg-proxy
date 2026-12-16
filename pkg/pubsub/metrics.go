// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pubsub

const (
	// MetricBrokerConnections is a gauge (0 or 1 per cluster) reporting whether
	// the cluster's dedicated LISTEN/NOTIFY broker connection is active.
	MetricBrokerConnections = "pg_proxy.pubsub.broker_connections"
	// MetricSubscribedChannels is a gauge reporting the number of distinct
	// channels currently listened to by this cluster's broker.
	MetricSubscribedChannels = "pg_proxy.pubsub.subscribed_channels"
	// MetricSubscriberSessions is a gauge reporting the number of client
	// sessions with at least one active channel subscription on this broker.
	MetricSubscriberSessions = "pg_proxy.pubsub.subscriber_sessions"
	// MetricNotificationsFannedOut counts notification deliveries enqueued
	// to subscribed client sessions.
	MetricNotificationsFannedOut = "pg_proxy.pubsub.notifications_fanned_out"
	// MetricSlowSubscriberEvictions counts subscriber sessions evicted because
	// their notification queue overflowed or their client write failed/timed out.
	MetricSlowSubscriberEvictions = "pg_proxy.pubsub.slow_subscriber_evictions"
	// MetricBrokerDisconnects counts unexpected broker backend connection drops
	// that evicted subscribed sessions.
	MetricBrokerDisconnects = "pg_proxy.pubsub.broker_disconnects"
)
