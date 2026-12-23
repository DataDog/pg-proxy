---
# Unless explicitly stated otherwise all files in this repository are licensed
# under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/)
# Copyright 2026-Present Datadog, Inc.
title: "Metrics"
description: "Metric clients, session overrides, and selected metric names."
---

The library uses its own `pgproxy.MetricsClient` interface for its process-wide metric client. Existing StatsD clients implement it directly. Supply it as `pgproxy.Dependencies.Metrics` during `Bootstrap`. A missing client is replaced by a no-op implementation.

`pkg/otel.NewMetrics` adapts a caller-owned OpenTelemetry meter. Counts become
counters, gauges become synchronous gauges, and distributions become histograms.
`Timing` records milliseconds. Names and tag values are preserved; tag keys split
at the first colon. The adapter records every measurement and ignores StatsD
transport sampling hints. The caller owns provider shutdown and export.

## Metric names

Metric names start with a namespace, `datadog.` by default, followed by `pg_proxy.`, for example `datadog.pg_proxy.messages`. Set `pgproxy.Dependencies.MetricNamespace` to replace the namespace. A missing trailing dot is added, and `Bootstrap` panics unless the namespace starts with a letter and contains only letters, digits, `_` and `.`; `pgproxy.NormalizeMetricNamespace` returns the same check as an error. Library code emits bare names, such as `pg_proxy.messages`, and the process-wide client installed by `Bootstrap` adds the namespace exactly once. Do not also set a namespace on the client, such as `statsd.WithNamespace`, or names are prefixed twice.

The exported name constants, such as `pgproxy.MetricMessageLatency` and `session.MetricMessages`, are bare names too. A session metric override receives bare names, so compare them against the constants. Forward them through `pgproxy.Metrics()`, or wrap them with `pgproxy.MetricName(...)` when sending to another client, or they lose the namespace.

The tables below show names with the default namespace.

## Session metrics

`server.RuntimeConfig.Metrics` accepts a `session.Metrics` implementation with these methods:

```go
Count(name string, value int64, tags session.MetricTags)
Distribution(name string, value float64, tags session.MetricTags)
```

These are method signatures, not a complete implementation. `MetricTags.Tags()` returns the tags; `MetricTags.Key()` returns a stable lookup key for that combination. When the session override is omitted, session measurements use the process-wide client. An override affects session measurements, not every metric in the library.

## Selected session measurements

All names below have the prefix `datadog.pg_proxy.`. This is a selected inventory, not a complete list.

| Name after prefix | Type | Measurement |
| --- | --- | --- |
| `messages` | Count | Client protocol messages observed. |
| `messages.latency_us` | Distribution | Message-handling time in microseconds. |
| `messages.queries` | Count | Queries observed. |
| `messages.parse.latency_us` | Distribution | Query-classification time in microseconds. |
| `messages.load_shedding_rejected` | Count | Requests rejected by load shedding. |
| `client_messages.body_length_bytes` | Distribution | Client-message body size estimated from decoded fields, in bytes, excluding the protocol header. |
| `flush_postgres.latency_us` | Distribution | Backend-buffer flush time in microseconds. |
| `sessions.buffer_flush.count` | Distribution | Client-buffer flush count recorded when the reply loop performs its final flush. |
| `session.observer_panic` | Count | Recovered panics in a `session.Observer` callback, tagged `hook` with the callback name, such as `checkout` or `frontend_message`. The session disables that observer. |
| `backend.checkout_annotator_panic` | Count | Recovered panics in `backend.Config.CheckoutAnnotator`. The checkout continues without an annotation. |

Message measurements add a `message` tag to the session's base tags.

The body-size metric can omit trailing padding accepted by the decoder and does not enforce a size limit. See [Client-message size limitations](../limitations.md#client-messages-have-no-configured-size-limit).

## Connection-pool gauges

`pool.ExportPoolStats` emits the `pgxpool.Stat` gauges below. `pool.ExportStats` (used by `PGXPool.ExportStats`) also emits `pool_acquired_peak` and `pool_acquired_tracked` when `PoolStats.Peak` is set. Both add `direct_pool:true` or `direct_pool:false` to the supplied tags. All names have the prefix `datadog.pg_proxy.connections.`.

| Name after prefix | Value |
| --- | --- |
| `pool_total` | Total connections. |
| `pool_acquired` | Currently acquired connections. |
| `pool_acquired_total` | Cumulative successful acquisitions, emitted as a gauge. |
| `pool_idle` | Idle connections. |
| `pool_constructing` | Connections being created. |
| `pool_max` | Maximum connections. |
| `pool_acquired_peak` | Highest caller-held connection count over the trailing `peak.Window` (emitted by `ExportStats` when `PoolStats.Peak` is set). |
| `pool_acquired_tracked` | Current caller-held connection count tracked by `peak.Tracker` (emitted by `ExportStats` when `PoolStats.Peak` is set). |

When a metrics backend is configured, the `pg-proxy` binary exports the `pgxpool.Stat` gauges and `sessions.waiting` every 2 seconds for each cluster's primary pool, tagged `database:<dbname>` and `database_cluster:<cluster>`. It stops at shutdown. The `pg-proxy` binary does not install a `peak.Tracker`, so `pool_acquired_peak` and `pool_acquired_tracked` are only emitted by library embedders that install one. Library embedders start the same collection with `backend.Runtime.StartStats`, which `Runtime.Close` stops. Supplying a metric client does not start collection by itself.

## Pool waits and connection reuse

These names use the prefix `datadog.pg_proxy.` and are emitted through the process-wide metric client.

| Name after prefix | Type | Meaning |
| --- | --- | --- |
| `sessions.waiting` | Gauge | Sessions currently waiting for backend checkout, exported every 2 seconds with the [connection-pool gauges](#connection-pool-gauges). |
| `sessions.sync_standby_fallback` | Count | Parser-confirmed read checkouts using or unable to use the experimental synchronous standby, with `outcome` and `reason` tags; see below. |
| `sessions.connect_wait_us` | Distribution | Time through a successful backend acquisition, in microseconds. Failed acquisitions are not included. |
| `sessions.connections.destroyed.release_non_idle` | Count | Backend connections closed because release found a state unsafe for reuse (including `state:unhealthy` after an unexpected `NotificationResponse` from an indirect `LISTEN`); includes a `state` tag. |
| `sessions.connections.guc_reset_failure` | Count | Failed resets before connection reuse. The reset runs `RESET ALL`; without role management it first runs `RESET SESSION AUTHORIZATION` and `RESET ROLE`. |
| `sessions.connections.reset` | Count | Releases that reach the reset decision, one each, with `outcome:reset` or `outcome:skipped` and a `reason` tag (see below). A release that closes its connection first, such as one left in an unsafe state, is not counted. |
| `sessions.connections.reset.latency_us` | Distribution | Time to send the reset and read its reply, in microseconds, including the `audit` check. Only releases whose reset succeeded; tagged with `reason`, and `check` when present. |
| `sessions.connections.reset.would_leak` | Count | In `audit` mode, settings that an audited release found changed: settings that `dynamic` would have left for the next client. One count per setting and check, tagged `setting:<name>` and `check:list` or `check:full`. On a release with the full check, a setting that both checks find is counted once with each tag. |

The three reset metrics depend on the database's [`reset_mode`](../../explanation/pooling.md#session-reset-modes). `always` emits none of them. In the other modes, each carries a `reset_mode` tag, and `sessions.connections.reset` carries one of these reasons. A release gets the first reason in the table that applies:

| `reason` | Meaning |
| --- | --- |
| `client_sql` | The client's SQL may have changed session state. |
| `prepared_stmt` | A `Bind` ran a prepared statement whose SQL may change session state, or one the proxy could not match to its `Parse`. |
| `parameter_status` | PostgreSQL reported a changed setting with `ParameterStatus`. |
| `server_version` | The server is one of the releases listed in [Reset modes](../compatibility.md#reset-modes) and no role implementation is in use, so the proxy reset a release it would otherwise have skipped. |
| `clean` | `dynamic` found nothing to reset and skipped the reset. |
| `audit` | `audit` reset a release that `dynamic` would have skipped. A `check` tag says what it checked: `none`, `list` for the built-in settings, the role, and `reset_audit_settings`, or `full` for the list and every setting that `pg_settings` shows changed in the session. |
| `off` | `off` skipped the reset. |

`reset_audit_rate` sets the share of `audit`-reason releases that run a check, `0.1` by default. A share of `0.01` of all `audit`-reason releases runs the `full` check, which reads `pg_settings` and costs more; with a `reset_audit_rate` below `0.01`, every checked release runs it. A `would_leak` count names the setting, never its value; `setting:current_user` stands for the role. The proxy also logs a `reset_would_leak` warning with the changed setting names and the backend PID.

A high waiting count together with an acquired count near the pool maximum suggests pool pressure. Low PostgreSQL CPU alone does not rule it out: open transactions can retain connections between statements.

Backend pool metrics use `database` for the configured backend name and `database_cluster` for the cluster key. Session metrics describe the client-facing logical database. Account for proxy instances and `direct_pool` when aggregating pool gauges.

## Synchronous standby read fallback

The opt-in library fallback emits `datadog.pg_proxy.sessions.sync_standby_fallback`
through the process-wide client, tagged with `database`, `database_cluster`,
`outcome:used` or `outcome:not_used`, and a bounded `reason`:

| `reason` | Meaning |
| --- | --- |
| `eligible` | The read acquired a standby connection and successfully constructed its session link (`outcome:used`). This does not assert that SQL execution succeeded. |
| `leader_healthy` | The leader recovered before standby checkout finished. |
| `primary_metadata_missing`, `primary_wal_missing` | No complete cached primary observation or flush position is available. |
| `primary_not_retained`, `primary_not_remote_apply` | The cached primary is outside retained discovery or does not use `remote_apply`. |
| `sync_standby_names_unsupported` | Synchronous membership is empty, ambiguous, or outside the experiment's supported single-name syntax. |
| `standby_metadata_missing`, `no_matching_standby` | Candidate observations are incomplete, or no retained candidate matches the configured synchronous slot name. |
| `standby_not_in_recovery`, `standby_not_remote_apply` | A matching candidate has the wrong recovery state or commit setting. |
| `standby_wal_missing`, `standby_wal_behind` | Replay position is unknown or behind the cached primary flush position. |
| `ambiguous_standby`, `no_eligible_standby` | Multiple candidates qualify, or multiple matching candidates fail eligibility checks. |
| `pool_unavailable`, `pool_replaced` | The pool could not be created, was closed, or was replaced during acquisition. |
| `acquire_failed`, `acquire_canceled`, `link_setup_failed` | Connection acquisition failed or was canceled, or session link construction failed. |
| `disabled` | The standby source became unavailable before checkout. |

The counter records one outcome for each parser-confirmed read requesting a new
fallback checkout while the leader is unhealthy. Writes, unclassified SQL,
already-held links, and ordinary healthy-leader checkouts are excluded. Reads
are classified during an outage even when no standby qualifies, so rejected
fallbacks remain observable. The normal primary path may still serve a read
counted as `not_used`.

For `not_used`, a warning includes the cluster, reason, and any acquisition or
link-setup error. Warnings are limited to one per second per backend; every
checkout still increments the counter. SQL and parameter values are not added
to the fallback metric or warning.

## Traffic mirroring

These counters use the prefix `datadog.pg_proxy.session.` and the process-wide metric client, independently of the session metric override.

| Name after prefix | Meaning |
| --- | --- |
| `message_mirrored` | Message copies admitted to the queue. This does not mean replay succeeded. |
| `message_mirror_dropped` | The first copy in a batch rejected by a capacity limit; `reason:session` or `reason:global` identifies the budget. Later messages in that batch are neither copied nor counted. |
| `mirror.replayed` | Messages forwarded to a shadow link (`kind:msg`), completed flushes (`kind:flush`), or a `Parse` skipped because the shadow connection already had the statement (`kind:parse_existing`; also counted as `kind:msg`). This is not a result-equivalence check. |
| `mirror.replay_errors` | Replay failures, tagged by `op`: `acquire` (could not get a shadow connection), `flush` (flush or drain failed), `stmt_rejected` (an error occurred in a batch that created a prepared statement, so the statement may be missing and the connection was discarded), or `reparse_budget` (the session's queue byte cap or the shared byte budget could not admit a `Parse` that re-creates a missing statement on the shadow connection, so the batch was skipped). Other errors that the shadow returns for replayed statements are counted only in `mirror.replay_error_response`. |
| `mirror.replay_error_response` | Error responses from the shadow, tagged `code:<SQLSTATE>`. After a non-fatal error, the flush still counts as `mirror.replayed` with `kind:flush`, unless the batch created a prepared statement since its last flush; then it counts as `mirror.replay_errors` with `op:stmt_rejected`. A `FATAL` error counts as `op:flush`. |
| `mirror.shadow_reparse` | `Parse` messages the worker sent to re-create a named statement on a shadow connection that lacked it. |
| `mirror.catalog_miss` | A replayed `Bind` or `Describe` named a statement the worker has no definition for, for example because its `Parse` was dropped. The message is still replayed and can fail on the shadow. |
| `mirror.worker.stop_timeout` | Worker teardown exceeded its first waiting period and attempted to force-close its shadow link. |
| `mirror.worker.stop_abandoned` | The worker still had not stopped after the second waiting period. |

These are selected measurements, not an exhaustive count of all lost replay work. A dropped message can cause later messages in its batch to be skipped, and closing a queue discards its unread tail. See [Traffic mirroring](../../explanation/traffic-mirroring.md).

## Multiplexed `LISTEN` and `NOTIFY`

These metrics use the prefix `datadog.pg_proxy.listen_notify.` and the process-wide metric client, tagged with `database:<dbname>` and `database_cluster:<cluster>` (except `rejected` with `reason:unsupported_backend` or `reason:disabled`, which is emitted through the session metric client with the session's tags). The gauges are updated on subscription and connection transitions and exported every 2 seconds alongside the [connection-pool gauges](#connection-pool-gauges).

| Name after prefix | Type | Tags | Measurement |
| --- | --- | --- | --- |
| `broker_connections` | Gauge | `database`, `database_cluster` | Active dedicated broker connections for the cluster (`0` or `1`). |
| `subscribed_channels` | Gauge | `database`, `database_cluster` | Distinct channels currently listened to by the cluster's broker. |
| `subscriber_sessions` | Gauge | `database`, `database_cluster` | Client sessions with at least one active subscription on the cluster's broker. |
| `queue_bytes` | Gauge | `database`, `database_cluster` | Global bytes currently buffered across all subscriber queues sharing the broker's `QueueBudget`. |
| `subscriber_queue_high_water_bytes` | Distribution | `database`, `database_cluster` | Peak buffered notification bytes reached by a listening session, recorded when the subscriber closes. |
| `notifications_fanned_out` | Count | `database`, `database_cluster` | Notification deliveries enqueued to subscribed client sessions. |
| `slow_subscriber_evictions` | Count | `database`, `database_cluster`, `reason:overflow\|global_budget\|lag\|write_error` | Subscribed sessions evicted for exceeding per-subscriber bytes, global queue budget, max lag, or failing a client socket write. |
| `rejected` | Count | `database`, `database_cluster` (or session tags), `reason:max_channels\|max_subscriptions\|unsupported_backend\|disabled\|broker_closed` | `LISTEN`/`UNLISTEN` operations rejected by channel/subscription caps, an unsupported backend pool, a disabled proxy, or a closed broker. |
| `broker_disconnects` | Count | `database`, `database_cluster`, `reason:socket_error\|demoted_primary\|heartbeat_timeout\|fatal_error` | Unexpected broker primary connection drops that evicted subscribed sessions. |
| `broker_connect_attempts` | Count | `database`, `database_cluster`, `outcome:success\|error` | Dedicated broker connection dial attempts. |

## Trace operations

The native Datadog tracer sends these metrics in `sampled` child-span mode, the default with `-telemetry datadog`. They time the same query phases as the child spans, including phases whose child spans are skipped, and are sent for every root span whether or not its trace is kept. They use the prefix `datadog.pg_proxy.trace_operations.` and the process-wide metric client, independently of the session metric override. The `full` mode and the OpenTelemetry adapter do not send them.

| Name after prefix | Type | Measurement |
| --- | --- | --- |
| `hits` | Count | Completed query phases, including failed ones. |
| `errors` | Count | Phases that failed, tagged `source:postgres` for a PostgreSQL error response or `source:proxy` for a failure the proxy observed. |
| `latency_us` | Distribution | Phase duration in microseconds. |

Each has an `operation` tag naming the phase: `handling_messages`, `forwarding_to_postgres`, `query_execution_and_proxying`, `batch_execution_and_proxying`, or `returning_rows_to_client`. See [Child spans and operation metrics](tracing.md#child-spans-and-operation-metrics).

## Local development

Use `-telemetry datadog` for native DogStatsD export. The public StatsD client
implements `MetricsClient` directly, preserving distributions, timing units,
and sampling. `pkg/datadog.Start` can create it or reuse a supplied client.
When `Start` creates the client, it turns on client-side aggregation for
distributions and timings. At each flush, the client sends each metric context
once with all of its samples. It flushes every 250 ms in `sampled` child-span
mode and every 2 seconds otherwise; `StatsdOptions` can change the interval.

Set `OTEL_METRICS_EXPORTER=otlp` to enable OTLP/HTTP metric export in the `pg-proxy`
binary. `OTEL_METRIC_EXPORT_INTERVAL` controls the interval in milliseconds
(default `60000`); `1000` is useful for local verification. The provider also
flushes on shutdown. Use a receiver with a metrics pipeline, then run queries
and look for `datadog.pg_proxy.messages.queries` and
`datadog.pg_proxy.messages`.

The binary also collects [connection-pool gauges](#connection-pool-gauges) every 2 seconds. The exporter sends the latest values at each export interval.
See the [telemetry configuration](index.md) for endpoint settings.
Embedders supply a metric client through `pgproxy.Dependencies.Metrics`, described
in [Go library configuration](../configuration/library.md).
