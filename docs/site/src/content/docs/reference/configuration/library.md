---
# Unless explicitly stated otherwise all files in this repository are licensed
# under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/)
# Copyright 2026-Present Datadog, Inc.
title: "Go library configuration"
description: "Go types and callbacks for configuring PG Proxy in your application."
---

When building your own Go application with the PG Proxy library, use the types and callbacks below to configure its listener, authentication, routing, and telemetry.

If you run the `pg-proxy` binary, see [configuration file reference](configuration-file.md) for the options it exposes.

## Process dependencies

Call `pgproxy.Bootstrap(pgproxy.Dependencies{...})` early in application startup, before constructing proxy components.

| Field | Type | When omitted |
| --- | --- | --- |
| `LogHandler` | `slog.Handler` | Library diagnostic records are discarded. |
| `Metrics` | `pgproxy.MetricsClient` | Metrics sent through the global client are discarded. |
| `MetricNamespace` | `string` | Metric names use `pgproxy.DefaultMetricNamespace`, `datadog.`. See [Metric names](../observability/metrics.md#metric-names). |
| `Tracer` | `pgproxy.Tracer` | Query spans are not recorded. |

These dependencies are process-wide. `Bootstrap` returns a restore function for tests; tests that replace these dependencies must not run in parallel with one another. Providers and exporters are owned by the application.

## Listener and server

`server.Config` composes the listener and session runtime.

| Field | Purpose |
| --- | --- |
| `ListenAddress` | TCP address to bind. |
| `TLSConfig`, `RequireTLS` | Client-side TLS configuration and requirement. |
| `Admission` | Session admission policy. |
| `Authenticate` | Authentication callback supplied by the application. |
| `AuthenticationMessageLimit` | Maximum message body size during authentication, in bytes. `0` means no limit. The binary uses 16 KiB. |
| `StartupTimeout` | Time allowed for TLS, startup, and authentication. `0` means no limit. The binary uses 10 seconds. |
| `MaxPendingConnections` | Maximum connections in startup at once; more are closed. `0` means no limit. The binary uses 100. |
| `LoadShedder` | Load-shedding integration. |
| `Sessions` | Required session registry for lookup and lifecycle management. |
| `Runtime` | Routing inventory and session integrations. |

`server.NewServer` requires both `Sessions` and `Runtime.Inventory`. Construction binds the listener socket.

## Routing and session runtime

| `server.RuntimeConfig` field | Purpose |
| --- | --- |
| `Inventory` | Required lookup of logical databases and backend state. |
| `Settings` | `topology.RuntimeConfig`, including `PostgresMessageBufferSize` and `ClientDisconnectTimer`. |
| `ParameterStatuses` | Optional callback to update a private copy of backend parameters. The callback must not retain the map. |
| `Observers` | Optional slice of `server.SessionObserverFactory` builders that attach read-only `session.Observer` instances to each authenticated session. |
| `RandomInt` | Random-number function used by routing. |
| `Mirroring` | Session traffic-mirroring integration. |
| `Metrics` | Optional session metric implementation; otherwise sessions use the global metric client. |
| `EnableTraceParameters` | Set to `true` to capture raw bind values in sampled Datadog and OTel query traces. Defaults to `false`; SQL text is unaffected. Also available in `session.Config`. |

`topology.DefaultPostgresMessageBufferSize` is `10_240`. The library does not apply it for you: with `PostgresMessageBufferSize` left at `0`, the session flushes to the client after every reply message. Set it to `topology.DefaultPostgresMessageBufferSize` unless you have a reason not to. The `pg-proxy` binary uses the default unless `proxy.postgres_msg_buffer_size` (JSON: `postgresMsgBufferSize`) is set to a positive value. Negative values fail at startup.

`PostgresMessageBufferSize` controls when buffered replies are flushed to the client. It does not cap incoming message sizes; see [Client-message size limitations](../limitations.md#client-messages-have-no-configured-size-limit).

`ClientDisconnectTimer` selects how each session checks for a client that disconnects during a backend checkout: `false`, the default, starts a goroutine and a ticker for each checkout, and `true` keeps one timer for the session. It is the library form of the `client_disconnect_timer` proxy setting.

`ReplyBufferPool` is the library form of the `reply_buffer_pool` proxy setting, and it is off by default. With `true`, a reply of 512 bytes or more continues in a buffer from a pool that all sessions share, and the buffer goes back to the pool after the reply's last write to the client. Thus the client connection must not keep the slice that `Write` receives, as `io.Writer` requires.

## Rejecting a request from `Checkout`

When `session.Backend.Checkout` returns an error, the session closes: the client receives a `FATAL` error and must reconnect. A backend that knows the failure is brief can refuse the request and keep the session by returning a `*session.RejectError`, which `Checkout` may wrap:

```go
return session.AcquiredLink{}, &session.RejectError{
	Code:    "40001",
	Message: "routing is briefly unavailable, retry the transaction",
	Cause:   err,
}
```

| `session.RejectError` field | Purpose |
| --- | --- |
| `Code` | SQLSTATE sent to the client. Empty means `XX000`. |
| `Message` | Error message sent to the client. |
| `Cause` | Reason for the rejection. The session logs it at debug level and never sends it to the client. |

The client receives an `ERROR` with `Code` and `Message` in reply to the message that needed the checkout, followed by `ReadyForQuery`. With the extended query protocol the session discards the client's messages until `Sync`, as PostgreSQL does after an error. A `LISTEN` or `UNLISTEN` that the session staged earlier in the same batch is dropped with it. Nothing was sent to PostgreSQL for the request, so the client can send it again on the same connection. Choose a `Code` that the application's drivers retry, such as `40001`.

Only an error returned by `Checkout` is treated this way, with query load shedding on or off. Any other error from `Checkout`, and a `RejectError` from any other call, closes the session. A checkout happens only when the session holds no backend connection, so a rejection never interrupts a transaction in progress. `messages.checkout_rejected` counts rejections; see [Metrics](../observability/metrics.md).

## Session observers and checkout metadata

Embedders that need to observe protocol traffic or attach per-checkout metadata (such as the exact pool selected after replica fallback and the effective PostgreSQL role) configure two complementary hooks:

- `backend.Config.CheckoutAnnotator`: runs once per checkout with a `session.CheckoutMeta` value (containing `ClusterName`, `Pool`, `EffectiveRole`, `Rerouted`, and `ForReadQuery`) and returns an optional annotation stored in `CheckoutMeta.Annotation`. `EffectiveRole` is the passthrough role when a `RoleSessionFactory` sets it, and otherwise the user the connection logged in as. It never receives the underlying `link.Link` or `*pgxpool.Conn`. Panics are recovered, logged, and counted via `pg_proxy.backend.checkout_annotator_panic`.
- `server.RuntimeConfig.Observers`: a slice of `server.SessionObserverFactory` functions composed in registration order. Each returned `session.Observer` (embed `session.NoopObserver` to implement only the callbacks needed) runs synchronously on the session goroutine with no session locks held, receiving `OnCheckout(CheckoutMeta)`, `OnFrontendMessage`, `OnBackendMessage`, `OnClientFlushSucceeded`, `OnRelease`, and `OnClosed`. A panic in any observer callback is recovered, disables only that observer, calls its `OnClosed` once, and emits `pg_proxy.session.observer_panic`; the session and remaining observers continue unaffected.

### Migrating from the removed APIs

| Removed | Replacement |
| --- | --- |
| `Hooks.FrontendMessage`, `BackendMessage`, `ClientFlushSucceeded`, `Closed` | `Observer.OnFrontendMessage`, `OnBackendMessage`, `OnClientFlushSucceeded`, `OnClosed` |
| `Hooks.LinkChanged`, `RoutedLinkChanged` | `Observer.OnCheckout` and `OnRelease` |
| `backend.LinkDecorator` and `session.Config.DecorateLink` | `backend.Config.CheckoutAnnotator`, with the selected pool in `CheckoutMeta.Pool` |
| `server.SessionExtensions` and `SessionExtensionsFactory` | `server.RuntimeConfig.Observers` |
| `Backend.Acquire` | `Backend.Checkout` |

`Hooks.BackendChanged`, `ReadStatesChanged` and `DiscardChanged` have no replacement callback; they were removed on purpose, because their lock-ordering rules are what this API removes. An observer that needs this state can read `Session.Backend`, `ReadStates` and `DiscardUntilSync` from its callbacks, which run on the session goroutine. Remaps are visible there after they apply, at the next message boundary.

## Logical databases

`topology.LogicalDatabase.Cluster` selects the primary cluster. `ReadClusters` maps read-cluster names to their runtime weights. The application supplies configuration and backend discovery through the inventory interfaces.

## Connection reset on release

`backend.Config.PrimaryReset` and `ReplicaResets`, in `Replicas` order, select how links from each pool reset their connection when it returns to the pool. Build one `link.ResetPolicy` per pool with `link.NewResetPolicy(database.DatabaseSettings)`, which validates the `reset_mode`, `reset_audit_settings`, and `reset_audit_rate` fields, and share it across that pool's links. The zero `ResetPolicy`, and a missing `ReplicaResets` entry, reset on every release, like `always`. On a link that has a role implementation from `RoleSessionFactory`, that implementation resets the role and the reset runs only `RESET ALL`. See [Session reset modes](../../explanation/pooling.md#session-reset-modes).

## Multiplexed `LISTEN` and `NOTIFY`

Set `backend.Config.ListenNotify` to a non-nil `*listennotify.Config` to enable multiplexed `LISTEN`/`UNLISTEN` on a cluster backend. Leaving `ListenNotify` nil disables it.

| `listennotify.Config` field | Default | Purpose |
| --- | --- | --- |
| `MaxChannels` | `1000` | Maximum distinct `LISTEN` channels on this cluster's broker. |
| `MaxSubscriptionsPerSession` | `100` | Maximum active `LISTEN` channels per client session. |
| `SubscriberQueueMaxBytes` | `4 MiB` | Maximum buffered notification bytes per subscriber before eviction with `FATAL 57P01`. |
| `SubscriberMaxLag` | `30s` | Maximum age of the oldest unread notification before eviction with `FATAL 57P01`. |
| `GlobalQueueBudget` | Per-broker `256 MiB` budget | Shared `*listennotify.QueueBudget` capping total buffered notification bytes across brokers. |
| `HeartbeatInterval` | `5s` | How often the broker probes its primary connection with `SELECT pg_is_in_recovery()`. Negative disables periodic heartbeats. |
| `HeartbeatTimeout` | `3s` | Timeout for each heartbeat probe before treating the broker connection as dead. |
| `Dial` | Derived from `cfg.Primary` | Optional `listennotify.DialFunc` opening the dedicated primary connection outside the transaction pool. When omitted, `backend.New` builds `listennotify.NewDynamicPGDialer` from `pool.DialConfigResolver(cfg.Primary)`. |
| `MetricTags` | `database:<PrimaryDatabaseName>`, `database_cluster:<ClusterName>` | Tags attached to the broker's metrics. |

Call `listennotify.NewQueueBudget(maxBytes)` once at startup and pass the resulting `*listennotify.QueueBudget` into `GlobalQueueBudget` on every cluster's `listennotify.Config` to enforce a single proxy-wide buffered-byte cap across all clusters (non-positive values use `listennotify.DefaultGlobalQueueMaxBytes`, 256 MiB):

```go
budget := listennotify.NewQueueBudget(256 << 20) // 256 MiB across all clusters

clusterA := backend.New(backend.Config{
	ClusterName:         "cluster-a",
	PrimaryDatabaseName: "app_db",
	Primary:             primaryPoolA,
	ListenNotify: &listennotify.Config{
		GlobalQueueBudget: budget,
	},
})
```

Embedding applications that wrap `*backend.Runtime` in a custom `session.Backend` wrapper must implement `Unwrap() session.Backend` returning the wrapped backend (or implement `session.ListenNotifyBackend` directly) so `Session` can follow the wrapper chain and discover the broker.

When no broker is configured (because `backend.Config.ListenNotify` is `nil`, `listen_notify_enabled` is `false`, or neither `Dial` nor a `pool.DialConfigResolver`-capable primary pool is provided), `LISTEN` returns PostgreSQL error `0A000` (`feature_not_supported`) instead of passing through to a pooled backend, while `UNLISTEN` and `UNLISTEN *` succeed locally as no-ops so driver connection-reset hooks continue working. See [Multiplexed `LISTEN` and `NOTIFY`](../../explanation/pooling.md#multiplexed-listen-and-notify).

## Telemetry settings

Install telemetry dependencies with `pgproxy.Bootstrap` before creating proxy components. Omitted integrations are disabled. Your application keeps providers and clients alive until sessions stop, then flushes and shuts them down.

### OpenTelemetry

Create the providers and exporters in your application, then adapt their instruments:

| Dependency | Adapter |
| --- | --- |
| `Tracer` | `pkg/otel.NewTracer(tracerProvider.Tracer("pg-proxy"))` |
| `Metrics` | `pkg/otel.NewMetrics(meterProvider.Meter("pg-proxy"))` |
| `LogHandler` | `pkg/otel.NewLogHandler(loggerProvider.Logger("pg-proxy"))` |

Pass these as `pgproxy.Dependencies` to `Bootstrap`. The adapters do not create exporters or install global OTel providers. Configure export, identity, and sampling on the providers your application owns.

### Datadog

Call `pkg/datadog.Start(Options{})` to create integrations from `DD_*` settings. Handle its error, pass the returned dependencies to `Bootstrap`, and call its returned shutdown function after sessions stop.

| `Options` field | Purpose |
| --- | --- |
| `Dependencies` | Reuse existing integrations. The helper creates only missing ones and never starts or stops supplied clients. |
| `TracerOptions` | Native Datadog tracer options. |
| `StatsdOptions` | Native DogStatsD client options. They apply after the default, `statsd.WithExtendedClientSideAggregation()`, so they can change it. |
| `LogWriter` | JSON log destination; defaults to stderr. Ignored when a log handler is supplied. |
| `LogLevel` | Minimum JSON log severity as a `slog.Level`; defaults to INFO. Ignored when a log handler is supplied. |

If your application already runs the global Datadog tracer, use
`datadog.NewTracer(datadog.ChildSpansSampled)` to select sampled child spans.
After handling any error, pass the adapter as `pgproxy.Dependencies.Tracer` and
your DogStatsD client as `pgproxy.Dependencies.Metrics` to `pgproxy.Bootstrap`.
Your application manages both clients. Use `datadog.Tracer{}` or pass
`datadog.ChildSpansFull` to `NewTracer` to retain every child span.

`NewTracer` returns an error for sampled mode when `DD_SPAN_SAMPLING_RULES`
or `DD_SPAN_SAMPLING_RULES_FILE` is set. Use `full` mode if your application
configures single-span sampling rules in code.

See [Telemetry configuration](../observability/index.md) for backend settings, [Metrics](../observability/metrics.md) for measurements, and [Tracing](../observability/tracing.md) for propagation and recorded data.

## Traffic mirroring

`server.RuntimeConfig.Mirroring` is a `session.Mirroring` value. `Policy` returns the application's current `session.MirrorPolicy`; `AcquireShadow` resolves the named shadow database and acquires a link for replay. Both callbacks are needed for useful replay.

| Policy field | Meaning |
| --- | --- |
| `Enabled` | Enables mirroring for matching sessions. |
| `SourceDatabase` | Must match the session's logical database name. |
| `ShadowDatabase` | Destination passed to `AcquireShadow`; captured when the session's worker starts. |
| `DisableAt` | Required expiry time. A zero or past value makes mirroring inapplicable. |
| `QueueSize` | Per-session capacity in bytes, including estimated message overhead and in-flight replay buffers. |

The server runtime creates a shared byte budget for its sessions. Its default computation uses 5% of the container memory hard limit, with a minimum and fallback of 64 MiB. Small control messages can exceed the budget temporarily so flush and release boundaries are preserved.

The `pg-proxy` binary does not support mirroring and fails at startup if the configuration has a `mirroring` section. See [Traffic mirroring](../../explanation/traffic-mirroring.md) for replay semantics and failure behavior.
