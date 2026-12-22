---
# Unless explicitly stated otherwise all files in this repository are licensed
# under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/)
# Copyright 2026-Present Datadog, Inc.
title: "Limitations"
description: "Transaction-pooling constraints and current implementation limits of PG Proxy."
---

Some constraints come from transaction pooling; others belong to PG Proxy's current implementation. Each section explains which applies. Check them alongside [Features](../features.md) when deciding whether the proxy fits your application.

## Transaction-pooling constraints

Transaction pooling shares PostgreSQL connections between clients. Session state does not follow a client between transactions, and long or idle transactions hold connections that other clients need. These constraints are shared with other transaction poolers.

PG Proxy also has specific boundaries around prepared statements and connection cleanup. See [Transaction-pooling compatibility](compatibility.md) for supported SQL patterns, client options, and the state that can remain on a reused connection.

## The `dynamic` reset mode can leak session state

With `reset_mode: dynamic`, the proxy skips the release reset when the checkout's SQL shows no sign of changing session state. A function or trigger can still change a setting, or the role, without the client's SQL naming it. Unless PostgreSQL reports that setting with `ParameterStatus`, the change survives the skipped reset and reaches the next client of the connection. `off` never resets, so every change reaches the next client, apart from a role that application-supplied role management resets. The default, `always`, has neither gap. Run `audit` first to see which settings `dynamic` would leak on your traffic. See [Reset modes](compatibility.md#reset-modes).

## Traces can contain sensitive data

When tracing is enabled, both Datadog and OpenTelemetry spans can contain raw SQL and error messages. The `pg-proxy` binary omits bind parameter values by default; `-trace-parameters=true` enables capture as `db.parameters.N` tags on sampled traces. Disabling capture does not remove SQL literals from `db.statement` or redact error messages. PG Proxy does not provide general telemetry redaction. See [Telemetry configuration](observability/index.md) for binary and library options.

## Client messages have no configured size limit

After authentication, PG Proxy does not limit the body size of client messages. (During authentication, the `pg-proxy` binary limits messages to 16 KiB; see [fixed limits](configuration/timeouts.md#fixed-limits-in-the-binary).) The protocol reader buffers the declared body before decoding it, so a sufficiently large message can exhaust proxy memory and interrupt other clients. The message-buffer setting controls flushing replies to clients; it does not limit incoming messages.

The `datadog.pg_proxy.client_messages.body_length_bytes` metric estimates size from decoded fields after a successful read. Some message decoders accept trailing padding without retaining it in those fields, so the metric can underreport the body that was buffered. It cannot enforce a memory limit or report a message that exhausts memory before decoding finishes. See [Metrics](observability/metrics.md) and [Go library configuration](configuration/library.md).

## Read consistency with replica routing

This applies when reads are routed to PostgreSQL replicas. With asynchronous replication, a replica can briefly lag behind the primary, so a read immediately after a write may not see that write. Traffic sent only to the PostgreSQL primary is unaffected by replica lag.

The scope includes routing enabled by the client's `pg_proxy.dynamic_routing` option and routing enabled by configured `read_clusters`. It depends on whether the chosen destination is a replica, not just whether the client supplied the option. PG Proxy does not currently pin later transactions to the primary after a write. Reads that need to observe that write should use a destination configured to use the primary.

SQL classification guides routing; it does not enforce database permissions or read-only access. Once a transaction has acquired a backend connection, its statements stay on that connection.

See [Read routing](../explanation/read-routing.md) for the selection rules and fallback behavior.

## Configuration changes and pool replacement

The `pg-proxy` binary does not reload configuration. It reads its configuration file, credential files, and certificates once at startup. To apply changes, stop it with `SIGTERM` and start it again. Sessions drain at transaction boundaries for up to `proxy.shutdown_grace_period`; see [Graceful shutdown](../explanation/graceful-shutdown.md). The proxy refuses new connections while it restarts; see [Run in production](../how-to/run-in-production.md#7-restart-and-roll-out-changes) for restarting without downtime. The binary does not handle `SIGHUP`: unlike [PgBouncer](https://www.pgbouncer.org/usage.html#signals), `SIGHUP` does not reload the configuration. It kills the process at once without draining sessions, unless `SIGHUP` was already ignored at launch, for example under `nohup`.

The rest of this section applies to applications that embed the library and refresh configuration with `pkg/warden`. When the configuration reconciler detects a changed cluster definition or a changed database used by that cluster, it recreates the cluster's backend and closes the previous one. This can replace an entire pool even when only one backend setting changed. Existing sessions that use the cluster, as their main cluster or a read cluster, check out their next backend connection from the replacement. A connection a session already holds stays on the previous backend until the session releases it. If the replacement is still being created in the background, checkouts on that cluster fail until it is ready: a client that sends a query needing a backend connection receives a `FATAL` error with SQLSTATE `08006` and is disconnected, and can reconnect once the replacement is ready. When the client enabled `pg_proxy.query_load_shedding`, a query waiting for admission when the backend is replaced is admitted again by the replacement's load shedder.

The replacement is not warmed to its configured capacity before taking traffic. A successful connection check does not mean all pool connections are ready, so the first requests after a change may spend extra time opening connections. The reconciler also does not guarantee that the old backend remains available if replacement creation fails.

Changing a logical database's main `cluster` has a separate effect: existing sessions are remapped, and a session holding a backend connection can have its active transaction aborted. Changing only the `read_clusters` mapping or weights affects future acquisitions without moving an active transaction. Replacing the underlying backend pools is still subject to the behavior above.

Plan main-cluster switches around a pause in application traffic and completion of active transactions. Watch connection errors and acquisition latency after configuration changes. See the [configuration schema](https://github.com/DataDog/pg-proxy/blob/main/pkg/config/README.md) and [Read routing](../explanation/read-routing.md).

## Mirroring can lose replay traffic

Traffic mirroring can drop copies when queues are full, replay fails, or sessions close. Shadow replies are discarded, with no built-in comparison of source and shadow results. Copying and replay also consume resources, so mirroring does not guarantee unchanged latency or synchronized databases. See [Traffic mirroring](../explanation/traffic-mirroring.md).

## SCRAM channel binding is not implemented

PG Proxy's built-in SCRAM helper offers `SCRAM-SHA-256`, but not `SCRAM-SHA-256-PLUS`. Clients that require channel binding cannot authenticate through this helper. TLS connections are supported separately. See [Authentication and TLS](../explanation/authentication.md) for how these pieces fit together.

## Multiplexed `LISTEN` and `NOTIFY` boundaries

PG Proxy multiplexes direct `LISTEN <channel>`, `UNLISTEN <channel>`, and `UNLISTEN *` statements (in both the simple and extended query protocols) over at most one dedicated primary connection per cluster. A few constraints apply:

- **Failover and split-brain.** If the broker's dedicated primary connection drops, times out on a heartbeat, or detects demotion (`pg_is_in_recovery()`), PG Proxy disconnects all currently subscribed client sessions with `FATAL 57P01` so clients reconnect and run a catch-up query rather than silently missing notifications after the drop. During a split-brain where an old primary is isolated from the cluster and continues accepting `NOTIFY` before being demoted, notification loss matches plain PostgreSQL.
- **Process ID filtering.** Filtering self-sent notifications with `n.PID == conn.PID()` does not work through PG Proxy: notifications carry the PostgreSQL PID of the pooled backend connection that executed `NOTIFY`, whereas client connections receive proxy-assigned PIDs starting at `0x40000000` (above Linux's maximum PID, so proxy client PIDs never falsely collide with real Linux PostgreSQL PIDs). Include a sender identifier in the payload if your application needs to ignore self-sent notifications.
- **Delivery timing, long statements, and long transactions.** Notifications are deferred while a backend link or explicit transaction is active and delivered between transactions, filtered against the session's current subscriptions (so notifications for an unlistened channel are skipped after `UNLISTEN`). A session listening on a channel is disconnected with `FATAL 57P01` if even a single notification arrives on that channel while the session runs a statement or holds a transaction open longer than `proxy.subscriber_max_lag`, and the running statement fails. Sessions not listening on that channel are unaffected. Raise `proxy.subscriber_max_lag`, or use a dedicated connection for `LISTEN`, if listening sessions also run long statements or transactions. Queued notifications are also bounded by `proxy.subscriber_queue_max_bytes` per session and `proxy.listen_notify_max_queue_bytes` across the proxy: exceeding `proxy.subscriber_queue_max_bytes` evicts that session with `FATAL 57P01` without blocking healthy subscribers, whereas when `proxy.listen_notify_max_queue_bytes` is exhausted, the next subscriber whose enqueue exceeds the shared budget is evicted with `FATAL 57P01` (which can be a healthy listener if a few paused or slow sessions hold most of the budget).
- **Per-cluster scope.** `proxy.max_channels_per_db` and the dedicated broker connection are per cluster and per proxy replica, shared across every logical database mapped to that cluster.
- **Indirect `LISTEN` is not multiplexed.** A `LISTEN` executed inside a PL/pgSQL function, trigger, or `DO` block runs on a pooled backend connection. If that backend later emits an unexpected `NotificationResponse`, PG Proxy drops it and closes that backend connection on release instead of returning it to the pool.
- **`pg_listening_channels()` reflects pooled backends.** Querying `pg_listening_channels()` runs on a pooled backend connection and does not list channels registered on the proxy's broker.
- **Multi-statement mixing.** Queries that mix `LISTEN`/`UNLISTEN` with other SQL statements in a single simple-query string—including mixed driver reset batches such as `asyncpg`'s `SELECT pg_advisory_unlock_all(); CLOSE ALL; UNLISTEN *; RESET ALL;`—are not intercepted by the broker (whereas standalone `UNLISTEN *` and `DISCARD ALL` do clear broker subscriptions). Send `LISTEN`/`UNLISTEN` statements separately or in a multi-statement batch containing only `LISTEN`/`UNLISTEN` commands.
- **Subtransactions (`SAVEPOINT`).** Staged `LISTEN`/`UNLISTEN` statements are tracked per top-level transaction (`COMMIT`/`ROLLBACK`), not per `SAVEPOINT`. `ROLLBACK TO SAVEPOINT` discards all staged `LISTEN`/`UNLISTEN` commands in the current transaction rather than rolling back only to the savepoint.
