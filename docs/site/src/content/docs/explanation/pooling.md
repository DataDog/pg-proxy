---
# Unless explicitly stated otherwise all files in this repository are licensed
# under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/)
# Copyright 2026-Present Datadog, Inc.
title: "Transaction pooling"
description: "Understand the packages behind shared PostgreSQL connections."
---

PG Proxy provides transaction-level connection pooling. Client sessions can share backend connections across transactions instead of holding one backend connection for their entire lifetime.

## The pieces involved

| Package | Responsibility |
| --- | --- |
| `pkg/pool` | Backend pool lifecycle, instance selection, and health state |
| `pkg/backend` | Connection checkout and session-link construction |
| `pkg/link` | Session-to-Postgres link and connection release |
| `pkg/prepared` | Prepared-statement name mapping for transaction pooling |
| `pkg/listennotify` | Multiplexed `LISTEN`/`UNLISTEN` broker per cluster |
| `pkg/session` | Client session protocol and lifecycle |

## Sessions and connections are different limits

In the `pg-proxy` configuration file, `databases[].max_conns` controls a backend pool; client-session admission uses `proxy.max_sessions` (default `100000`), `proxy.default_max_user_sessions` (default `10000`), and optional `users[].max_sessions` overrides. The `users` section requires `proxy.password_auth_enabled: true`. Applications embedding the library supply their own session admission policy, such as the global and per-service caps in `pkg/limiter`.

A client session can stay open without holding a backend connection. Conversely, a client idle inside an unfinished transaction still occupies its backend connection. Many open client sessions therefore do not necessarily mean many active database connections.

## Why transactions matter

A client session can remain open longer than a transaction. Transaction pooling makes those lifetimes separate: the proxy can reuse backend connections across transactions while keeping the client session alive.

An unfinished transaction also matters during shutdown because it can prevent a session and its backend connection from closing within `proxy.shutdown_grace_period`.

## Synchronous standby read pools

For library integrations that enable `PGKPoolConfig.SyncStandby`, parser-confirmed read-only queries use the eligible synchronous standby even while the primary is healthy. This classification is independent of dynamic routing and runs before acquiring a new link. Writes, unclassified SQL, and ordinary read-write transactions use the primary. Already-held links remain pinned through their normal transaction boundary. If no standby qualifies, the read uses the primary path.

Selection requires a single named synchronous standby, complete SQL metadata, `remote_apply` on both instances, and standby replay at or beyond the sampled primary flush position. The primary baseline refreshes while a unique leader is healthy and is retained through an outage. These sampled checks do not prove current membership or consistency through every failover race.

Primary recovery keeps eligible reads on the standby. When the standby promotes, new checkouts use the current primary until another standby qualifies. Recovery and promotion keep the dedicated standby pool open, and existing links finish their transactions normally. Idle and lifetime limits continue to age out retained connections. The regular primary pool and the dedicated standby pool remain separate. A different selected standby replaces the retained pool; an explicit pool reset or backend shutdown closes it.

Continuous standby reads compete with WAL replay for resources and can encounter replay conflicts. With `remote_apply`, slower replay can also delay write acknowledgements on the primary. This option uses the embedding application's pool limits; it adds no separate read-concurrency cap or timeout and does not change PostgreSQL's replay-conflict settings.

## Session state belongs to the backend

When a backend connection goes back to the pool, the proxy can reset it with `RESET SESSION AUTHORIZATION; RESET ROLE; RESET ALL`, so settings from one client do not leak to the next. By default it does so on every release; [session reset modes](#session-reset-modes) can skip it. If the reset fails or takes longer than 5 seconds, the proxy closes that connection instead of reusing it. A connection released in the middle of a protocol exchange, such as an unfinished `COPY`, is also closed.

A later transaction may acquire another connection. Use transaction-scoped settings such as `SET LOCAL`, and avoid relying on temporary tables or session-level locks across transactions. [Transaction-pooling compatibility](../reference/compatibility.md) describes these boundaries.

[Prepared statements](prepared-statements.md) receive special handling: the proxy tracks client statement names and prepares statements on newly selected backend connections as needed.

## Session reset modes

A connection returns to the pool after every transaction and every autocommit statement, and the reset is one more query to PostgreSQL each time, even after a checkout that changed no session state. `databases[].reset_mode` chooses, for each database's pools, when the proxy sends the reset:

| Mode | On release |
| --- | --- |
| `always` | Sends the reset every time. This is the default. |
| `dynamic` | Sends the reset only when the checkout may have changed session state, and skips it otherwise. |
| `audit` | Sends the reset every time, so clients see no difference from `always`. On a sample of the releases that `dynamic` would skip, it also checks which settings the checkout left changed, and reports each one as a setting `dynamic` would have leaked. |
| `off` | Never sends the reset. A client's `SET` carries over to the next client of the connection. |

`dynamic` marks a checkout as one that may have changed session state when:

- The client's SQL may change a setting, the role, or a held cursor. The proxy scans the text of each simple query, and of each prepared statement a `Bind` runs, for statements such as `SET` (but not `SET LOCAL`), `DO`, `CALL`, `DECLARE`, and `EXECUTE`, and for names such as `set_config` and `pg_settings`. `RESET` and `DISCARD` do not count. Text the scanner cannot read to its end counts as a change.
- A `Bind` runs a statement that the proxy cannot match to its `Parse`.
- PostgreSQL sends a `ParameterStatus` message, which reports a change to a setting such as `TimeZone`, even one made inside a function.

The scan errs toward resetting: a false alarm costs one reset, while a missed change leaks a setting to the next client. It cannot see changes that functions or triggers make without the client's SQL naming them, so `dynamic` suits databases where clients change session state only in their own SQL. [Transaction-pooling compatibility](../reference/compatibility.md#reset-modes) lists what `dynamic` can miss. To measure it on your own traffic first, run `audit` and watch the [reset metrics](../reference/observability/metrics.md#pool-waits-and-connection-reuse).

## Multiplexed `LISTEN` and `NOTIFY`

In plain transaction pooling, a `LISTEN` statement would attach to whichever pooled backend connection happened to serve that request, breaking notifications for the listener and leaking `NotificationResponse` messages onto later clients.

PG Proxy solves this with `pkg/listennotify`: each cluster backend owns a lazy, ref-counted broker that opens **at most one dedicated primary PostgreSQL connection** outside the transaction pool (so it never consumes a `databases[].max_conns` slot and never runs `RESET ALL`).

- **Lazy lifecycle:** No broker connection is dialed until a client issues `LISTEN`. When all subscriptions drop to zero or the backend closes, the broker closes its connection.
- **Ref-counted channel fan-out:** The broker tracks subscribed sessions per PostgreSQL-normalized channel name (unquoted ASCII-lowercased, quoted case-preserving, truncated to 63 bytes). It executes `LISTEN` on the broker connection on the `0 -> 1` transition before replying to the client, and `UNLISTEN` on the `1 -> 0` transition. Incoming `NotificationResponse` frames are fanned out in memory to each subscribed session's queue.
- **Dynamic byte-capped and lag-bounded queues:** Each subscriber queue grows dynamically on demand and holds zero buffered entries when idle, so bursts are absorbed without dropping fast listeners while idle subscribers consume no queue memory. Buffering is bounded per subscriber by `proxy.subscriber_queue_max_bytes` (default 4 MiB) and `proxy.subscriber_max_lag` (default `30s`), and across the entire proxy by a shared global queue byte budget (`proxy.listen_notify_max_queue_bytes`, default 256 MiB).
- **Autocommit, transactional semantics, and deferred delivery:** Idle `LISTEN`/`UNLISTEN` commands require zero pooled backend checkouts. Inside an explicit transaction, `LISTEN`/`UNLISTEN` statements are staged on the session and applied to the broker only when `COMMIT` succeeds (or discarded on `ROLLBACK` or transaction error). While a backend link or explicit transaction is active, outgoing notifications are deferred and delivered once the session returns to idle between transactions; notifications for channels the session has since unlistened are filtered out before flushing. `NOTIFY` and `pg_notify()` remain normal transactional SQL, so notifications propagate across all PG Proxy replicas via PostgreSQL.
- **Failure handling, split-brain, and drain:** A slow subscriber whose queue exceeds its byte cap, the global byte budget, or `subscriber_max_lag` is evicted with `FATAL 57P01` without blocking healthy subscribers (a socket write error closes the connection directly). The broker keeps TCP keepalives enabled and periodically probes its primary connection with `SELECT pg_is_in_recovery()` so a silent network blackhole or a demoted standby is detected within seconds. If the broker's primary connection drops, times out, or enters recovery, all subscribed sessions are disconnected with `FATAL 57P01` so clients reconnect and resync; during a split-brain where an isolated old primary continues accepting `NOTIFY` before demotion, notification loss matches plain PostgreSQL. Because idle listening sessions hold no pooled backend link, `SIGTERM` drains them immediately with `FATAL 57P01` so clients reconnect to sibling replicas.

## Related documentation

- [Set connection and session limits](../how-to/set-pool-limits.md) for the practical steps.
- [Configuration file](../reference/configuration/configuration-file.md) for defaults and shutdown behavior.
