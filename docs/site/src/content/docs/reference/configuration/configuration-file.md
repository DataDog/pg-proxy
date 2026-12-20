---
# Unless explicitly stated otherwise all files in this repository are licensed
# under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/)
# Copyright 2026-Present Datadog, Inc.
title: "Configuration file"
description: "Every key the pg-proxy binary reads from its YAML or JSON configuration file, with defaults and validation rules."
---

The `pg-proxy` binary reads one configuration file, named with `-config`. The file extension selects the format: `.yaml` or `.yml` for YAML, `.json` for JSON. The binary reads the file once at startup; restart it to apply changes.

YAML keys use `snake_case`. JSON keys use `camelCase`; the JSON name is in each table. Unknown keys fail startup in both formats.

This page covers the binary. Applications that embed the Go library decode the same schema with `pkg/config`; see [Go library configuration](library.md).

## Minimal example

```yaml
databases:
  - name: primary
    host: 127.0.0.1
    port: 15432
    dbname: postgres
    username: postgres
    password: postgres
    sslmode: disable
clusters:
  local:
    primary: primary
logical_databases:
  local_db:
    cluster: local
```

This matches [Local development](../../how-to/local-development.md): PostgreSQL listens on `127.0.0.1:15432`, and the proxy uses its default address, `127.0.0.1:5432`. If your PostgreSQL server uses `127.0.0.1:5432`, set `proxy.listener_address` to a free port.

`databases`, `clusters`, and `logical_databases` are required and must not be empty. `proxy` is optional. `users` is allowed only with password authentication.

## How the sections connect

Clients connect to a **logical database** by name. Each logical database points to a **cluster**. Each cluster names one primary **database** and optional replica databases. Each database entry describes one PostgreSQL server and its backend connection pool.

Every database must be the primary or a replica of at least one cluster.

## `databases`

A list. Each entry opens one backend connection pool for each cluster that uses it.

| YAML key | JSON key | Default | Description |
| --- | --- | --- | --- |
| `name` | `name` | Required | Identifier that clusters refer to. Must be unique. |
| `host` | `host` | Required | PostgreSQL host name or IP address. |
| `port` | `port` | `5432` | PostgreSQL port, `1` to `65535`. |
| `dbname` | `dbName` | Required | Physical database name on the server. |
| `username` | `username` | Required | Backend role. In trust mode, clients must connect with this same user name. |
| `password` | `password` | None | Backend password. Set at most one of `password`, `password_file`, and `password_env`. |
| `password_file` | `passwordFile` | None | Read the backend password from this file at startup. See [credential references](client-authentication.md#credential-references). |
| `password_env` | `passwordEnv` | None | Read the backend password from this environment variable at startup. |
| `sslmode` | `sslMode` | pgx default (`prefer`) | Backend TLS mode, with the same values as libpq: `disable`, `allow`, `prefer`, `require`, `verify-ca`, `verify-full`. |
| `max_conns` | `maxConns` | pgx default: the greater of 4 and the number of CPUs | Maximum connections in this pool. |
| `min_conns` | `minConns` | `0` | Connections the pool keeps open. Must not exceed `max_conns`. |
| `min_idle_conns` | `minIdleConns` | `0` | Idle connections the pool keeps open. Must not exceed `max_conns`. |
| `max_conn_lifetime` | `maxConnLifetime` | pgx default (`1h`); `15m` for replicas | Close a backend connection after this age. |
| `max_conn_lifetime_jitter` | `maxConnLifetimeJitter` | `0`; `5m` for replicas that leave `max_conn_lifetime` unset | Random extra lifetime, so connections do not all close at once. |
| `connection_options` | `connectionOptions` | Inherit `PGOPTIONS` | Map of PostgreSQL settings sent as `-c key=value` in the startup `options` parameter, for example `statement_timeout: 30s`. An empty map clears `PGOPTIONS`. |
| `runtime_params` | `runtimeParams` | None | Map of startup parameters sent directly, for example `search_path`. |
| `application_name` | `applicationName` | None | Backend `application_name`. Clients cannot set it through the proxy. |
| `reset_mode` | `resetMode` | `always` | When the proxy resets a backend connection's session state as it returns to the pool: `always`, `audit`, `dynamic`, or `off`. Empty means `always`. See [Session reset modes](../../explanation/pooling.md#session-reset-modes). |
| `reset_audit_settings` | `resetAuditSettings` | None | List of custom settings, each named `prefix.name` (for example `app.tenant_id`), that `audit` mode checks on every audited release in addition to its built-in list. |
| `reset_audit_rate` | `resetAuditRate` | `0.1` | Share of the releases that `dynamic` would skip which `audit` mode checks, from `0` to `1`. Zero means the default, `0.1`. |

Negative pool values fail startup. An unknown `reset_mode`, a `reset_audit_settings` entry that is not of the form `prefix.name`, or a `reset_audit_rate` outside `0` to `1` also fails startup. The audit settings apply only with `reset_mode: audit`, but are validated in every mode.

**Durations.** In YAML, write durations as Go duration strings such as `15m` or `1h30m`. In JSON, `maxConnLifetime` and `maxConnLifetimeJitter` are integers in **nanoseconds**: `900000000000` is 15 minutes. A string such as `"15m"` fails startup in JSON.

**PostgreSQL environment variables.** Backend connections are made with pgx, which reads libpq environment variables such as `PGSSLROOTCERT`, `PGSSLMODE`, and `PGOPTIONS` for settings the file does not set. For example, there is no file key for a backend CA certificate; set `PGSSLROOTCERT` for a private CA with `sslmode: verify-full`.

**Not supported by the binary.** `postgres_host`, `route_through_envoy`, and `load_balanced_servers` are database-discovery settings for embedding applications. The binary fails at startup if they are set.

## `clusters`

A map from cluster name to cluster.

| YAML key | JSON key | Default | Description |
| --- | --- | --- | --- |
| `primary` | `primary` | Required | Name of the primary database entry. |
| `replicas` | `replicas` | None | Names of replica database entries. Each must be a configured database, listed once, and different from `primary`. See [Read routing](../../explanation/read-routing.md). |

Each cluster opens its own pool for each database it uses. A database that two clusters share can use up to `max_conns` connections in each cluster's pool.

## `logical_databases`

A map from the name clients connect to, to its routing.

| YAML key | JSON key | Default | Description |
| --- | --- | --- | --- |
| `cluster` | `cluster` | Required | Cluster that serves this logical database. |
| `read_clusters` | `readClusters` | None | Map from cluster name to `{weight: N}`. `weight` is `0` to `255` and defaults to `1`. Any entry, including weight `0`, turns on read routing. See [Read routing](../../explanation/read-routing.md). |

## `proxy`

| YAML key | JSON key | Default | Description |
| --- | --- | --- | --- |
| `listener_address` | `listenerAddress` | `127.0.0.1:5432` | IP address and port to listen on. Without password authentication, only loopback addresses are accepted. Host names are always rejected. |
| `password_auth_enabled` | `passwordAuthEnabled` | `false` | Turn on password/SCRAM authentication for the users in `users`. Requires `tls_required: true` and a certificate and key. See [Client authentication](client-authentication.md). |
| `tls_cert_file` | `tlsCertFile` | None | PEM server certificate for client TLS. Set together with `tls_key_file`. See [Client TLS](client-tls.md). |
| `tls_key_file` | `tlsKeyFile` | None | Unencrypted PEM private key for `tls_cert_file`. |
| `tls_required` | `tlsRequired` | `false` | Reject client startup without TLS. Requires `tls_cert_file` and `tls_key_file`. |
| `max_sessions` | `maxSessions` | `100000` | Maximum client sessions for the whole process. Zero uses the default. |
| `default_max_user_sessions` | `defaultMaxUserSessions` | `10000` | Maximum client sessions for each client user. Zero uses the default. |
| `shutdown_grace_period` | `shutdownGracePeriod` | `30s` | Time allowed for sessions and pools to close after `SIGINT` or `SIGTERM`. A positive Go duration string in both YAML and JSON. See [Graceful shutdown](../../explanation/graceful-shutdown.md). |
| `postgres_msg_buffer_size` | `postgresMsgBufferSize` | `10240` | Bytes of PostgreSQL replies the proxy buffers before it flushes them to the client. |
| `client_disconnect_timer` | `clientDisconnectTimer` | `false` | How each session checks for a client that disconnects during a backend checkout. `false` starts a goroutine and a ticker for each checkout. `true` keeps one timer for the session and arms it for each checkout. Both check every 100 ms and act the same way on a disconnect. |
| `reply_buffer_pool` | `replyBufferPool` | `false` | `true` lets a reply of 512 bytes or more continue in a buffer from a pool that all sessions share, so that replies of many rows do not allocate a new buffer each time. `false` keeps one buffer of at most 1 KiB for each session, and a larger reply grows its own buffer. |
| `listen_notify_enabled` | `listenNotifyEnabled` | `true` | Enable multiplexed `LISTEN`/`UNLISTEN` support using at most one dedicated primary connection per cluster. Setting this to `false` disables it: `LISTEN` returns PostgreSQL error `0A000` (`feature_not_supported`) instead of passing through to a pooled backend, while `UNLISTEN` and `UNLISTEN *` succeed locally as no-ops. |
| `max_channels_per_db` | `maxChannelsPerDB` | `1000` | Maximum distinct `LISTEN` channels per cluster and per proxy replica, shared by every logical database mapped to that cluster. Zero uses the default. |
| `max_subscriptions_per_session` | `maxSubscriptionsPerSession` | `100` | Maximum active `LISTEN` channels per client session. Zero uses the default. |
| `subscriber_queue_max_bytes` | `subscriberQueueMaxBytes` | `4194304` (4 MiB) | Maximum buffered notification bytes per subscribed session before the slow subscriber is evicted with `FATAL 57P01`. Zero uses the default. |
| `subscriber_max_lag` | `subscriberMaxLag` | `30s` | Maximum age of the oldest unread notification in a subscriber's queue (including time while delivery is paused during a long statement or open transaction) before the subscriber is evicted with `FATAL 57P01`. A positive Go duration string in both YAML and JSON. Empty uses the default. |
| `listen_notify_max_queue_bytes` | `listenNotifyMaxQueueBytes` | `268435456` (256 MiB) | Proxy-wide maximum buffered notification bytes across all subscribed sessions and clusters before subscriber eviction with `FATAL 57P01`. Zero uses the default. |
| `jwt_auth_enabled` | `jwtAuthEnabled` | `false` | Not supported by the binary; `true` fails startup. |

Negative session or numeric `LISTEN`/`NOTIFY` limits fail startup, as do zero, negative, or invalid durations for `shutdown_grace_period` or `subscriber_max_lag`. Session limits are separate from backend pool sizes; see [Set connection and session limits](../../how-to/set-pool-limits.md).

**`LISTEN` / `NOTIFY` scope and burst sizing.** `max_channels_per_db` and the dedicated broker connection are **per cluster and per proxy replica**, shared by every logical database mapped to that cluster (the broker connection sits outside `databases[].max_conns`). Subscriber queues grow dynamically and allocate zero entries while idle, accounting for 48 bytes of overhead plus the channel and payload lengths per queued notification:

- Size `subscriber_queue_max_bytes` above the largest single-session notification burst you expect—including notifications queued during a large transaction commit or while a listener holds an explicit transaction open.
- Size `subscriber_max_lag` above the longest normal interval before a listening session returns to idle and drains its queue. Lag includes time while delivery is paused during a long statement or open transaction, so even a single notification arriving during one evicts the session with `FATAL 57P01` (and fails the running statement) once its age exceeds `subscriber_max_lag`. Keep it low enough to evict stalled readers, or keep `LISTEN` on dedicated connections.
- Size `listen_notify_max_queue_bytes` within your proxy memory budget to cover concurrent fan-out bursts across all listening sessions and clusters (roughly expected burst bytes per session multiplied by concurrent listeners). Watch `datadog.pg_proxy.listen_notify.subscriber_queue_high_water_bytes` and `queue_bytes` in [Metrics](../observability/metrics.md#multiplexed-listen-and-notify) to tune these limits.

Because `listen_notify_max_queue_bytes` is a shared proxy-wide counter, reaching it evicts whichever subscriber receives the next notification that fails to reserve space. This can disconnect a fast, healthy listener if a few paused or slow sessions are holding most of the budget (for example, 64 sessions at the default 4 MiB `subscriber_queue_max_bytes` cap fill the 256 MiB global cap). Size `listen_notify_max_queue_bytes` above `expected slow/paused listeners * subscriber_queue_max_bytes`, or keep `LISTEN` on dedicated connections.

## `users`

Client users for password authentication. Allowed only when `proxy.password_auth_enabled` is `true`.

| YAML key | JSON key | Default | Description |
| --- | --- | --- | --- |
| `static_credentials.username` | `staticCredentials.username` | Required | Client user name, up to 256 bytes. Must be unique. Matched exactly, including case. |
| `static_credentials.password` | `staticCredentials.password` | None | Client password. The binary converts it to a SCRAM verifier at startup. |
| `static_credentials.password_file` | `staticCredentials.passwordFile` | None | Read the client password from a file. |
| `static_credentials.password_env` | `staticCredentials.passwordEnv` | None | Read the client password from an environment variable. |
| `static_credentials.scram_sha_256` | `staticCredentials.scramSHA256` | None | Stored SCRAM-SHA-256 verifier. See [Credentials](client-authentication.md#credentials). |
| `static_credentials.scram_sha_256_file` | `staticCredentials.scramSHA256File` | None | Read the verifier from a file. |
| `static_credentials.scram_sha_256_env` | `staticCredentials.scramSHA256Env` | None | Read the verifier from an environment variable. |
| `databases` | `databases` | None | Logical databases this user may connect to. Each must be a configured logical database. A user with no databases cannot connect. |
| `max_sessions` | `maxSessions` | `proxy.default_max_user_sessions` | Session cap for this user across all its logical databases. |

Set exactly one password or verifier source for each user. `email`, `group`, and `pg_roles` are not supported by the binary and fail startup.

## `mirroring`

Traffic mirroring is available only to applications that embed the library. The binary fails at startup if the file has a `mirroring` section. See [Traffic mirroring](../../explanation/traffic-mirroring.md).
