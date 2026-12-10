---
# Unless explicitly stated otherwise all files in this repository are licensed
# under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/)
# Copyright 2026-Present Datadog, Inc.
title: "Requirements and tested versions"
description: "What you need to build and run pg-proxy, and which PostgreSQL versions are tested."
---

## Build

| Requirement | Version |
| --- | --- |
| Go | 1.26 or newer. CI builds with the minimum version in `go.mod` and the latest stable release. |
| C compiler, CGO enabled | Any compiler Go supports, such as GCC or Clang. The SQL parser uses `libpg_query` through cgo, so `CGO_ENABLED=0` builds fail. |

Release binaries for Linux need neither: releases after v0.1.0 attach statically linked binaries for x86-64 and arm64. See [Get the binary](../how-to/run-in-production.md#1-get-the-binary). There are no container images yet. To build from source:

```sh
go build -o bin/pg-proxy ./cmd/pg-proxy
```

## Operating system

CI builds and tests on Linux (Ubuntu 24.04, x86-64). Each release's binaries are smoke-tested on Linux x86-64 and arm64. The binary also builds and runs on macOS and other Unix systems. One feature is Linux-only: detecting a client that disconnects while it waits for a backend connection. On other systems, the proxy notices the disconnect only when it next writes to the client.

## PostgreSQL

| PostgreSQL | Status |
| --- | --- |
| 14, 18 | The integration and PostgreSQL regression suites run in CI on every change. |
| 15, 16, 17 | The PostgreSQL regression suite runs in CI on every change. The full integration suite passes, but CI does not run it on these versions. |
| 13 and older | Not tested. |

PG Proxy speaks PostgreSQL wire protocol version 3.0, which every supported PostgreSQL version uses. Features that depend on session state have limits under transaction pooling; see [Transaction-pooling compatibility](compatibility.md).

The integration suite runs against PostgreSQL 14 by default. To run it against another version that CI tests, set `PG_PROXY_TEST_POSTGRES_MAJOR`. It selects that version's image, pinned by digest in [internal/itest/images.go](https://github.com/DataDog/pg-proxy/blob/main/internal/itest/images.go):

```sh
PG_PROXY_TEST_POSTGRES_MAJOR=18 go test -tags=integration -count=1 ./...
```

To run it against any other image, set `PG_PROXY_TEST_POSTGRES_IMAGE`. It takes precedence over `PG_PROXY_TEST_POSTGRES_MAJOR`:

```sh
PG_PROXY_TEST_POSTGRES_IMAGE=postgres:17-bookworm go test -tags=integration -count=1 ./...
```

## Clients

Any PostgreSQL driver that uses protocol version 3.0 can connect, including libpq-based clients such as `psql`, pgx, JDBC, and node-postgres.

| Client feature | Support |
| --- | --- |
| TLS (`sslmode`) | Supported. See [Client TLS](configuration/client-tls.md). |
| SCRAM-SHA-256 password authentication | Supported with `proxy.password_auth_enabled`, which also requires client TLS. See [Client authentication](configuration/client-authentication.md). |
| SCRAM-SHA-256-PLUS (channel binding) | Not supported. Clients that require it (`channel_binding=require`) cannot connect. |
| MD5, GSSAPI, SSPI, client certificates | Not supported. |
| Protocol-level prepared statements, named and unnamed | Supported across backend connections. See [Prepared statements](../explanation/prepared-statements.md). |
| SQL `PREPARE` and `EXECUTE` | Not kept across transactions. See [Transaction-pooling compatibility](compatibility.md). |
| Query cancellation | Supported when the cancel request reaches the proxy instance that holds the session. See [Run in production](../how-to/run-in-production.md#7-restart-and-roll-out-changes). |
