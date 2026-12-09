<!--
Unless explicitly stated otherwise all files in this repository are licensed
under the Apache-2.0 License.
This product includes software developed at Datadog (https://www.datadoghq.com/)
Copyright 2026-Present Datadog, Inc.
-->

# Agent instructions

Read [CONTRIBUTING.md](CONTRIBUTING.md) before making changes. Directories may
add their own `AGENTS.md`; follow it in addition to this file.

## Keep the Datadog docs page in sync

The public Datadog documentation has a guide to setting up and configuring the
`pg-proxy` binary. It summarizes this repository, so it goes stale when this
repository changes. Its source is
`hugo/content/en/database_monitoring/guide/pg_proxy.md` in the public
[DataDog/documentation](https://github.com/DataDog/documentation) repository.

The guide copies or links to these sources:

| Guide section | Source in this repository |
| --- | --- |
| Requirements, supported PostgreSQL versions and clients | `go.mod`, `.github/workflows/`, `docs/site/src/content/docs/reference/requirements.md` |
| Local setup | `docs/site/src/content/docs/how-to/local-development.md` |
| Configuration keys, defaults, and validation | `cmd/pg-proxy/`, `docs/site/src/content/docs/reference/configuration/configuration-file.md` |
| Client TLS and authentication | `docs/site/src/content/docs/reference/configuration/client-tls.md`, `client-authentication.md`, `pkg/scram/` |
| Command-line flags, environment variables, signals, exit status | `cmd/pg-proxy/`, `docs/site/src/content/docs/reference/configuration/command-line.md` |
| Run in production, pool sizing, health checks, restarts | `docs/site/src/content/docs/how-to/run-in-production.md`, `how-to/set-pool-limits.md` |
| Metric names | `docs/site/src/content/docs/reference/observability/metrics.md` |
| Linked files | `examples/password-auth.yaml`, `examples/password-auth.json`, `docs/site/src/content/docs/index.md`, `reference/configuration/library.md`, `reference/compatibility.md`, `reference/limitations.md` |

When a change alters what one of these sources tells a user, such as a
configuration key, a default, a flag, an environment variable, a metric name, a
supported version, or startup or shutdown behavior, or when it moves or renames
a linked file:

1. Update the docs in this repository first. They are the source of truth.
2. Read the guide's current source and find the sections the change affects.
3. Tell the user which sections need an update, and add a `Datadog docs`
   note to the pull request description that names them. Do not open a pull
   request in DataDog/documentation unless the user asks.

Internal refactors, tests, and changes that do not reach users need no note.

## This repository is public

Treat everything you write here as published. That includes code, comments,
tests, fixtures, documentation, commit messages, branch names, pull request
titles and descriptions, and review comments.

Do not disclose Datadog's internal infrastructure or systems. Never include:

- Internal service, cluster, database, schema, namespace, or host names.
- Internal datacenters, regions, environments, or Datadog organizations.
- Internal URLs, IP addresses, dashboards, monitors, notebooks, or traces.
- Internal repositories, file paths, packages, or deployment and CI tooling.
- Links to Jira or Linear tickets, Slack, Confluence, incidents, or internal
  documents.
- Production configuration values, capacity figures, or traffic volumes.
- SQL statements or query parameter values taken from internal systems, such
  as production queries, slow-query logs, or captured traffic.
- Customer names, organization IDs, or data.

These are allowed:

- Public Datadog products and documentation, such as the Datadog Agent,
  Database Monitoring, and `docs.datadoghq.com`.
- The GitHub team handles already in `.github/CODEOWNERS`.
- Jira or Linear ticket IDs, such as `PROJ-123`, without a URL.

Use neutral substitutes:

- Hosts and databases: `localhost`, `db.example.com`, `app_db`.
- SQL: minimal synthetic queries against example tables, such as
  `SELECT id, name FROM users WHERE id = $1`, with made-up parameter values.
- Scale: "a deployment with thousands of client connections", not a cluster name
  or a production figure.
- Performance claims: numbers from benchmarks or tests in this repository, or
  from runs that follow the method on the Benchmarks page
  (`docs/site/src/content/docs/explanation/benchmarks.md`).

Internal context, such as an incident, a ticket, or a production trace, may
inform a change. Describe the behavior it revealed in general terms. Do not copy
its identifiers, other than a ticket ID, or excerpts into the repository or a
pull request.

If a change cannot be explained without internal details, stop and ask the user.

Before you commit or open a pull request, check the diff, the commit message,
and the pull request description against this list.
