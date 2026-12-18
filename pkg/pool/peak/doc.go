// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

// Package peak counts the connections a pgx pool hands out and keeps the
// highest count seen over a trailing window.
//
// pgxpool.Stat reports how many connections are acquired at the moment it is
// read. A gauge sampled from it every few seconds, and then reduced to one
// value per flush interval by a metrics agent, misses bursts that start and
// end between samples. A Tracker sees every acquire and release, so the peak
// it reports covers those bursts.
//
// The peak is sure to cover every burst if [Window] is at least the interval
// over which the metrics pipeline keeps only the last value of the gauge, plus
// the interval between reads of the Tracker. A DogStatsD agent's 10-second
// flush with reads every 2 seconds meets this. A pipeline that keeps one value
// per longer interval, such as the default 60-second OpenTelemetry metric
// export, misses bursts that end more than [Window] before the last read in
// that interval. Queries that read the peak must also keep it: aggregate it
// with max, over time and across series. A query's default avg rollup, which
// a wide time range applies, averages a short burst away.
//
// Install a Tracker with [Tracker.Tracer] as the pool's
// pgx.ConnConfig.Tracer, and read it with [Tracker.Snapshot]. [FromPool] and
// [FromConfig] find the Tracker installed in a pool or its configuration.
//
// Only connections handed out by pgxpool.Pool.Acquire are counted.
// Connections the pool takes for its own housekeeping, such as
// pgxpool.Pool.AcquireAllIdle and pgx's background health check, are not.
// So the current count can be lower than pgxpool.Stat.AcquiredConns, which
// also counts those housekeeping holds and connections pgx pings before it
// hands them out. To size a pool for its callers, use Snapshot.Peak alone.
// Do not report the larger of Peak and AcquiredConns: AcquiredConns adds the
// housekeeping holds back at the moment it is read, and the result is neither
// measure.
//
// pgxpool.Conn.Hijack does not trace a release, so a hijacked connection
// stays counted, and a Snapshot's Current and Peak stay that much higher for
// as long as the Tracker is used. Do not hijack connections from a pool a
// Tracker counts.
//
// Export Snapshot.Current next to Snapshot.Peak, so a count that leaks this
// way shows up instead of looking like a sustained peak. Every connection a
// Tracker counts is one pgxpool counts as acquired, so a Current that stays
// above pgxpool.Stat.AcquiredConns, summed over the pools the Tracker counts,
// across several reads means the count leaked. A single read can show it
// briefly, because the two values are read at different moments.
package peak
