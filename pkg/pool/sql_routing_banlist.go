// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	SQLRoutingBanReasonPostgresShutdown   = "postgres_shutdown"
	SQLRoutingUnbanReasonConclusiveResult = "conclusive_result"
	SQLRoutingUnbanReasonDNSRemoved       = "dns_removed"
)

// SQLRoutingBanChange reports one IP entering or leaving the SQL routing banlist.
type SQLRoutingBanChange struct {
	IP     string
	Banned bool // New state: true on entry, false on recovery or candidate removal.
	Reason string
}

type sqlRoutingBan struct {
	bannedAt   time.Time
	unbannedAt time.Time
}

// sqlRoutingBanlist keeps active bans and one recovery boundary per retained IP.
// The owner serializes updates; removed candidates retain no history.
type sqlRoutingBanlist map[string]sqlRoutingBan

func (b sqlRoutingBanlist) isBanned(ip string) bool { return !b[ip].bannedAt.IsZero() }

func (b sqlRoutingBanlist) bannedSnapshot() map[string]time.Time {
	var active map[string]time.Time
	for ip, entry := range b {
		if !entry.bannedAt.IsZero() {
			if active == nil {
				active = make(map[string]time.Time)
			}
			active[ip] = entry.bannedAt
		}
	}
	return active
}

func (b sqlRoutingBanlist) update(
	candidateIPs []string,
	outcome SQLHealthCheckOutcome,
	fresh SQLHealthResultsSnapshot,
) []SQLRoutingBanChange {
	candidates := make(map[string]struct{}, len(candidateIPs))
	for _, ip := range candidateIPs {
		candidates[ip] = struct{}{}
	}
	successfulResults := make(map[string]struct{})
	shutdownResults := make(map[string]struct{})
	for _, result := range fresh.Results {
		if result.Err == nil {
			successfulResults[result.IP] = struct{}{}
		}
	}
	// Conflicting successful roles cannot establish recovery.
	_, conflictingIPs := aggregateSQLComparisonRoles(outcome.Results)
	for _, ip := range conflictingIPs {
		delete(successfulResults, ip)
	}
	for _, result := range outcome.Results {
		if isPostgresShutdownError(result.Err) {
			shutdownResults[result.IP] = struct{}{}
		}
	}

	var changes []SQLRoutingBanChange
	for ip, entry := range b {
		if _, retained := candidates[ip]; !retained {
			delete(b, ip)
			if !entry.bannedAt.IsZero() {
				changes = append(changes, SQLRoutingBanChange{IP: ip, Reason: SQLRoutingUnbanReasonDNSRemoved})
			}
		}
	}
	for ip := range shutdownResults {
		if _, retained := candidates[ip]; !retained {
			continue
		}
		entry := b[ip]
		if entry.bannedAt.IsZero() {
			entry.bannedAt = fresh.ObservedAt
			b[ip] = entry
			changes = append(changes, SQLRoutingBanChange{IP: ip, Banned: true, Reason: SQLRoutingBanReasonPostgresShutdown})
		}
	}
	// Repeated fresh shutdown evidence moves the recovery boundary without emitting another
	// transition. Cached shutdown results must not keep moving that boundary on unrelated polls.
	for _, result := range fresh.Results {
		if isPostgresShutdownError(result.Err) {
			if entry := b[result.IP]; !entry.bannedAt.IsZero() && fresh.ObservedAt.After(entry.bannedAt) {
				entry.bannedAt = fresh.ObservedAt
				b[result.IP] = entry
			}
		}
	}
	for ip := range successfulResults {
		// Any shutdown evidence for this IP vetoes recovery, including another credential's
		// cached result from an earlier round. Even a provably later success must wait until
		// that shutdown snapshot is replaced or removed from the aggregate.
		if _, shuttingDown := shutdownResults[ip]; shuttingDown {
			continue
		}
		if entry := b[ip]; !entry.bannedAt.IsZero() && fresh.ScheduledAt.After(entry.bannedAt) {
			entry.bannedAt, entry.unbannedAt = time.Time{}, fresh.ObservedAt
			b[ip] = entry
			changes = append(changes, SQLRoutingBanChange{IP: ip, Reason: SQLRoutingUnbanReasonConclusiveResult})
		}
	}
	slices.SortFunc(changes, func(a, b SQLRoutingBanChange) int { return strings.Compare(a.IP, b.IP) })
	return changes
}

func isPostgresShutdownError(err error) bool {
	// A connection failure may join several PostgreSQL errors. Any qualifying
	// shutdown cause must win, regardless of its position in the error tree.
	switch wrapped := err.(type) { //nolint:errorlint // manual walk peels wrappers; the leaf check below uses errors.As
	case interface{ Unwrap() []error }:
		for _, cause := range wrapped.Unwrap() {
			if isPostgresShutdownError(cause) {
				return true
			}
		}
		return false
	case interface{ Unwrap() error }:
		return isPostgresShutdownError(wrapped.Unwrap())
	}

	var postgresErr *pgconn.PgError
	if !errors.As(err, &postgresErr) || postgresErr == nil {
		return false
	}
	switch postgresErr.Code {
	case pgerrcode.AdminShutdown, sqlHealthCheckCrashShutdown:
		return true
	case sqlHealthCheckCannotConnectNow:
		return strings.Contains(postgresErr.Message, "the database system is shutting down")
	default:
		return false
	}
}
