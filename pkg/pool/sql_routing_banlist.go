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
	SQLRoutingBanReasonPostgresShutdown     = "postgres_shutdown"
	SQLRoutingBanReasonConnectionRefused    = "connection_refused"
	SQLRoutingUnbanReasonConclusiveResult   = "conclusive_result"
	SQLRoutingUnbanReasonDNSRemoved         = "dns_removed"
	SQLRoutingUnbanReasonRoutingModeChanged = "routing_mode_changed"
)

// SQLRoutingBanChange reports one IP entering or leaving the SQL routing banlist.
type SQLRoutingBanChange struct {
	IP     string
	Banned bool // New state: true on entry, false on recovery or candidate removal.
	Reason string
}

type sqlRoutingBan struct {
	bannedAt             time.Time
	unbannedAt           time.Time
	lastSuccessStartedAt time.Time
}

// sqlRoutingBanlist keeps eligibility and ordering boundaries per retained IP.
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

// rejects keeps delayed failures from replacing proven newer health. The
// success boundary is shared across credentials; routing roles remain separate.
func (entry sqlRoutingBan) rejects(result SQLHealthCheckResult, pollStartedAt time.Time) bool {
	if !entry.unbannedAt.IsZero() && !result.probeStartedAt(pollStartedAt).After(entry.unbannedAt) {
		return true
	}
	return result.hasProbeInterval() && entry.lastSuccessStartedAt.After(result.CompletedAt) &&
		sqlRoutingBanReason(result.Err) != ""
}

func (result SQLHealthCheckResult) probeStartedAt(pollStartedAt time.Time) time.Time {
	if !result.StartedAt.IsZero() {
		return result.StartedAt
	}
	return pollStartedAt
}

func (b sqlRoutingBanlist) update(candidateIPs []string, fresh SQLHealthResultsSnapshot) []SQLRoutingBanChange {
	candidates := make(map[string]struct{}, len(candidateIPs))
	for _, ip := range candidateIPs {
		candidates[ip] = struct{}{}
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
	// Only a probe started after the failure was observed can clear a ban.
	for _, result := range fresh.Results {
		if _, retained := candidates[result.IP]; !retained || result.Err == nil {
			continue
		}
		reason := sqlRoutingBanReason(result.Err)
		if reason == "" {
			continue
		}
		entry := b[result.IP]
		if entry.rejects(result, fresh.StartedAt) {
			continue
		}
		if entry.bannedAt.IsZero() {
			changes = append(changes, SQLRoutingBanChange{IP: result.IP, Banned: true, Reason: reason})
		}
		if fresh.ObservedAt.After(entry.bannedAt) {
			entry.bannedAt = fresh.ObservedAt
		}
		b[result.IP] = entry
	}
	for _, result := range fresh.Results {
		if _, retained := candidates[result.IP]; !retained || result.Err != nil {
			continue
		}
		entry := b[result.IP]
		if entry.rejects(result, fresh.StartedAt) {
			continue
		}
		if result.hasProbeInterval() && result.StartedAt.After(entry.lastSuccessStartedAt) {
			entry.lastSuccessStartedAt = result.StartedAt
			b[result.IP] = entry
		}
		if !entry.bannedAt.IsZero() && result.probeStartedAt(fresh.StartedAt).After(entry.bannedAt) {
			entry.bannedAt, entry.unbannedAt = time.Time{}, fresh.ObservedAt
			b[result.IP] = entry
			changes = append(changes, SQLRoutingBanChange{IP: result.IP, Reason: SQLRoutingUnbanReasonConclusiveResult})
		}
	}
	slices.SortFunc(changes, func(a, b SQLRoutingBanChange) int { return strings.Compare(a.IP, b.IP) })
	return changes
}

func sqlRoutingBanReason(err error) string {
	switch {
	case isPostgresShutdownError(err):
		return SQLRoutingBanReasonPostgresShutdown
	case allSQLProbeErrorLeavesMatch(err, isSQLConnectionRefusedLeaf):
		return SQLRoutingBanReasonConnectionRefused
	default:
		return ""
	}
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
