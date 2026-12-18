// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"syscall"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
)

// isConclusiveSQLUnroutableError is intentionally an allowlist. New or ambiguous errors fall back
// to Patroni unless SQL has already determined that same IP's role through another credential.
func isConclusiveSQLUnroutableError(err error) bool {
	return allSQLProbeErrorLeavesMatch(err, isConclusiveSQLUnroutableErrorLeaf)
}

// pgx can join multiple connection attempts. A refusal in one attempt must
// not hide a timeout or authentication failure in another.
func allSQLProbeErrorLeavesMatch(err error, match func(error) bool) bool {
	switch wrapped := err.(type) { //nolint:errorlint // The leaves are classified after unwrapping.
	case interface{ Unwrap() []error }:
		causes := wrapped.Unwrap()
		if len(causes) == 0 {
			return false
		}
		for _, cause := range causes {
			if !allSQLProbeErrorLeavesMatch(cause, match) {
				return false
			}
		}
		return true
	case interface{ Unwrap() error }:
		return allSQLProbeErrorLeavesMatch(wrapped.Unwrap(), match)
	default:
		return match(err)
	}
}

func isSQLConnectionRefusedLeaf(err error) bool {
	return err == syscall.ECONNREFUSED //nolint:errorlint // The caller passes an unwrapped leaf.
}

func isConclusiveSQLUnroutableErrorLeaf(err error) bool {
	if isSQLConnectionRefusedLeaf(err) {
		return true
	}
	postgresErr, ok := err.(*pgconn.PgError) //nolint:errorlint // The caller passes an unwrapped leaf.
	if !ok || postgresErr == nil {
		return false
	}
	switch postgresErr.Code {
	case pgerrcode.AdminShutdown,
		pgerrcode.CrashShutdown,
		pgerrcode.CannotConnectNow,
		pgerrcode.DiskFull,
		pgerrcode.OutOfMemory:
		return true
	default:
		// System (58) and internal (XX) classes do not establish instance-wide unavailability.
		return false
	}
}
