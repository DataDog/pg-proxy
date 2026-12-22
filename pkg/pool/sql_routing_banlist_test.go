// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// observeRoutingBanlist models a poll whose probes start and finish at at.
func observeRoutingBanlist(bans sqlRoutingBanlist, ips []string, outcome SQLHealthCheckOutcome, at time.Time) []SQLRoutingBanChange {
	return bans.update(ips, SQLHealthResultsSnapshot{
		StartedAt: at, ScheduledAt: at, ObservedAt: at, Results: outcome.Results,
	})
}

func TestSQLRoutingBanlistClearsWhenCandidatesDisappear(t *testing.T) {
	const (
		oldPrimary = "10.0.0.1"
		standby    = "10.0.0.2"
	)
	bans := make(sqlRoutingBanlist)
	observeRoutingBanlist(bans, []string{oldPrimary, standby}, SQLHealthCheckOutcome{
		Results: []SQLHealthCheckResult{
			{IP: oldPrimary, Err: &pgconn.PgError{Code: sqlHealthCheckCrashShutdown}},
			{IP: standby, InRecovery: true},
		},
	}, time.Now())

	dropped := observeRoutingBanlist(bans, []string{standby}, SQLHealthCheckOutcome{
		Results: []SQLHealthCheckResult{{IP: standby, InRecovery: true}},
	}, time.Now())
	assert.Equal(t, []SQLRoutingBanChange{{
		IP:     oldPrimary,
		Reason: SQLRoutingUnbanReasonDNSRemoved,
	}}, dropped)
}

func TestIsPostgresShutdownError(t *testing.T) {
	admin := &pgconn.PgError{Code: pgerrcode.AdminShutdown}
	crash := &pgconn.PgError{Code: sqlHealthCheckCrashShutdown}
	shutdown := &pgconn.PgError{Code: sqlHealthCheckCannotConnectNow, Message: "the database system is shutting down"}
	startup := &pgconn.PgError{Code: sqlHealthCheckCannotConnectNow, Message: "the database system is starting up"}
	tests := map[string]struct {
		err  error
		want bool
	}{
		"crash shutdown": {
			err:  &pgconn.PgError{Code: sqlHealthCheckCrashShutdown},
			want: true,
		},
		"cannot connect while shutting down": {
			err: &pgconn.PgError{
				Code:    sqlHealthCheckCannotConnectNow,
				Message: "the database system is shutting down",
			},
			want: true,
		},
		"cannot connect while starting up": {
			err: &pgconn.PgError{
				Code:    sqlHealthCheckCannotConnectNow,
				Message: "the database system is starting up",
			},
		},
		"admin termination":         {err: admin, want: true},
		"wrapped admin termination": {err: fmt.Errorf("probe: %w", admin), want: true},
		"generic cannot connect":    {err: &pgconn.PgError{Code: sqlHealthCheckCannotConnectNow}},
		"authentication failure":    {err: &pgconn.PgError{Code: "28P01"}},
		"connection refused":        {err: syscall.ECONNREFUSED},
		"wrapped crash":             {err: fmt.Errorf("probe: %w", &pgconn.PgError{Code: sqlHealthCheckCrashShutdown}), want: true},
		"non-Postgres error":        {err: context.DeadlineExceeded},
		"admin before crash":        {err: errors.Join(admin, crash), want: true},
		"crash before admin":        {err: errors.Join(crash, admin), want: true},
		"startup before shutdown":   {err: errors.Join(startup, shutdown), want: true},
		"shutdown before startup":   {err: errors.Join(shutdown, startup), want: true},
		"nested wrapped shutdown": {
			err:  fmt.Errorf("connect: %w", errors.Join(admin, fmt.Errorf("attempt: %w", errors.Join(startup, crash)))),
			want: true,
		},
		"joined without shutdown":  {err: errors.Join(startup, context.DeadlineExceeded)},
		"nil error":                {},
		"typed nil Postgres error": {err: (*pgconn.PgError)(nil)},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, test.want, isPostgresShutdownError(test.err))
		})
	}
}

func TestSQLRoutingBanlistShutdownWinsOverSuccess(t *testing.T) {
	const ip = "10.0.0.1"
	for _, standby := range []bool{false, true} {
		t.Run(fmt.Sprintf("standby_%t", standby), func(t *testing.T) {
			bans := make(sqlRoutingBanlist)
			at := time.Now()
			shutdown := SQLHealthCheckResult{IP: ip, Err: &pgconn.PgError{Code: sqlHealthCheckCrashShutdown}}
			changes := bans.update([]string{ip}, SQLHealthResultsSnapshot{
				StartedAt: at, ScheduledAt: at, ObservedAt: at, Results: []SQLHealthCheckResult{shutdown, {IP: ip, InRecovery: standby}},
			})
			require.Contains(t, bans, ip)
			assert.Equal(t, []SQLRoutingBanChange{{IP: ip, Banned: true, Reason: SQLRoutingBanReasonPostgresShutdown}}, changes)
		})
	}
}

func TestSQLRoutingBanlistRejectsOnlyProvenOlderShutdown(t *testing.T) {
	const ip = "192.0.2.1"
	base := time.Now()
	at := func(n int) time.Time { return base.Add(time.Duration(n) * time.Second) }
	for _, tc := range []struct {
		name                       string
		shutdownStart, shutdownEnd int
		unknownTime                bool
		wantBanned                 bool
	}{
		{"older shutdown", 0, 1, false, false},
		{"touching intervals", 0, 2, false, true},
		{"overlapping shutdown", 1, 3, false, true},
		{"new shutdown", 4, 5, false, true},
		{"unknown shutdown interval", 0, 1, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bans := make(sqlRoutingBanlist)
			bans.update([]string{ip}, SQLHealthResultsSnapshot{ObservedAt: at(3), Results: []SQLHealthCheckResult{{IP: ip, StartedAt: at(2), CompletedAt: at(3), InRecovery: true}}})
			require.False(t, bans.isBanned(ip))
			shutdown := SQLHealthCheckResult{IP: ip, StartedAt: at(tc.shutdownStart), CompletedAt: at(tc.shutdownEnd), Err: &pgconn.PgError{Code: "57P01"}}
			if tc.unknownTime {
				shutdown.CompletedAt = time.Time{}
			}
			bans.update([]string{ip}, SQLHealthResultsSnapshot{ObservedAt: at(6), Results: []SQLHealthCheckResult{shutdown}})
			require.Equal(t, tc.wantBanned, bans.isBanned(ip))
		})
	}
}

func TestSQLRoutingBanlistRequiresFreshSQLSuccess(t *testing.T) {
	const ip = "192.0.2.1"
	for _, tc := range []struct {
		name          string
		result        SQLHealthCheckResult
		wantRecovered bool
	}{
		{name: "timeout", result: SQLHealthCheckResult{Err: context.DeadlineExceeded}},
		{name: "authentication failure", result: SQLHealthCheckResult{Err: &pgconn.PgError{Code: "28P01"}}},
		{name: "unknown start"},
		{name: "fresh primary", result: SQLHealthCheckResult{}, wantRecovered: true},
		{name: "fresh standby", result: SQLHealthCheckResult{InRecovery: true}, wantRecovered: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := time.Now()
			bans := sqlRoutingBanlist{ip: {bannedAt: at}}
			result := tc.result
			result.IP = ip
			if tc.name != "unknown start" {
				result.StartedAt = at.Add(time.Second)
			}
			result.CompletedAt = at.Add(2 * time.Second)
			changes := bans.update([]string{ip}, SQLHealthResultsSnapshot{
				ObservedAt: at.Add(2 * time.Second), Results: []SQLHealthCheckResult{result},
			})
			require.Equal(t, !tc.wantRecovered, bans.isBanned(ip))
			if tc.wantRecovered {
				require.Equal(t, []SQLRoutingBanChange{{IP: ip, Reason: SQLRoutingUnbanReasonConclusiveResult}}, changes)
				boundary := bans[ip].unbannedAt
				require.Equal(t, at.Add(2*time.Second), boundary)
				require.Empty(t, observeRoutingBanlist(bans, []string{ip}, SQLHealthCheckOutcome{Results: []SQLHealthCheckResult{{IP: ip}}}, at.Add(3*time.Second)))
				require.Equal(t, boundary, bans[ip].unbannedAt, "repeated successes must not advance the routing boundary")
				require.Empty(t, observeRoutingBanlist(bans, nil, SQLHealthCheckOutcome{}, at.Add(4*time.Second)), "removing history must not emit another unban")
				require.Empty(t, bans)
			} else {
				require.Empty(t, changes)
			}
		})
	}
}

func TestSQLRoutingBanlistIgnoresPreUnbanShutdown(t *testing.T) {
	const ip = "192.0.2.1"
	for _, standby := range []bool{false, true} {
		t.Run(fmt.Sprintf("standby_%t", standby), func(t *testing.T) {
			at := time.Now()
			bans := make(sqlRoutingBanlist)
			shutdown := SQLHealthCheckResult{IP: ip, StartedAt: at, CompletedAt: at.Add(time.Millisecond), Err: &pgconn.PgError{Code: sqlHealthCheckCrashShutdown}}
			observeRoutingBanlist(bans, []string{ip}, SQLHealthCheckOutcome{Results: []SQLHealthCheckResult{shutdown}}, at.Add(2*time.Millisecond))
			success := SQLHealthCheckResult{IP: ip, InRecovery: standby, StartedAt: at.Add(time.Second), CompletedAt: at.Add(time.Second + time.Millisecond)}
			changes := bans.update([]string{ip}, SQLHealthResultsSnapshot{ObservedAt: at.Add(2 * time.Second), Results: []SQLHealthCheckResult{success}})
			require.Equal(t, []SQLRoutingBanChange{{IP: ip, Reason: SQLRoutingUnbanReasonConclusiveResult}}, changes)
			require.Empty(t, bans.bannedSnapshot())
			changes = observeRoutingBanlist(bans, []string{ip}, SQLHealthCheckOutcome{Results: []SQLHealthCheckResult{shutdown}}, at.Add(3*time.Second))
			require.Empty(t, changes, "late pre-unban shutdown must not create another ban")
			require.False(t, bans.isBanned(ip))
		})
	}
}

func TestSQLRoutingBanlistRepeatedShutdownAdvancesRecoveryBoundary(t *testing.T) {
	const ip = "10.0.0.1"
	at := time.Now()
	bans := make(sqlRoutingBanlist)
	shutdown := SQLHealthCheckOutcome{Results: []SQLHealthCheckResult{{IP: ip, Err: &pgconn.PgError{Code: sqlHealthCheckCrashShutdown}}}}
	observeRoutingBanlist(bans, []string{ip}, shutdown, at)
	repeated := observeRoutingBanlist(bans, []string{ip}, shutdown, at.Add(2*time.Second))
	assert.Empty(t, repeated)
	success := SQLHealthCheckOutcome{Results: []SQLHealthCheckResult{{IP: ip}}, PrimaryIPs: []string{ip}}
	late := bans.update([]string{ip}, SQLHealthResultsSnapshot{
		StartedAt: at.Add(time.Second), ScheduledAt: at.Add(time.Second), ObservedAt: at.Add(3 * time.Second), Results: success.Results,
	})
	assert.Empty(t, late)
	assert.Contains(t, bans, ip)
	recovered := bans.update([]string{ip}, SQLHealthResultsSnapshot{
		StartedAt: at.Add(3 * time.Second), ScheduledAt: at.Add(3 * time.Second), ObservedAt: at.Add(4 * time.Second), Results: success.Results,
	})
	require.Len(t, recovered, 1)
	assert.False(t, bans.isBanned(ip))
}

func TestSQLRoutingBanlistChangesDoNotAccumulate(t *testing.T) {
	bans := make(sqlRoutingBanlist)
	at := time.Now()
	for i := range 1000 {
		ip := fmt.Sprintf("instance-%d", i)
		changes := observeRoutingBanlist(bans, []string{ip}, SQLHealthCheckOutcome{Results: []SQLHealthCheckResult{
			{IP: ip, Err: &pgconn.PgError{Code: sqlHealthCheckCrashShutdown}},
		}}, at.Add(time.Duration(i)*time.Second))
		// Churn replaces the candidate each round: only its ban persists, while the
		// current update reports at most one removal and one addition.
		require.Len(t, bans, 1)
		require.Contains(t, bans, ip)
		wantChanges := 2
		if i == 0 {
			wantChanges = 1
		}
		require.Len(t, changes, wantChanges)
	}
	removed := observeRoutingBanlist(bans, nil, SQLHealthCheckOutcome{}, at.Add(1001*time.Second))
	require.Empty(t, bans)
	require.Len(t, removed, 1)
	assert.False(t, removed[0].Banned)
	next := observeRoutingBanlist(bans, nil, SQLHealthCheckOutcome{}, at.Add(1002*time.Second))
	assert.Empty(t, next, "previous unban events are not retained")
}
