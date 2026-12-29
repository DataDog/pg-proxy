// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package backend

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pgproxy "github.com/DataDog/pg-proxy"
	"github.com/DataDog/pg-proxy/pkg/link"
	"github.com/DataDog/pg-proxy/pkg/pool"
	"github.com/DataDog/pg-proxy/pkg/session"
	"golang.org/x/time/rate"
)

type readFallbackTestPool struct {
	fakePool
	source pool.StandbySource
}

func (p *readFallbackTestPool) StandbySource() pool.StandbySource { return p.source }

func TestCheckoutReadFallback(t *testing.T) {
	for _, test := range []struct {
		name                        string
		eligible, recovered, racing bool
		disabled                    bool
		standby                     bool
	}{
		{name: "read during outage", eligible: true, standby: true},
		{name: "read while primary healthy", eligible: true, recovered: true, standby: true},
		{name: "writes stay primary"},
		{name: "writes while primary healthy", recovered: true},
		{name: "recovered during acquire", eligible: true, racing: true, standby: true},
		{name: "disabled", eligible: true, disabled: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			primaryCalls, standbyCalls := 0, 0
			h := &standbyHealthFixture{snapshot: standbyTestHealth()}
			standby := &fakePool{acquire: func(context.Context) (*pgxpool.Conn, error) {
				standbyCalls++
				if test.racing {
					h.update(func(s *pool.HealthStateSnapshot) { s.Health = standbyTestHealth().Health })
				}
				return nil, nil
			}}
			pgk := newStandbyTestPGK(t, h, func(string) pool.Pool { return standby })
			primary := &readFallbackTestPool{fakePool: fakePool{acquire: func(context.Context) (*pgxpool.Conn, error) { primaryCalls++; return nil, nil }}, source: pgk}
			if test.disabled {
				primary.source = nil
			}
			if !test.recovered {
				h.loseLeader()
			}
			r := New(Config{Primary: primary, LinkFactory: func(*pgxpool.Conn, link.Options) (link.Link, error) { return nil, nil }})
			assert.Equal(t, !test.disabled, r.ReadFallbackRequired())
			acquired, err := r.Checkout(context.Background(), session.LinkRequest{ForReadQuery: test.eligible, ForReadFallback: test.eligible})
			require.NoError(t, err)
			assert.Equal(t, test.standby, acquired.Meta.Rerouted)
			if test.standby {
				assert.Same(t, standby, acquired.Meta.Pool)
				assert.Zero(t, primaryCalls)
			} else {
				assert.Same(t, primary, acquired.Meta.Pool)
				assert.Equal(t, 1, primaryCalls)
			}
			assert.Equal(t, test.standby || test.racing, standbyCalls == 1)
			assert.Zero(t, r.SessionsWaiting())
		})
	}
}

func TestStandbyFallbackMetricsAndReasons(t *testing.T) {
	for _, test := range []struct {
		name, reason         string
		initial, outage      func(*pool.HealthStateSnapshot)
		acquireErr           error
		setupError, recovery bool
	}{
		{name: "used", reason: "eligible"},
		{name: "lagging", reason: "standby_wal_behind", outage: func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.Metadata.WALPosition--
			s.Health["192.0.2.2"] = h
		}},
		{name: "missing metadata", reason: "standby_metadata_missing", outage: func(s *pool.HealthStateSnapshot) { s.Health["192.0.2.2"] = pool.InstanceHealth{} }},
		{name: "unknown slot", reason: "no_matching_standby", outage: func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.2"]
			h.SQLResult.Metadata.PrimarySlotName = "other"
			s.Health["192.0.2.2"] = h
		}},
		{name: "no baseline", reason: "primary_metadata_missing", initial: func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.1"]
			h.SQLResult.Metadata.Valid = false
			s.Health["192.0.2.1"] = h
		}},
		{name: "unsupported membership", reason: "sync_standby_names_unsupported", initial: func(s *pool.HealthStateSnapshot) {
			h := s.Health["192.0.2.1"]
			h.SQLResult.Metadata.SynchronousStandbyNames = "ANY 1 (standby_b, standby_c)"
			s.Health["192.0.2.1"] = h
		}},
		{name: "acquisition failure", reason: "acquire_failed", acquireErr: errors.New("unavailable")},
		{name: "link setup failure", reason: "link_setup_failed", setupError: true},
		{name: "leader recovered", reason: "eligible", recovery: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			metrics := &recordingMetrics{}
			var logs bytes.Buffer
			t.Cleanup(pgproxy.Bootstrap(pgproxy.Dependencies{Metrics: metrics, LogHandler: slog.NewJSONHandler(&logs, nil)}))
			h := &standbyHealthFixture{snapshot: standbyTestHealth()}
			if test.initial != nil {
				h.update(test.initial)
			}
			standby := &standbyTestPool{closed: make(chan struct{}), acquire: func(context.Context) (*pgxpool.Conn, error) { return nil, test.acquireErr }}
			pgk := newStandbyTestPGK(t, h, func(string) pool.Pool { return standby })
			r := New(Config{ClusterName: "test-cluster", PrimaryDatabaseName: "app_db", Primary: &pool.FallbackPool{Direct: pgk, Primary: &fakePool{}}, LinkFactory: func(*pgxpool.Conn, link.Options) (link.Link, error) {
				if test.setupError {
					return nil, errors.New("setup failed")
				}
				return nil, nil
			}})
			h.loseLeader()
			if test.outage != nil {
				h.update(test.outage)
			}
			require.True(t, r.ReadFallbackRequired(), "classify reads even when no standby qualifies")
			if test.recovery {
				h.update(func(s *pool.HealthStateSnapshot) { s.Health = standbyTestHealth().Health })
			}
			_, err := r.Checkout(context.Background(), session.LinkRequest{ForReadQuery: true, ForReadFallback: true})
			assert.Equal(t, test.acquireErr != nil || test.setupError, err != nil)
			var fallback []metricCall
			for _, call := range metrics.countCalls() {
				if call.name == pgproxy.MetricName(MetricSyncStandbyFallback) {
					fallback = append(fallback, call)
				}
			}
			require.Len(t, fallback, 1, "one outcome per read checkout")
			outcome := "not_used"
			if test.reason == "eligible" {
				outcome = "used"
			}
			assert.ElementsMatch(t, []string{"database:app_db", "database_cluster:test-cluster", "outcome:" + outcome, "reason:" + test.reason}, fallback[0].tags)
			if outcome == "not_used" {
				assert.Contains(t, logs.String(), `"reason":"`+test.reason+`"`)
			} else {
				assert.Empty(t, logs.String())
			}
		})
	}
}

func TestStandbyFallbackLogsAreRateLimited(t *testing.T) {
	metrics := &recordingMetrics{}
	var logs bytes.Buffer
	t.Cleanup(pgproxy.Bootstrap(pgproxy.Dependencies{Metrics: metrics, LogHandler: slog.NewJSONHandler(&logs, nil)}))
	h := &standbyHealthFixture{snapshot: standbyTestHealth()}
	pgk := newStandbyTestPGK(t, h, func(string) pool.Pool { t.Fatal("lagging standby must not get a pool"); return nil })
	r := New(Config{Primary: &pool.FallbackPool{Direct: pgk, Primary: &fakePool{}}, LinkFactory: func(*pgxpool.Conn, link.Options) (link.Link, error) { return nil, nil }})
	r.standbyLogLimiter = rate.NewLimiter(0, 1)
	h.loseLeader()
	h.update(func(s *pool.HealthStateSnapshot) {
		x := s.Health["192.0.2.2"]
		x.SQLResult.Metadata.WALPosition--
		s.Health["192.0.2.2"] = x
	})
	for range 2 {
		_, err := r.Checkout(context.Background(), session.LinkRequest{ForReadQuery: true, ForReadFallback: true})
		require.NoError(t, err)
	}
	count := 0
	for _, call := range metrics.countCalls() {
		if call.name == pgproxy.MetricName(MetricSyncStandbyFallback) {
			count++
		}
	}
	assert.Equal(t, 2, count)
	assert.Equal(t, 1, strings.Count(logs.String(), "read could not fall back"))
}
