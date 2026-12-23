// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package backend

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/pkg/link"
	"github.com/DataDog/pg-proxy/pkg/pool"
	"github.com/DataDog/pg-proxy/pkg/session"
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
		standby                     bool
	}{
		{name: "read during outage", eligible: true, standby: true},
		{name: "writes stay primary"},
		{name: "recovered before checkout", eligible: true, recovered: true},
		{name: "recovered during acquire", eligible: true, racing: true},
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
			if !test.recovered {
				h.loseLeader()
			}
			r := New(Config{Primary: primary, LinkFactory: func(*pgxpool.Conn, link.Options) (link.Link, error) { return nil, nil }})
			assert.Equal(t, !test.recovered, r.ReadFallbackRequired())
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
