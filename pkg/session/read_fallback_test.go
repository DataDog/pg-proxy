// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/pkg/actions"
	"github.com/DataDog/pg-proxy/pkg/link"
	"github.com/DataDog/pg-proxy/pkg/prepared"
)

type readFallbackTestBackend struct {
	*namedBackend
	required atomic.Bool
}

func (b *readFallbackTestBackend) ReadFallbackRequired() bool { return b.required.Load() }

func TestReadFallbackClassifiesOnlyDuringOutage(t *testing.T) {
	for _, unhealthy := range []bool{false, true} {
		for _, test := range []struct {
			name    string
			message pgproto3.FrontendMessage
			stmtSQL string
			read    bool
		}{
			{name: "simple read", message: &pgproto3.Query{String: "SELECT 1"}, read: true},
			{name: "write", message: &pgproto3.Query{String: "INSERT INTO users VALUES (1)"}},
			{name: "locking read", message: &pgproto3.Query{String: "SELECT * FROM users FOR UPDATE"}},
			{name: "mixed batch", message: &pgproto3.Query{String: "SELECT 1; DELETE FROM users"}},
			{name: "invalid SQL", message: &pgproto3.Query{String: "SELECT ("}},
			{name: "write CTE", message: &pgproto3.Query{String: "WITH x AS (DELETE FROM users RETURNING *) SELECT * FROM x"}},
			{name: "unknown function", message: &pgproto3.Query{String: "SELECT mutate_user()"}},
			{name: "ordinary transaction", message: &pgproto3.Query{String: "BEGIN"}},
			{name: "read only transaction", message: &pgproto3.Query{String: "BEGIN READ ONLY"}, read: true},
			{name: "unnamed parse", message: &pgproto3.Parse{Query: "SELECT $1::int"}, read: true},
			{name: "named parse", message: &pgproto3.Parse{Name: "client_stmt", Query: "SELECT $1::int"}, read: true},
			{name: "named bind", message: &pgproto3.Bind{PreparedStatement: "client_stmt"}, stmtSQL: "SELECT 1", read: true},
			{name: "named write bind", message: &pgproto3.Bind{PreparedStatement: "client_stmt"}, stmtSQL: "DELETE FROM users"},
			{name: "unnamed bind", message: &pgproto3.Bind{}, stmtSQL: "SELECT 1", read: true},
			{name: "unnamed write bind", message: &pgproto3.Bind{}, stmtSQL: "DELETE FROM users"},
			{name: "named describe", message: &pgproto3.Describe{ObjectType: 'S', Name: "client_stmt"}, stmtSQL: "SELECT 1", read: true},
		} {
			t.Run(test.name+map[bool]string{false: "/healthy", true: "/outage"}[unhealthy], func(t *testing.T) {
				var requests []LinkRequest
				b := &readFallbackTestBackend{namedBackend: &namedBackend{name: "primary", acquire: func(_ context.Context, request LinkRequest) (link.Link, error) {
					requests = append(requests, request)
					return &testLink{}, nil
				}}}
				b.required.Store(unhealthy)
				metrics := &recordingSessionMetrics{}
				s := New(Config{Context: context.Background(), Client: &testClient{}, Backend: unwrapTestBackend{inner: b}, Metrics: metrics})
				t.Cleanup(func() { s.Close(nil) })
				if test.stmtSQL != "" {
					stmt := actions.CreateProxyPreparedStmt("client_stmt", test.stmtSQL, nil, false)
					s.pStmtState.EnqueuePendingStmt(stmt, false)
					s.pStmtState.ConfirmPendingStmt()
					s.unnamedStmt = prepared.CreatePreparedStatement("", "", test.stmtSQL, nil)
				}
				action, err := s.DecideClientMessageAction(test.message)
				require.NoError(t, err)
				require.NoError(t, s.handleProxyMsgToPg(action))
				require.Len(t, requests, 1)
				assert.Equal(t, unhealthy && test.read, requests[0].ForReadFallback)
				assert.Equal(t, unhealthy && test.read, requests[0].ForReadQuery)
				parses := 0
				for _, m := range metrics.distributions {
					if m.name == MetricQueryParseLatency {
						parses++
					}
				}
				assert.Equal(t, map[bool]int{false: 0, true: 1}[unhealthy], parses)
			})
		}
	}
}

func TestReadFallbackKeepsTransactionPinnedThroughRecovery(t *testing.T) {
	client, clientBackend, clientConn := newFrontendBackendPair()
	frontend, postgres, _ := newFrontendBackendPair()
	requests := make(chan LinkRequest, 4)
	b := &readFallbackTestBackend{namedBackend: &namedBackend{name: "primary", acquire: func(_ context.Context, req LinkRequest) (link.Link, error) {
		requests <- req
		return link.NewFrontendLink(frontend), nil
	}}}
	b.required.Store(true)
	s := New(Config{Context: context.Background(), Client: clientBackend, ClientConn: clientConn, Backend: b, PostgresMsgBufferSize: 8192})
	_, closeSession := runTestSession(t, s, client)
	defer closeSession()
	runQuery := func(sql string, txStatus byte) {
		t.Helper()
		client.Send(&pgproto3.Query{String: sql})
		require.NoError(t, client.Flush())
		msg, err := postgres.Receive()
		require.NoError(t, err)
		require.Equal(t, &pgproto3.Query{String: sql}, msg)
		postgres.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
		postgres.Send(&pgproto3.ReadyForQuery{TxStatus: txStatus})
		require.NoError(t, postgres.Flush())
		_, err = client.Receive()
		require.NoError(t, err)
		msgReply, err := client.Receive()
		require.NoError(t, err)
		require.Equal(t, &pgproto3.ReadyForQuery{TxStatus: txStatus}, msgReply)
	}
	runQuery("BEGIN READ ONLY", 'T')
	require.True(t, (<-requests).ForReadFallback)
	b.required.Store(false)
	runQuery("SELECT 1", 'T')
	runQuery("COMMIT", 'I')
	require.Empty(t, requests, "recovery must not migrate an in-flight transaction")
	runQuery("SELECT 2", 'I')
	require.False(t, (<-requests).ForReadFallback, "next checkout returns to the leader")
}
