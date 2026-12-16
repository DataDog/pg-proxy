// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package link

import (
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/pkg/prepared"
	"github.com/DataDog/pg-proxy/pkg/query"
)

// TestStmtRefsFollowExpectations verifies that the statement the link blames for
// an error stays aligned with the expectation it answers when an error drops a
// pipeline segment.
func TestStmtRefsFollowExpectations(t *testing.T) {
	sl, _ := newTestSessionLink()
	sl.Send(&pgproto3.Bind{PreparedStatement: "first"}, query.BindReply)
	sl.Send(&pgproto3.Describe{ObjectType: 'P'}, query.DescribeReply)
	sl.Send(&pgproto3.Sync{}, query.SyncReply)
	sl.Send(&pgproto3.Describe{ObjectType: 'S', Name: "second"}, query.DescribeReply)
	sl.Send(&pgproto3.Sync{}, query.SyncReply)

	require.Equal(t, "first", sl.refs.oldest())
	sl.DiscardUntilSync() // an error answered the first Bind
	sl.ResolveNextExpectation()
	require.Equal(t, query.DescribeReply, sl.NextExpectation())
	require.Equal(t, "second", sl.refs.oldest())
	sl.ResolveNextExpectation()
	require.Empty(t, sl.refs.oldest())
}

// TestStaleStatementIsReplacedOnNextParse verifies that after Postgres refuses
// a Bind with 0A000 ("cached plan must not change result type"), the link stops
// reusing that statement and closes it before the next Parse of it, so the Parse
// replaces it instead of failing with 42P05. Other statements are unaffected.
func TestStaleStatementIsReplacedOnNextParse(t *testing.T) {
	received := make(chan string, 16)
	replies := make(chan []pgproto3.BackendMessage, 2)
	conn := newSessionLinkTestPoolConnServing(t, func(backend *pgproto3.Backend) {
		for {
			msg, err := backend.Receive()
			if err != nil {
				return
			}
			switch m := msg.(type) {
			case *pgproto3.Terminate:
				return
			case *pgproto3.Bind:
				received <- "Bind " + m.PreparedStatement
			case *pgproto3.Parse:
				received <- "Parse " + m.Name
			case *pgproto3.Close:
				received <- fmt.Sprintf("Close %c %s", m.ObjectType, m.Name)
			case *pgproto3.Sync:
				received <- "Sync"
				for _, reply := range <-replies {
					backend.Send(reply)
				}
				_ = backend.Flush()
			}
		}
	})
	// Return the connection without Release's reset, which this backend does not
	// answer, so the pool can close.
	t.Cleanup(conn.Release)
	backendLink, err := New(conn, Options{MaxPreparedStmts: DefaultPreparedStmtsPerConnection})
	require.NoError(t, err)
	sl := backendLink.(*SessionLink)

	fresh := prepared.CreatePreparedStatement("fresh", "proxy_fresh", "SELECT 1", nil)
	changed := prepared.CreatePreparedStatement("changed", "proxy_changed", "SELECT * FROM users", nil)
	require.NoError(t, sl.RecordNewNamedPreparedStmt(fresh))
	require.NoError(t, sl.RecordNewNamedPreparedStmt(changed))

	// drain receives every reply and resolves the expectations it answers, as
	// the session does.
	drain := func() {
		t.Helper()
		require.NoError(t, sl.Flush())
		for sl.NextExpectation() != query.NoReply {
			msg, err := sl.Receive()
			require.NoError(t, err)
			switch m := msg.(type) {
			case *pgproto3.ErrorResponse:
				sl.DiscardUntilSync()
			case *pgproto3.ReadyForQuery:
				sl.ResolveNextExpectation()
				sl.HandleReadyForQuery(query.TxStatus(m.TxStatus))
			default:
				sl.ResolveNextExpectation()
			}
		}
	}
	sent := func(n int) []string {
		t.Helper()
		out := make([]string, n)
		for i := range out {
			out[i] = <-received
		}
		return out
	}

	// The first Bind succeeds, so the error answers the second.
	replies <- []pgproto3.BackendMessage{
		&pgproto3.BindComplete{},
		&pgproto3.ErrorResponse{Severity: "ERROR", Code: "0A000", Message: "cached plan must not change result type"},
		&pgproto3.ReadyForQuery{TxStatus: 'I'},
	}
	sl.Send(&pgproto3.Bind{PreparedStatement: "proxy_fresh"}, query.BindReply)
	sl.Send(&pgproto3.Bind{PreparedStatement: "proxy_changed"}, query.BindReply)
	sl.Send(&pgproto3.Sync{}, query.SyncReply)
	drain()
	require.Equal(t, []string{"Bind proxy_fresh", "Bind proxy_changed", "Sync"}, sent(3))

	require.True(t, sl.HasExistingNamedPreparedStmt(fresh))
	require.False(t, sl.HasExistingNamedPreparedStmt(changed), "a statement Postgres stopped planning must not be reused")

	replies <- []pgproto3.BackendMessage{
		&pgproto3.CloseComplete{},
		&pgproto3.ParseComplete{},
		&pgproto3.ReadyForQuery{TxStatus: 'I'},
	}
	sl.Send(&pgproto3.Parse{Name: "proxy_changed", Query: changed.GetSQLQuery()}, query.ParseReply)
	sl.Send(&pgproto3.Sync{}, query.SyncReply)
	require.Equal(t, "ProxyCloseReply->ParseReply->SyncReply", sl.DebugExpectationString())
	drain()
	require.Equal(t, []string{"Close S proxy_changed", "Parse proxy_changed", "Sync"}, sent(3))

	require.NoError(t, sl.RecordNewNamedPreparedStmt(changed))
	require.True(t, sl.HasExistingNamedPreparedStmt(changed), "a ParseComplete records the statement afresh")
	require.False(t, sl.isStale("proxy_changed"))
}
