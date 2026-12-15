// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

func TestDiscardedCachedParseDoesNotCorruptPendingQueue(t *testing.T) {
	for _, mode := range []struct {
		name, reuseName string
		autoPrepared    bool
	}{
		{name: "named", reuseName: "s_reuse"},
		{name: "named_auto", reuseName: "s_reuse", autoPrepared: true},
		{name: "unnamed_auto", autoPrepared: true},
	} {
		for _, failure := range []struct {
			name string
			msg  pgproto3.FrontendMessage
			code string
		}{
			{"bad_parse_named", &pgproto3.Parse{Name: "bad", Query: "SELECT * FROM missing_tbl"}, "42P01"},
			{"bad_parse_unnamed", &pgproto3.Parse{Query: "SELECT * FROM missing_tbl"}, "42P01"},
			{"bad_describe_portal", &pgproto3.Describe{ObjectType: 'P', Name: "missing"}, "34000"},
			{"bad_execute_portal", &pgproto3.Execute{Portal: "missing"}, "34000"},
		} {
			t.Run(fmt.Sprintf("%s/%s", mode.name, failure.name), func(t *testing.T) {
				h := newCycleHarness(t, false)
				client := h.newClient(func(cfg *Config) { cfg.AutoPreparedStmtsEnabled = mode.autoPrepared })
				warmName := "s_pre"
				if mode.reuseName == "" {
					warmName = ""
				}
				// Keep the link held across the error and savepoint recovery. The
				// cached Parse flushes the earlier error before it can be answered.
				script := h.script(t, []pgproto3.FrontendMessage{
					&pgproto3.Query{String: "BEGIN"},
					&pgproto3.Parse{Name: warmName, Query: "SELECT 1"}, &pgproto3.Sync{},
					&pgproto3.Query{String: "SAVEPOINT sp"},
					failure.msg,
					&pgproto3.Parse{Name: mode.reuseName, Query: "SELECT 1"}, &pgproto3.Sync{},
					&pgproto3.Query{String: "ROLLBACK TO SAVEPOINT sp"},
					&pgproto3.Parse{Name: "s_other", Query: "SELECT 2"}, &pgproto3.Sync{},
					&pgproto3.Query{String: "COMMIT"},
				}, []pgproto3.BackendMessage{
					&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")}, &pgproto3.ReadyForQuery{TxStatus: 'T'},
					&pgproto3.ParseComplete{}, &pgproto3.ReadyForQuery{TxStatus: 'T'},
					&pgproto3.CommandComplete{CommandTag: []byte("SAVEPOINT")}, &pgproto3.ReadyForQuery{TxStatus: 'T'},
					&pgproto3.ErrorResponse{Severity: "ERROR", Code: failure.code, Message: "missing object"}, &pgproto3.ReadyForQuery{TxStatus: 'E'},
					&pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")}, &pgproto3.ReadyForQuery{TxStatus: 'T'},
					&pgproto3.ParseComplete{}, &pgproto3.ReadyForQuery{TxStatus: 'T'},
					&pgproto3.CommandComplete{CommandTag: []byte("COMMIT")}, &pgproto3.ReadyForQuery{TxStatus: 'I'},
				})
				require.NoError(t, client.run(script))
				state := client.session.PreparedStatements()
				if mode.reuseName != "" {
					require.Nil(t, state.FindConfirmedNamedStmtFromClientName(mode.reuseName), "discarded statement was erroneously confirmed")
				}
				require.NotNil(t, state.FindConfirmedNamedStmtFromClientName("s_other"), "valid statement was lost (never confirmed)")
			})
		}
	}
}
