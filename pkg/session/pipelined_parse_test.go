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

func TestPipelinedParseAliases(t *testing.T) {
	for _, autoCached := range []bool{false, true} {
		t.Run(fmt.Sprintf("auto_cached_%v", autoCached), func(t *testing.T) {
			h := newCycleHarness(t, false)
			var c *cycleClient
			parseReplies := 0
			aliasRecordedBeforeReply := false
			c = h.newClient(func(cfg *Config) {
				cfg.AutoPreparedStmtsEnabled = autoCached
				cfg.Hooks.BackendMessage = func(msg pgproto3.BackendMessage) {
					if _, ok := msg.(*pgproto3.ParseComplete); ok {
						parseReplies++
						if parseReplies == 2 {
							aliasRecordedBeforeReply = c.session.pStmtState.FindConfirmedNamedStmtFromClientName("second") != nil
						}
					}
				}
			})
			t.Cleanup(func() { c.session.Close(nil) })
			const sql = "SELECT $1::int AS n"
			require.NoError(t, c.run(h.script(t, []pgproto3.FrontendMessage{
				&pgproto3.Parse{Name: "first", Query: sql, ParameterOIDs: []uint32{23}},
				&pgproto3.Parse{Name: "second", Query: sql, ParameterOIDs: []uint32{23}},
				&pgproto3.Sync{},
			}, []pgproto3.BackendMessage{&pgproto3.ParseComplete{}, cycleReadyForQuery()})))
			require.Equal(t, 2, parseReplies)
			require.True(t, aliasRecordedBeforeReply, "second client name is missing when ParseComplete is sent")
			for _, name := range []string{"first", "second"} {
				stmt := c.session.pStmtState.FindConfirmedNamedStmtFromClientName(name)
				require.NotNil(t, stmt, "client name %q was lost across Sync", name)
				require.Equal(t, sql, stmt.GetSQLQuery())
				require.Equal(t, []uint32{23}, stmt.GetParamOIDs())
				var replies []pgproto3.BackendMessage
				if name == "second" {
					// The alias must also carry enough state to prepare on a new backend.
					h = newCycleHarness(t, false)
					c.h = h
					c.session.RemapBackend(h.backend)
					replies = append(replies, &pgproto3.ParseComplete{})
				}
				require.NoError(t, c.run(h.script(t, []pgproto3.FrontendMessage{
					&pgproto3.Describe{ObjectType: 'S', Name: name},
					&pgproto3.Bind{PreparedStatement: name, Parameters: [][]byte{[]byte("7")}},
					&pgproto3.Execute{}, &pgproto3.Sync{},
				}, append(replies,
					&pgproto3.ParameterDescription{ParameterOIDs: []uint32{23}},
					&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("n"), DataTypeOID: 23}}},
					&pgproto3.BindComplete{}, &pgproto3.DataRow{Values: [][]byte{[]byte("7")}},
					&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}, cycleReadyForQuery(),
				))))
			}
			// On a fresh connection, both aliases must share one pending Parse.
			h = newCycleHarness(t, false)
			c.h = h
			c.session.RemapBackend(h.backend)
			require.NoError(t, c.run(h.script(t, []pgproto3.FrontendMessage{
				&pgproto3.Describe{ObjectType: 'S', Name: "first"},
				&pgproto3.Bind{PreparedStatement: "second", Parameters: [][]byte{[]byte("7")}},
				&pgproto3.Sync{},
			}, []pgproto3.BackendMessage{
				&pgproto3.ParseComplete{}, &pgproto3.ParameterDescription{ParameterOIDs: []uint32{23}},
				&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("n"), DataTypeOID: 23}}},
				&pgproto3.BindComplete{}, cycleReadyForQuery(),
			})))
			require.NoError(t, c.run(h.script(t, []pgproto3.FrontendMessage{
				&pgproto3.Close{ObjectType: 'S', Name: "second"}, &pgproto3.Sync{},
			}, []pgproto3.BackendMessage{cycleReadyForQuery()})))
			require.Nil(t, c.session.pStmtState.FindConfirmedNamedStmtFromClientName("second"))
			require.NotNil(t, c.session.pStmtState.FindConfirmedNamedStmtFromClientName("first"))
			require.NoError(t, c.run(h.script(t, []pgproto3.FrontendMessage{
				&pgproto3.Parse{Name: "second", Query: "SELECT 1"}, &pgproto3.Sync{},
			}, []pgproto3.BackendMessage{&pgproto3.ParseComplete{}, cycleReadyForQuery()})))
			require.Equal(t, "SELECT 1", c.session.pStmtState.FindConfirmedNamedStmtFromClientName("second").GetSQLQuery())
		})
	}
}

// A ParseComplete for the first statement is not enough: a later error in the
// flushed pipeline must still prevent the local reply and confirmation.
func TestPipelinedParseAliasAfterError(t *testing.T) {
	for _, laterError := range []bool{false, true} {
		t.Run(fmt.Sprintf("later_error_%v", laterError), func(t *testing.T) {
			h := newCycleHarness(t, false)
			c := h.newClient()
			t.Cleanup(func() { c.session.Close(nil) })
			const sql = "SELECT 123"
			frontend := []pgproto3.FrontendMessage{&pgproto3.Parse{Name: "first", Query: "SELEC 1"}}
			backend := []pgproto3.BackendMessage{}
			if laterError {
				frontend = []pgproto3.FrontendMessage{
					&pgproto3.Parse{Name: "first", Query: sql},
					&pgproto3.Parse{Name: "bad", Query: "SELEC 1"},
				}
				backend = append(backend, &pgproto3.ParseComplete{})
			}
			duplicateSQL := "SELEC 1"
			if laterError {
				duplicateSQL = sql
			}
			frontend = append(frontend, &pgproto3.Parse{Name: "second", Query: duplicateSQL}, &pgproto3.Sync{})
			backend = append(backend, &pgproto3.ErrorResponse{Severity: "ERROR", Code: "42601", Message: "syntax error"}, cycleReadyForQuery())
			require.NoError(t, c.run(h.script(t, frontend, backend)))
			require.Nil(t, c.session.pStmtState.FindKnownNamedStmtFromClientName("second"))
			require.Equal(t, laterError, c.session.pStmtState.FindConfirmedNamedStmtFromClientName("first") != nil)
			// Recover on the same session and reuse the name with smaller, valid SQL.
			require.NoError(t, c.run(h.script(t, []pgproto3.FrontendMessage{
				&pgproto3.Parse{Name: "second", Query: "SELECT 1"}, &pgproto3.Sync{},
			}, []pgproto3.BackendMessage{&pgproto3.ParseComplete{}, cycleReadyForQuery()})))
			require.Equal(t, "SELECT 1", c.session.pStmtState.FindConfirmedNamedStmtFromClientName("second").GetSQLQuery())
		})
	}
}

func TestPipelinedParseAliasAfterBusyRemap(t *testing.T) {
	h := newCycleHarness(t, false)
	replacement := newCycleHarness(t, false)
	var c *cycleClient
	c = h.newClient(func(cfg *Config) {
		cfg.EnableTraceParameters = true
		cfg.Hooks.FrontendMessage = func(msg pgproto3.FrontendMessage) {
			if d, ok := msg.(*pgproto3.Describe); ok && d.Name == "second" {
				// Abort at Sync, before the internal Parse and Describe get replies.
				c.session.RemapBackend(replacement.backend)
			}
		}
	})
	defer c.session.Close(nil)
	require.NoError(t, c.run(h.script(t, []pgproto3.FrontendMessage{
		&pgproto3.Parse{Name: "first", Query: "SELECT 1"}, &pgproto3.Sync{},
	}, []pgproto3.BackendMessage{&pgproto3.ParseComplete{}, cycleReadyForQuery()})))
	require.NoError(t, c.run(h.script(t, []pgproto3.FrontendMessage{
		&pgproto3.Parse{Name: "second", Query: "SELECT 1"}, &pgproto3.Sync{},
	}, []pgproto3.BackendMessage{cycleReadyForQuery()})))

	c.h = newCycleHarness(t, false)
	c.session.RemapBackend(c.h.backend)
	require.NoError(t, c.run(cycleScript{frontend: encodeMessages[pgproto3.FrontendMessage](t,
		&pgproto3.Describe{ObjectType: 'S', Name: "second"}, &pgproto3.Sync{},
	)}))

	// The replacement needs a Parse for first. Its ParameterDescription
	// for the next statement must not be attributed to second.
	c.h = replacement
	require.NoError(t, c.run(replacement.script(t, []pgproto3.FrontendMessage{
		&pgproto3.Bind{PreparedStatement: "first"},
		&pgproto3.Parse{Query: "SELECT $1::int"},
		&pgproto3.Describe{ObjectType: 'S'}, &pgproto3.Sync{},
	}, []pgproto3.BackendMessage{
		&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, &pgproto3.ParseComplete{},
		&pgproto3.ParameterDescription{ParameterOIDs: []uint32{23}},
		&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("int4"), DataTypeOID: 23}}},
		cycleReadyForQuery(),
	})))
	require.Equal(t, []uint32{23}, c.session.paramTypes.unnamed)
}
