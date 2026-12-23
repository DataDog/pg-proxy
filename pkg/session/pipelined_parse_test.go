// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"context"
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
				cfg.Observers = []Observer{funcObserver{onBackend: func(msg pgproto3.BackendMessage) {
					if _, ok := msg.(*pgproto3.ParseComplete); ok {
						parseReplies++
						if parseReplies == 2 {
							aliasRecordedBeforeReply = c.session.pStmtState.FindConfirmedNamedStmtFromClientName("second") != nil
						}
					}
				}}}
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

func TestPipelinedParseAliasInterruptedByRemap(t *testing.T) {
	second := &pgproto3.Parse{Name: "second", Query: "SELECT 1"}
	for _, tt := range []struct {
		name                string
		trigger             pgproto3.FrontendMessage
		confirmed, shutdown bool
	}{
		{"pending at Flush", &pgproto3.Flush{}, false, false},
		{"pending at Sync", &pgproto3.Sync{}, false, false},
		{"pending at Query", &pgproto3.Query{String: "SELECT 2"}, false, false},
		{"confirmed before Flush", &pgproto3.Flush{}, true, false},
		{"confirmed before Parse", second, true, false},
		{"shutdown", &pgproto3.Flush{}, false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tracer := startMockTracer(t)
			h := newCycleHarness(t, false)
			replacement := newCycleHarness(t, false)
			// Even if the replacement is shedding load, recovery must stay local.
			shed := &passthroughLoadShedder{}
			shed.active.Store(tt.confirmed)
			replacement.backend.loadShedder = shed
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var wire writeRecordingConn
			var c *cycleClient
			c = h.newClient(func(cfg *Config) {
				cfg.Context = ctx
				cfg.EnableTraceParameters = true
				wire.Conn = cfg.ClientConn
				cfg.ClientConn = &wire
				cfg.Client = pgproto3.NewBackend(&wire, &wire)
				cfg.Observers = []Observer{funcObserver{onFrontend: func(msg pgproto3.FrontendMessage) {
					switch msg.(type) {
					case *pgproto3.Describe, *pgproto3.Flush:
						c.session.RemapBackend(replacement.backend)
						if tt.shutdown {
							cancel()
						}
					}
				}}}
			})
			defer c.session.Close(nil)
			// Remap after an unanswered Describe, or after a Flush confirmed first.
			var before pgproto3.FrontendMessage = &pgproto3.Describe{ObjectType: 'S', Name: "first"}
			var want []pgproto3.BackendMessage
			if tt.confirmed {
				before = &pgproto3.Flush{}
				want = append(want, &pgproto3.ParseComplete{})
			}
			c.conn.in = encodeMessages[pgproto3.FrontendMessage](t, &pgproto3.Parse{Name: "first", Query: "SELECT 1"}, before, tt.trigger)
			h.postgres.in = encodeMessages(t, want...)
			want = append(want, buildTransactionRollbackErrorResponse())
			_, atSync := tt.trigger.(*pgproto3.Sync)
			var beforeSync int
			if !atSync && !tt.shutdown {
				require.NoError(t, c.session.ReceiveAndHandleMessage())
				beforeSync = len(wire.written)
			}
			if !atSync {
				if tt.trigger != second {
					c.conn.in = append(c.conn.in, encodeMessages(t, second)...)
				}
				c.conn.in = append(c.conn.in, encodeMessages(t, &pgproto3.Sync{})...)
			}
			want = append(want, cycleReadyForQuery())
			if tt.shutdown {
				require.NoError(t, c.session.Run())
				want = append(want, &pgproto3.ErrorResponse{Severity: "FATAL", Code: "57P01", Message: drainMessage})
			} else {
				// Allow an incorrectly forwarded Sync to finish so we can inspect the replies.
				replacement.postgres.in = replacement.script(t, nil, []pgproto3.BackendMessage{cycleReadyForQuery()}).backend
				for len(c.conn.in) > 0 {
					require.NoError(t, c.session.ReceiveAndHandleMessage())
				}
			}
			require.Equal(t, encodeMessages(t, want...), wire.written, "unexpected replies to interrupted Parses")
			if !atSync && !tt.shutdown {
				require.Equal(t, len(encodeMessages(t, want[:len(want)-1]...)), beforeSync, "ReadyForQuery must wait for Sync")
			}
			require.Empty(t, c.conn.in)
			require.False(t, c.session.DiscardUntilSync())
			require.Zero(t, replacement.backend.acquisitions.Load())
			require.Len(t, rootTags(tracer), 1)
			if !tt.confirmed {
				require.Empty(t, c.session.paramTypes.describing)
			}
			state := c.session.PreparedStatements()
			require.Equal(t, tt.confirmed, state.FindKnownNamedStmtFromClientName("first") != nil)
			require.Nil(t, state.FindKnownNamedStmtFromClientName("second"))
			if tt.shutdown {
				return
			}
			shed.active.Store(false)
			c.h = replacement
			require.NoError(t, c.run(replacement.script(t, []pgproto3.FrontendMessage{
				&pgproto3.Parse{Name: "second", Query: "SELECT 2"}, &pgproto3.Sync{},
			}, []pgproto3.BackendMessage{&pgproto3.ParseComplete{}, cycleReadyForQuery()})))
			require.NotNil(t, state.FindConfirmedNamedStmtFromClientName("second"))
		})
	}
}
