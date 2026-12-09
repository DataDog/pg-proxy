// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

//go:build integration

package integration

import (
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
)

func TestCachedParsePipelineRecovery(t *testing.T) {
	for _, first := range []struct {
		name string
		msg  pgproto3.FrontendMessage
		code string
	}{
		{"bad_parse_named", &pgproto3.Parse{Name: "bad", Query: "SELECT ("}, "42601"},
		{"bad_parse_unnamed", &pgproto3.Parse{Query: "SELECT ("}, "42601"},
		{"bad_describe_portal", &pgproto3.Describe{ObjectType: 'P', Name: "missing"}, "34000"},
		{"bad_execute_portal", &pgproto3.Execute{Portal: "missing"}, "34000"},
	} {
		t.Run(first.name, func(t *testing.T) {
			runProtocolCases(t, startProxy(t), []protocolCase{{
				name: "cached Parse after an error",
				steps: []step{
					simpleQuery("BEGIN"),
					ready(&pgproto3.Parse{Name: "warm", Query: "SELECT 1"}, &pgproto3.Sync{}),
					simpleQuery("SAVEPOINT sp"),
					ready(first.msg, &pgproto3.Parse{Name: "reuse", Query: "SELECT 1"}, &pgproto3.Sync{}),
					simpleQuery("ROLLBACK TO SAVEPOINT sp"),
					ready(&pgproto3.Parse{Name: "other", Query: "SELECT 2"}, &pgproto3.Sync{}),
					simpleQuery("COMMIT"),
					ready(&pgproto3.Bind{PreparedStatement: "other"}, &pgproto3.Execute{}, &pgproto3.Sync{}),
				},
				check: func(t testing.TB, replies [][]pgproto3.BackendMessage) {
					requireReplies(t, replies,
						[]string{"CommandComplete BEGIN", "ReadyForQuery T"},
						[]string{"ParseComplete", "ReadyForQuery T"},
						[]string{"CommandComplete SAVEPOINT", "ReadyForQuery T"},
						[]string{"ErrorResponse " + first.code, "ReadyForQuery E"},
						[]string{"CommandComplete ROLLBACK", "ReadyForQuery T"},
						[]string{"ParseComplete", "ReadyForQuery T"},
						[]string{"CommandComplete COMMIT", "ReadyForQuery I"},
						[]string{"BindComplete", "DataRow 2", "CommandComplete SELECT 1", "ReadyForQuery I"},
					)
				},
			}})
		})
	}
}
