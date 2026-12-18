// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package sessionsql

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParsePubSub(t *testing.T) {
	long63 := strings.Repeat("a", 63)
	long70 := strings.Repeat("A", 70)

	tests := []struct {
		name   string
		sql    string
		want   []PubSubOp
		wantOK bool
	}{
		{
			name:   "simple listen",
			sql:    "LISTEN events",
			want:   []PubSubOp{{Kind: PubSubListen, Channel: "events"}},
			wantOK: true,
		},
		{
			name:   "unquoted uppercase folded to lowercase",
			sql:    "  listen   My_Channel$1 ; ",
			want:   []PubSubOp{{Kind: PubSubListen, Channel: "my_channel$1"}},
			wantOK: true,
		},
		{
			name:   "quoted preserves case",
			sql:    `LISTEN "MyChannel"`,
			want:   []PubSubOp{{Kind: PubSubListen, Channel: "MyChannel"}},
			wantOK: true,
		},
		{
			name:   "quoted with escaped quotes and spaces",
			sql:    `LISTEN "My ""Special"" Channel"`,
			want:   []PubSubOp{{Kind: PubSubListen, Channel: `My "Special" Channel`}},
			wantOK: true,
		},
		{
			name:   "unquoted truncated to 63 bytes",
			sql:    "LISTEN " + long70,
			want:   []PubSubOp{{Kind: PubSubListen, Channel: long63}},
			wantOK: true,
		},
		{
			name:   "quoted truncated to 63 bytes",
			sql:    `LISTEN "` + strings.Repeat("B", 70) + `"`,
			want:   []PubSubOp{{Kind: PubSubListen, Channel: strings.Repeat("B", 63)}},
			wantOK: true,
		},
		{
			name:   "utf8 truncation does not split rune",
			sql:    `LISTEN "` + strings.Repeat("a", 62) + "€" + `"`, // € is 3 bytes (bytes 62..64)
			want:   []PubSubOp{{Kind: PubSubListen, Channel: strings.Repeat("a", 62)}},
			wantOK: true,
		},
		{
			name:   "utf8 fits exactly 63 bytes",
			sql:    `LISTEN "` + strings.Repeat("a", 60) + "€" + `"`, // 60 + 3 = 63
			want:   []PubSubOp{{Kind: PubSubListen, Channel: strings.Repeat("a", 60) + "€"}},
			wantOK: true,
		},
		{
			name:   "unlisten channel",
			sql:    "UNLISTEN MyChan",
			want:   []PubSubOp{{Kind: PubSubUnlisten, Channel: "mychan"}},
			wantOK: true,
		},
		{
			name:   "unlisten star",
			sql:    "UNLISTEN *",
			want:   []PubSubOp{{Kind: PubSubUnlistenAll}},
			wantOK: true,
		},
		{
			name:   "unlisten star with comments and whitespace",
			sql:    "/* lead */ UNLISTEN /* mid */ * -- tail\n;",
			want:   []PubSubOp{{Kind: PubSubUnlistenAll}},
			wantOK: true,
		},
		{
			name: "multi-statement listen and unlisten with comments and empty stmts",
			sql:  "; /* /* nested */ */ LISTEN a; -- c\n LISTEN \"B\";; UNLISTEN a; UNLISTEN *;",
			want: []PubSubOp{
				{Kind: PubSubListen, Channel: "a"},
				{Kind: PubSubListen, Channel: "B"},
				{Kind: PubSubUnlisten, Channel: "a"},
				{Kind: PubSubUnlistenAll},
			},
			wantOK: true,
		},
		{
			name:   "quoted star is channel named star not unlisten all",
			sql:    `UNLISTEN "*"`,
			want:   []PubSubOp{{Kind: PubSubUnlisten, Channel: "*"}},
			wantOK: true,
		},
		// Non-pubsub and error cases (all must return false)
		{name: "empty", sql: ""},
		{name: "semicolons only", sql: ";; ;"},
		{name: "pgx ping", sql: "-- ping"},
		{name: "select", sql: "SELECT 1"},
		{name: "notify untouched", sql: "NOTIFY events, 'hello'"},
		{name: "pg_notify untouched", sql: "SELECT pg_notify('events', 'hello')"},
		{name: "listen star invalid", sql: "LISTEN *"},
		{name: "listen missing channel", sql: "LISTEN"},
		{name: "unlisten missing channel", sql: "UNLISTEN"},
		{name: "listen extra token", sql: "LISTEN a b"},
		{name: "unlisten star extra token", sql: "UNLISTEN * foo"},
		{name: "listen empty quoted ident", sql: `LISTEN ""`},
		{name: "listen unterminated quote", sql: `LISTEN "abc`},
		{name: "listen unterminated block comment", sql: `/* unclosed LISTEN a`},
		{name: "listen unicode escape ident", sql: `LISTEN U&"foo"`},
		{name: "listen numeric", sql: "LISTEN 123"},
		{name: "listen unquoted reserved keyword", sql: "LISTEN select"},
		{name: "listen quoted reserved keyword", sql: `LISTEN "select"`, want: []PubSubOp{{Kind: PubSubListen, Channel: "select"}}, wantOK: true},
		{name: "mixed with select", sql: "LISTEN a; SELECT 1"},
		{name: "mixed select then listen", sql: "SELECT 1; LISTEN a"},
		{name: "mixed begin listen commit", sql: "BEGIN; LISTEN a; COMMIT"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ParsePubSub(tc.sql)
			require.Equal(t, tc.wantOK, ok)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestParseSinglePubSub(t *testing.T) {
	op, ok := ParseSinglePubSub("LISTEN Foo;")
	require.True(t, ok)
	require.Equal(t, PubSubOp{Kind: PubSubListen, Channel: "foo"}, op)

	op, ok = ParseSinglePubSub("UNLISTEN *")
	require.True(t, ok)
	require.Equal(t, PubSubOp{Kind: PubSubUnlistenAll}, op)

	_, ok = ParseSinglePubSub("LISTEN a; LISTEN b")
	require.False(t, ok)

	_, ok = ParseSinglePubSub("SELECT 1")
	require.False(t, ok)
}

func TestQuoteIdentifier(t *testing.T) {
	require.Equal(t, `"events"`, QuoteIdentifier("events"))
	require.Equal(t, `"a""b"`, QuoteIdentifier(`a"b`))
	require.Equal(t, `"a; DROP TABLE users"`, QuoteIdentifier("a; DROP TABLE users"))
}

func TestParsePubSubZeroAllocsOnNonPubSub(t *testing.T) {
	queries := []string{
		"SELECT 1",
		"SELECT id, name FROM users WHERE id = $1",
		"INSERT INTO items (name) VALUES ($1)",
		"NOTIFY events, 'payload'",
		"BEGIN",
		"COMMIT",
		"-- ping",
		"",
	}
	for _, q := range queries {
		allocs := testing.AllocsPerRun(100, func() {
			if _, ok := ParsePubSub(q); ok {
				t.Fatalf("unexpected match for %q", q)
			}
			if _, ok := ParseSinglePubSub(q); ok {
				t.Fatalf("unexpected single match for %q", q)
			}
			if _, _, ok := ParseCloseCursor(q); ok {
				t.Fatalf("unexpected close match for %q", q)
			}
		})
		require.Zero(t, allocs, "expected 0 allocs for %q", q)
	}
}

func TestParseCloseCursor(t *testing.T) {
	tests := []struct {
		name     string
		sql      string
		wantName string
		wantAll  bool
		wantOK   bool
	}{
		{name: "close all", sql: "CLOSE ALL", wantAll: true, wantOK: true},
		{name: "close all lowercase with comments and semicolons", sql: "; /* c */ close -- x\n all ; ;", wantAll: true, wantOK: true},
		{name: "close unquoted identifier", sql: "CLOSE My_Cursor$1;", wantName: "my_cursor$1", wantOK: true},
		{name: "close quoted identifier preserves case", sql: `CLOSE "MyCursor"`, wantName: "MyCursor", wantOK: true},
		{name: "close quoted ALL is cursor name", sql: `CLOSE "ALL"`, wantName: "ALL", wantOK: true},
		{name: "close quoted escaped quotes", sql: `CLOSE "a""b"`, wantName: `a"b`, wantOK: true},
		{name: "close truncated to 63 bytes", sql: "CLOSE " + strings.Repeat("X", 70), wantName: strings.Repeat("x", 63), wantOK: true},
		// Rejections
		{name: "empty", sql: ""},
		{name: "semicolons only", sql: ";;"},
		{name: "select", sql: "SELECT 1"},
		{name: "close missing target", sql: "CLOSE"},
		{name: "close extra token", sql: "CLOSE foo bar"},
		{name: "close all extra token", sql: "CLOSE ALL foo"},
		{name: "multi-statement close", sql: "CLOSE a; CLOSE b"},
		{name: "close followed by select", sql: "CLOSE a; SELECT 1"},
		{name: "select followed by close", sql: "SELECT 1; CLOSE a"},
		{name: "close empty quoted", sql: `CLOSE ""`},
		{name: "close unterminated quote", sql: `CLOSE "abc`},
		{name: "close unterminated comment", sql: `/* unclosed CLOSE a`},
		{name: "close unicode escape", sql: `CLOSE U&"foo"`},
		{name: "close numeric", sql: "CLOSE 123"},
		{name: "close unquoted reserved keyword", sql: "CLOSE select"},
		{name: "close quoted reserved keyword", sql: `CLOSE "select"`, wantName: "select", wantOK: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			name, all, ok := ParseCloseCursor(tc.sql)
			require.Equal(t, tc.wantOK, ok)
			require.Equal(t, tc.wantAll, all)
			require.Equal(t, tc.wantName, name)
		})
	}
}
