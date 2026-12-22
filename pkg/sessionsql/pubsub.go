// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package sessionsql

import (
	"strings"
	"unicode/utf8"
)

// MaxIdentifierLen is PostgreSQL's NAMEDATALEN - 1 (63 bytes).
// Identifiers longer than this are truncated on a UTF-8 character boundary.
const MaxIdentifierLen = 63

// PubSubKind identifies a LISTEN or UNLISTEN statement.
type PubSubKind uint8

const (
	// PubSubListen represents LISTEN <channel>.
	PubSubListen PubSubKind = iota + 1
	// PubSubUnlisten represents UNLISTEN <channel>.
	PubSubUnlisten
	// PubSubUnlistenAll represents UNLISTEN *.
	PubSubUnlistenAll
)

// PubSubOp is one parsed LISTEN or UNLISTEN statement with a PostgreSQL-normalized
// channel name (empty for PubSubUnlistenAll).
type PubSubOp struct {
	Kind    PubSubKind
	Channel string
}

// ParsePubSub parses sql if and only if every non-empty statement in sql is a
// valid LISTEN <ident>, UNLISTEN <ident>, or UNLISTEN * statement.
//
// It returns (nil, false) with zero allocations for any SQL that does not start
// with LISTEN or UNLISTEN, as well as for empty queries, mixed multi-statement
// queries, syntax errors, or unterminated comments/identifiers (which fall
// through to PostgreSQL for authoritative error reporting).
func ParsePubSub(sql string) ([]PubSubOp, bool) {
	n := len(sql)
	var ops []PubSubOp

	for i := 0; i < n; {
		next, ok := skipSpaceAndComments(sql, i)
		if !ok {
			return nil, false
		}
		i = next
		if i >= n {
			break
		}
		if sql[i] == ';' {
			i++
			continue
		}

		op, end, ok := parseOnePubSubStmt(sql, i)
		if !ok {
			return nil, false
		}
		ops = append(ops, op)
		i = end
	}

	if len(ops) == 0 {
		return nil, false
	}
	return ops, true
}

// ParseSinglePubSub parses sql if and only if it contains exactly one
// LISTEN <ident>, UNLISTEN <ident>, or UNLISTEN * statement (appropriate for
// the extended query protocol's Parse message).
//
// It performs zero allocations when sql is not a LISTEN/UNLISTEN statement.
func ParseSinglePubSub(sql string) (PubSubOp, bool) {
	n := len(sql)
	var found PubSubOp
	hasFound := false

	for i := 0; i < n; {
		next, ok := skipSpaceAndComments(sql, i)
		if !ok {
			return PubSubOp{}, false
		}
		i = next
		if i >= n {
			break
		}
		if sql[i] == ';' {
			i++
			continue
		}
		if hasFound {
			return PubSubOp{}, false
		}
		op, end, ok := parseOnePubSubStmt(sql, i)
		if !ok {
			return PubSubOp{}, false
		}
		found = op
		hasFound = true
		i = end
	}

	if !hasFound {
		return PubSubOp{}, false
	}
	return found, true
}

// ParseCloseCursor parses sql if and only if it is a standalone CLOSE ALL or
// CLOSE <ident> statement (skipping leading/trailing whitespace, comments, and
// empty semicolons). Extra tokens or multi-statement queries return ok=false.
//
// It performs zero allocations when the first word is not CLOSE.
func ParseCloseCursor(sql string) (name string, all bool, ok bool) {
	n := len(sql)
	i := 0
	for i < n {
		next, valid := skipSpaceAndComments(sql, i)
		if !valid {
			return "", false, false
		}
		i = next
		if i >= n {
			return "", false, false
		}
		if sql[i] == ';' {
			i++
			continue
		}
		break
	}

	if i >= n || lexClass[sql[i]] != clsIdentStart {
		return "", false, false
	}
	j := i + 1
	for j < n && identCont[sql[j]] {
		j++
	}
	if !eqFold(sql[i:j], "close") {
		return "", false, false
	}

	i, valid := skipSpaceAndComments(sql, j)
	if !valid || i >= n {
		return "", false, false
	}

	switch {
	case sql[i] == '"':
		end, valid := skipQuotedIdent(sql, i)
		if !valid {
			return "", false, false
		}
		raw := sql[i+1 : end-1]
		if len(raw) == 0 {
			return "", false, false
		}
		name = NormalizeIdentifier(raw, true)
		i = end
	case lexClass[sql[i]] == clsIdentStart:
		end := i + 1
		for end < n && identCont[sql[end]] {
			end++
		}
		// Reject U&"..." Unicode-escaped identifiers so PostgreSQL handles them.
		if end-i == 1 && (sql[i] == 'U' || sql[i] == 'u') && end+1 < n && sql[end] == '&' && sql[end+1] == '"' {
			return "", false, false
		}
		raw := sql[i:end]
		if eqFold(raw, "all") {
			all = true
		} else {
			normalized := NormalizeIdentifier(raw, false)
			if isDisallowedUnquotedChannel(normalized) {
				return "", false, false
			}
			name = normalized
		}
		i = end
	default:
		return "", false, false
	}

	i, valid = skipSpaceAndComments(sql, i)
	if !valid {
		return "", false, false
	}
	if i < n {
		if sql[i] != ';' {
			return "", false, false
		}
		for i < n {
			i, valid = skipSpaceAndComments(sql, i)
			if !valid {
				return "", false, false
			}
			if i >= n {
				break
			}
			if sql[i] != ';' {
				return "", false, false
			}
			i++
		}
	}

	return name, all, true
}

// parseOnePubSubStmt parses a single LISTEN/UNLISTEN statement starting at i
// (which must not be whitespace, comment, or ';') through its terminating ';'
// or end of string.
func parseOnePubSubStmt(sql string, i int) (PubSubOp, int, bool) {
	n := len(sql)
	if lexClass[sql[i]] != clsIdentStart {
		return PubSubOp{}, 0, false
	}
	j := i + 1
	for j < n && identCont[sql[j]] {
		j++
	}
	keyword := sql[i:j]
	var kind PubSubKind
	switch {
	case eqFold(keyword, "listen"):
		kind = PubSubListen
	case eqFold(keyword, "unlisten"):
		kind = PubSubUnlisten
	default:
		return PubSubOp{}, 0, false
	}

	// Skip whitespace and comments between keyword and target.
	i, ok := skipSpaceAndComments(sql, j)
	if !ok || i >= n {
		return PubSubOp{}, 0, false
	}

	var channel string
	switch {
	case kind == PubSubUnlisten && sql[i] == '*':
		kind = PubSubUnlistenAll
		i++
	case sql[i] == '"':
		end, ok := skipQuotedIdent(sql, i)
		if !ok {
			return PubSubOp{}, 0, false
		}
		raw := sql[i+1 : end-1]
		if len(raw) == 0 {
			// Zero-length delimited identifier is a syntax error in PostgreSQL.
			return PubSubOp{}, 0, false
		}
		channel = NormalizeIdentifier(raw, true)
		i = end
	case lexClass[sql[i]] == clsIdentStart:
		end := i + 1
		for end < n && identCont[sql[end]] {
			end++
		}
		// Reject U&"..." Unicode-escaped identifiers so PostgreSQL handles them.
		if end-i == 1 && (sql[i] == 'U' || sql[i] == 'u') && end+1 < n && sql[end] == '&' && sql[end+1] == '"' {
			return PubSubOp{}, 0, false
		}
		normalized := NormalizeIdentifier(sql[i:end], false)
		// In PostgreSQL gram.y, LISTEN/UNLISTEN target is ColId, which excludes
		// reserved and type_func_name keywords unless double-quoted.
		if isDisallowedUnquotedChannel(normalized) {
			return PubSubOp{}, 0, false
		}
		channel = normalized
		i = end
	default:
		return PubSubOp{}, 0, false
	}

	// After the channel (or '*'), only whitespace, comments, and EOF or ';' are valid.
	i, ok = skipSpaceAndComments(sql, i)
	if !ok {
		return PubSubOp{}, 0, false
	}
	if i < n {
		if sql[i] != ';' {
			return PubSubOp{}, 0, false
		}
		i++
	}
	return PubSubOp{Kind: kind, Channel: channel}, i, true
}

// skipSpaceAndComments advances past whitespace, -- line comments, and nested
// /* ... */ block comments. Returns ok=false on an unterminated block comment.
func skipSpaceAndComments(sql string, i int) (int, bool) {
	n := len(sql)
	for i < n {
		switch lexClass[sql[i]] {
		case clsSpace:
			i++
		case clsDash:
			if i+1 < n && sql[i+1] == '-' {
				i = skipLineComment(sql, i+2)
				continue
			}
			return i, true
		case clsSlash:
			if i+1 < n && sql[i+1] == '*' {
				j, ok := skipBlockComment(sql, i)
				if !ok {
					return n, false
				}
				i = j
				continue
			}
			return i, true
		default:
			return i, true
		}
	}
	return i, true
}

// NormalizeIdentifier applies PostgreSQL identifier normalization:
//   - unquoted identifiers fold ASCII uppercase letters ('A'-'Z') to lowercase
//   - quoted identifiers preserve case and unescape doubled quotes ("") to (")
//   - both forms are truncated to MaxIdentifierLen (63) bytes on a UTF-8 boundary
func NormalizeIdentifier(raw string, quoted bool) string {
	var s string
	if quoted {
		s = strings.ReplaceAll(raw, `""`, `"`)
	} else {
		s = foldASCIILower(raw)
	}
	return TruncateIdentifier(s)
}

// TruncateIdentifier truncates s to at most MaxIdentifierLen (63) bytes without
// splitting a multi-byte UTF-8 sequence, matching PostgreSQL's truncate_identifier.
func TruncateIdentifier(s string) string {
	if len(s) <= MaxIdentifierLen {
		return s
	}
	end := MaxIdentifierLen
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

// QuoteIdentifier wraps an already-normalized identifier in double quotes with
// internal double quotes escaped, safe for interpolation in LISTEN/UNLISTEN SQL.
func QuoteIdentifier(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

func foldASCIILower(s string) string {
	hasUpper := false
	for i := range len(s) {
		if s[i] >= 'A' && s[i] <= 'Z' {
			hasUpper = true
			break
		}
	}
	if !hasUpper {
		return s
	}
	b := make([]byte, len(s))
	for i := range len(s) {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		b[i] = c
	}
	return string(b)
}

// disallowedUnquotedChannelKeywords holds PostgreSQL reserved_keyword and
// type_func_name_keyword tokens that are not valid unquoted ColId targets for
// LISTEN/UNLISTEN (they require double quotes to be used as channel names).
var disallowedUnquotedChannelKeywords = map[string]struct{}{
	"all": {}, "analyse": {}, "analyze": {}, "and": {}, "any": {}, "array": {},
	"as": {}, "asc": {}, "asymmetric": {}, "authorization": {}, "binary": {},
	"both": {}, "case": {}, "cast": {}, "check": {}, "collate": {}, "collation": {},
	"column": {}, "concurrently": {}, "constraint": {}, "create": {}, "cross": {},
	"current_catalog": {}, "current_date": {}, "current_role": {}, "current_schema": {},
	"current_time": {}, "current_timestamp": {}, "current_user": {}, "default": {},
	"deferrable": {}, "desc": {}, "distinct": {}, "do": {}, "else": {}, "end": {},
	"except": {}, "false": {}, "fetch": {}, "for": {}, "foreign": {}, "freeze": {},
	"from": {}, "full": {}, "grant": {}, "group": {}, "having": {}, "ilike": {},
	"in": {}, "initially": {}, "inner": {}, "intersect": {}, "into": {}, "is": {},
	"isnull": {}, "join": {}, "lateral": {}, "leading": {}, "left": {}, "like": {},
	"limit": {}, "localtime": {}, "localtimestamp": {}, "natural": {}, "not": {},
	"notnull": {}, "null": {}, "offset": {}, "on": {}, "only": {}, "or": {},
	"order": {}, "outer": {}, "overlaps": {}, "placing": {}, "primary": {},
	"references": {}, "returning": {}, "right": {}, "select": {}, "session_user": {},
	"similar": {}, "some": {}, "symmetric": {}, "system_user": {}, "table": {},
	"tablesample": {}, "then": {}, "to": {}, "trailing": {}, "true": {}, "union": {},
	"unique": {}, "user": {}, "using": {}, "variadic": {}, "verbose": {}, "when": {},
	"where": {}, "window": {}, "with": {},
}

func isDisallowedUnquotedChannel(lower string) bool {
	_, disallowed := disallowedUnquotedChannelKeywords[lower]
	return disallowed
}
