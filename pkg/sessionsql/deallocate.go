// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package sessionsql

import "strings"

// maxIdentifierLen is the longest identifier PostgreSQL keeps whole with the
// default NAMEDATALEN; it truncates longer ones.
const maxIdentifierLen = 63

// DeallocateName returns the statement name that sql deallocates when sql is a
// single DEALLOCATE [PREPARE] name statement, with optional whitespace and
// trailing semicolons. It folds an unquoted name to lower case and unescapes a
// quoted one, as PostgreSQL does. It reports false for DEALLOCATE ALL, for more
// than one statement, and for anything it does not handle exactly, such as
// comments, U&"..." names, unquoted non-ASCII names and names PostgreSQL would
// truncate. The caller then sends sql to PostgreSQL unchanged.
func DeallocateName(sql string) (string, bool) {
	sql = strings.TrimRight(sql, " \t\n\r\f\v;")
	// words holds each word as written, without the quotes of a quoted one.
	var words [3]string
	var quoted [3]bool
	count := 0
	for i := 0; ; {
		for i < len(sql) && lexClass[sql[i]] == clsSpace {
			i++
		}
		if i == len(sql) {
			break
		}
		if count == len(words) {
			return "", false
		}
		switch c := sql[i]; {
		case c == '"':
			j, ok := skipQuotedIdent(sql, i)
			if !ok || j-i == 2 {
				return "", false // unterminated, or "" (a zero-length name is an error)
			}
			words[count], quoted[count] = sql[i+1:j-1], true
			i = j
		case lexClass[c] == clsIdentStart && c < 0x80:
			j := i + 1
			for j < len(sql) && identCont[sql[j]] {
				if sql[j] >= 0x80 {
					return "", false
				}
				j++
			}
			if j < len(sql) && lexClass[sql[j]] != clsSpace && sql[j] != '"' {
				return "", false // punctuation, such as a comment or a second statement
			}
			words[count] = sql[i:j]
			i = j
		default:
			return "", false
		}
		if count == 0 && (quoted[0] || !eqFold(words[0], "deallocate")) {
			return "", false
		}
		count++
	}
	if count < 2 {
		return "", false
	}
	name, nameQuoted := words[1], quoted[1]
	if count == 3 {
		if quoted[1] || !eqFold(words[1], "prepare") {
			return "", false
		}
		name, nameQuoted = words[2], quoted[2]
	}
	if nameQuoted {
		name = strings.ReplaceAll(name, `""`, `"`)
	} else {
		if eqFold(name, "all") {
			return "", false
		}
		name = strings.ToLower(name)
	}
	if len(name) > maxIdentifierLen {
		return "", false
	}
	return name, true
}
