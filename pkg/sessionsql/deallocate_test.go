// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package sessionsql

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDeallocateName(t *testing.T) {
	cases := []struct {
		sql  string
		name string // empty when DeallocateName reports false
	}{
		{"DEALLOCATE stmt", "stmt"},
		{"deallocate Stmt_1$", "stmt_1$"},
		{"  DEALLOCATE PREPARE stmt ;; \n", "stmt"},
		{`DEALLOCATE "Mixed Case"`, "Mixed Case"},
		{`DEALLOCATE PREPARE"quote""d"`, `quote"d`},
		{`DEALLOCATE "all"`, "all"},
		{"DEALLOCATE prepare", "prepare"},
		{"DEALLOCATE " + strings.Repeat("s", 63), strings.Repeat("s", 63)},

		{"DEALLOCATE ALL", ""},
		{"DEALLOCATE PREPARE all", ""},
		{"DEALLOCATE", ""},
		{"DEALLOCATE a; DEALLOCATE b", ""},
		{"DEALLOCATE a -- comment", ""},
		{"/* c */ DEALLOCATE a", ""},
		{"DEALLOCATE a b", ""},
		{"DEALLOCATE PREPARE a b", ""},
		{`"DEALLOCATE" a`, ""},
		{`DEALLOCATE ""`, ""},
		{`DEALLOCATE "a`, ""},
		{`DEALLOCATE U&"a"`, ""},
		{"DEALLOCATE é", ""},
		{"DEALLOCATE " + strings.Repeat("s", 64), ""},
		{"SELECT 1", ""},
		{"DISCARD ALL", ""},
		{"", ""},
	}
	for _, c := range cases {
		name, ok := DeallocateName(c.sql)
		assert.Equal(t, c.name != "", ok, c.sql)
		assert.Equal(t, c.name, name, c.sql)
	}
}
