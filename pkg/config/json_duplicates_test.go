// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package config

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadJSONRejectsDuplicateFields(t *testing.T) {
	for _, tc := range []struct{ name, document string }{
		{"top level", `{"proxy":{},"proxy":{}}`},
		{"nested object", `{"proxy":{"tlsRequired":true,"tlsRequired":false}}`},
		{"array element", `{"databases":[{"name":"first","name":"second"}]}`},
		{"map entry", `{"clusters":{"app":{"primary":"first"},"app":{"primary":"second"}}}`},
		{"escaped name", `{"proxy":{"tlsRequired":true,"tls\u0052equired":false}}`},
		{"credential", `{"databases":[{"password":"private-value","password":"other-private-value"}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := ReadJSON(strings.NewReader(tc.document))
			require.ErrorContains(t, err, "duplicate field")
			require.ErrorContains(t, err, "line ")
			require.ErrorContains(t, err, "column ")
			require.NotContains(t, err.Error(), "private-value")
			require.Equal(t, Config{}, cfg, "a rejected document must not return partially decoded settings")
		})
	}
}

func TestDuplicateJSONFieldLocation(t *testing.T) {
	_, err := ReadJSON(strings.NewReader("{\n  \"proxy\": {\n    \"tlsRequired\": true,\n    \"tlsRequired\": false\n  }\n}"))
	require.EqualError(t, err, "configuration JSON at line 4, column 5: duplicate field")
}

func TestReadJSONAsRejectsDuplicateFields(t *testing.T) {
	// Check arbitrary application sections and raw JSON too, rather than only
	// fields known to Config. Distinct JSON key names remain case-sensitive.
	type application struct {
		Settings json.RawMessage `json:"settings"`
	}
	for _, document := range []string{
		`{"settings":{"custom":"private-value","custom":"other-private-value"}}`,
		`{"settings":[{"nested":{"":"private-value","":"other-private-value"}}]}`,
	} {
		cfg, err := ReadJSONAs[application](strings.NewReader(document))
		require.ErrorContains(t, err, "duplicate field")
		require.NotContains(t, err.Error(), "private-value")
		require.Nil(t, cfg.Settings)
	}
	for _, document := range []string{
		`{"settings":{"one":{"key":1},"two":{"key":2}}}`,
		`{"settings":[{"key":1},{"key":2}]}`,
		`{"settings":{"key":1,"Key":2}}`,
		`{"settings":{"key":1e1000}}`,
		`{"settings":{"key":"\"key\":1,\"key\":2"}}`,
		`{"settings":[null,true,false,1,"text",{},[]]}`,
	} {
		cfg, err := ReadJSONAs[application](strings.NewReader(document))
		require.NoError(t, err, document)
		require.NotEmpty(t, cfg.Settings)
	}
}
