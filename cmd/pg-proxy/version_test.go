// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package main

import (
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVersionString(t *testing.T) {
	for _, test := range []struct {
		name string
		info *debug.BuildInfo
		want string
	}{
		{
			name: "release tag",
			info: &debug.BuildInfo{
				GoVersion: "go1.26.10",
				Main:      debug.Module{Path: "github.com/DataDog/pg-proxy", Version: "v0.2.0"},
				Settings: []debug.BuildSetting{
					{Key: "vcs", Value: "git"},
					{Key: "vcs.revision", Value: "82214e39a5ac0e0f4a3c0d1b2e3f4a5b6c7d8e9f"},
					{Key: "vcs.modified", Value: "false"},
				},
			},
			want: "pg-proxy v0.2.0 (commit 82214e39a5ac0e0f4a3c0d1b2e3f4a5b6c7d8e9f, go1.26.10)",
		},
		{
			name: "go install without version control information",
			info: &debug.BuildInfo{
				GoVersion: "go1.26.10",
				Main:      debug.Module{Path: "github.com/DataDog/pg-proxy", Version: "v0.2.0"},
			},
			want: "pg-proxy v0.2.0 (go1.26.10)",
		},
		{
			name: "no version",
			info: &debug.BuildInfo{GoVersion: "go1.26.10"},
			want: "pg-proxy (devel) (go1.26.10)",
		},
		{
			name: "no build information",
			want: "pg-proxy (no build information)",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, versionString(test.info))
		})
	}
}

func TestVersionFlagSkipsConfig(t *testing.T) {
	cfg, err := parseConfig([]string{"-version"})
	require.NoError(t, err)
	require.Equal(t, config{showVersion: true}, cfg)
	_, err = parseConfig([]string{"-version", "extra"})
	require.EqualError(t, err, "unexpected positional arguments")
}
