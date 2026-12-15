// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package main

import (
	"fmt"
	"runtime/debug"
	"strings"
)

// versionString describes the binary for -version from the build information
// the go command records. The module version is the release tag when built
// from a clean tagged checkout or installed with go install at a tag, a
// pseudo-version for other commits, and "(devel)" when no version control
// information was available. A "+dirty" suffix marks uncommitted changes.
func versionString(info *debug.BuildInfo) string {
	if info == nil {
		return "pg-proxy (no build information)"
	}
	version := info.Main.Version
	if version == "" {
		version = "(devel)"
	}
	var details []string
	for _, setting := range info.Settings {
		if setting.Key == "vcs.revision" {
			details = append(details, "commit "+setting.Value)
		}
	}
	details = append(details, info.GoVersion)
	return fmt.Sprintf("pg-proxy %s (%s)", version, strings.Join(details, ", "))
}
