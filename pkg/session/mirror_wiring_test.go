// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// mirroredLinkCalls maps each Link method that changes what the shadow must
// replay to the Tap method that mirrors it.
var mirroredLinkCalls = map[string]string{
	"Send":        "OnSend",
	"Flush":       "OnFlushSucceeded",
	"MarkSession": "OnMarkSession",
	"Release":     "OnRelease",
}

// TestMirroredLinkCallsFeedTheTap fails if a function in this package calls
// Send, Flush, MarkSession or Release on a link field without also calling the
// matching Tap method on a mirrorTap field. The Tap sees only what the session
// reports, so a bare s.link.Send would let the shadow drift.
func TestMirroredLinkCallsFeedTheTap(t *testing.T) {
	paths, err := filepath.Glob("*.go")
	require.NoError(t, err)
	fset := token.NewFileSet()
	var violations []string
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			linkCalls := map[string]token.Pos{}
			tapCalls := map[string]bool{}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				method, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				field, ok := method.X.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				switch field.Sel.Name {
				case "link":
					if _, mirrored := mirroredLinkCalls[method.Sel.Name]; mirrored {
						linkCalls[method.Sel.Name] = call.Pos()
					}
				case "mirrorTap":
					tapCalls[method.Sel.Name] = true
				}
				return true
			})
			for name, pos := range linkCalls {
				if want := mirroredLinkCalls[name]; !tapCalls[want] {
					violations = append(violations,
						fset.Position(pos).String()+": "+fn.Name.Name+" calls link."+name+" without mirrorTap."+want)
				}
			}
		}
	}
	require.Empty(t, violations, "route sends through sendToLink and pair other link calls with their Tap method")
}
