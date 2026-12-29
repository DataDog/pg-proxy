// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package warden

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/pkg/session"
)

type fallbackBackend struct {
	testBackend
	required bool
}

func (b fallbackBackend) SessionBackend() session.Backend { return b }
func (b fallbackBackend) ReadFallbackRequired() bool      { return b.required }

func TestClusterSessionBackendPreservesReadFallback(t *testing.T) {
	runtime := New()
	runtime.RegisterBackend("primary", fallbackBackend{required: true})
	backend, ok := runtime.GetBackend("primary")
	require.True(t, ok)
	active := session.New(session.Config{Context: context.Background(), Backend: backend.SessionBackend()})
	check := func(want bool) {
		t.Helper()
		action, err := active.DecideClientMessageAction(&pgproto3.Query{String: "SELECT 1"})
		require.NoError(t, err)
		assert.Equal(t, want, action.HandleReadFallback)
	}
	check(true)

	runtime.RegisterBackend("primary", fallbackBackend{required: false})
	check(false)
	runtime.RegisterBackend("primary", fallbackBackend{required: true})
	check(true)
	runtime.RegisterBackend("primary", testBackend{})
	check(false)
	runtime.routeBackend("primary", &future[ManagedBackend]{})
	check(false)
	runtime.RegisterBackend("primary", fallbackBackend{required: true})
	check(true)
	runtime.DeleteBackend("primary")
	check(false)
}
