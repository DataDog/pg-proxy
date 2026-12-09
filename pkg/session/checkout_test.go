// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/pkg/link"
	"github.com/DataDog/pg-proxy/pkg/mirror"
	"github.com/DataDog/pg-proxy/pkg/query"
)

// TestCheckoutRoutesSendsThroughTheTap: a mirroring checkout sends through its
// tap, which forwards to the link; a checkout without one sends to the link
// directly.
func TestCheckoutRoutesSendsThroughTheTap(t *testing.T) {
	q := mirror.NewQueue(1<<20, nil)
	t.Cleanup(q.Close)
	backendLink := &testLink{}
	tap := mirror.NewTap(backendLink, q, nil)

	mirrored := newCheckout(backendLink, tap)
	require.Same(t, tap, mirrored.tap())
	assert.Same(t, backendLink, mirrored.bare())
	mirrored.Send(&pgproto3.Query{String: "select 1"}, query.QueryReply)
	assert.Equal(t, 1, backendLink.calls.send, "the tap forwards the send to the link")
	assert.True(t, mirrored.UsesSessionMarks(), "the shadow's release reads the marks")

	direct := newCheckout(backendLink, nil)
	assert.Nil(t, direct.tap())
	assert.Same(t, backendLink, direct.linkSender, "without mirroring, sends reach the link directly")
}

// TestCheckoutZeroHoldsNoLink: the zero checkout, and one built from a nil link
// with or without a tap, hold nothing.
func TestCheckoutZeroHoldsNoLink(t *testing.T) {
	q := mirror.NewQueue(1<<20, nil)
	t.Cleanup(q.Close)
	tap := mirror.NewTap(&testLink{}, q, nil)
	for _, c := range []checkout{{}, newCheckout(nil, nil), newCheckout(nil, tap)} {
		assert.False(t, c.held())
		assert.Nil(t, c.bare())
		assert.Nil(t, c.tap())
	}
}

// TestCheckoutIsNotALink: hooks, observers and AbortHandleFor must get the bare
// link, so a checkout must not satisfy link.Link by accident.
func TestCheckoutIsNotALink(t *testing.T) {
	_, isLink := any(checkout{}).(link.Link)
	assert.False(t, isLink)
}
