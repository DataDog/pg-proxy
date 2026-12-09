// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package mirror

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/pkg/link"
	"github.com/DataDog/pg-proxy/pkg/query"
)

// queueCapRoomy is a session byte cap large enough that nothing is dropped, for the
// tests whose subject is not admission control.
const queueCapRoomy = 1 << 20 // 1 MiB

// queuedTypes snapshots the item types currently queued, in FIFO order, without
// draining (dequeue would block on an empty queue and close would drop the tail).
func queuedTypes(q *mirrorQueue) []mirrorItemType {
	q.mu.Lock()
	defer q.mu.Unlock()
	types := make([]mirrorItemType, len(q.items))
	for i, it := range q.items {
		types[i] = it.typ
	}
	return types
}

// newTestTap returns a Tap backed by q in front of a fake source link.
func newTestTap(q *mirrorQueue) (*Tap, *fakeShadowLink) {
	source := &fakeShadowLink{}
	return NewTap(source, q, nil), source
}

// TestTap_ForwardsToSource: every call reaches the source link, so a mirroring
// checkout behaves like the bare link for the client.
func TestTap_ForwardsToSource(t *testing.T) {
	q := newMirrorQueue(queueCapRoomy, nil)
	tap, source := newTestTap(q)

	msg := &pgproto3.Query{String: "x"}
	tap.Send(msg, query.QueryReply)
	tap.MarkSession(link.MarkClientSQL)
	require.NoError(t, tap.Flush())
	require.NoError(t, tap.Release())

	assert.Equal(t, []pgproto3.FrontendMessage{msg}, source.sent)
	assert.Equal(t, link.MarkClientSQL, source.marks)
	assert.Equal(t, 1, source.flushes)
	assert.Equal(t, 1, source.releases)
}

// TestTap_DataBatchEnqueuesBoundaries: a batch that admits data enqueues
// its flush and release sentinels in order.
func TestTap_DataBatchEnqueuesBoundaries(t *testing.T) {
	q := newMirrorQueue(queueCapRoomy, nil)
	tap, _ := newTestTap(q)

	tap.Send(&pgproto3.Query{String: "x"}, query.QueryReply)
	require.NoError(t, tap.Flush())
	require.NoError(t, tap.Release())

	assert.Equal(t, []mirrorItemType{mirrorMsg, mirrorFlush, mirrorRelease}, queuedTypes(q))
}

// TestTap_CoalescesEmptyFlush: a flush with no data buffered since the
// last one is skipped (an empty flush is a no-op on the shadow), but a flush after
// fresh data is enqueued again.
func TestTap_CoalescesEmptyFlush(t *testing.T) {
	q := newMirrorQueue(queueCapRoomy, nil)
	tap, _ := newTestTap(q)

	tap.Send(&pgproto3.Query{String: "x"}, query.QueryReply)
	require.NoError(t, tap.Flush()) // has data -> enqueued
	require.NoError(t, tap.Flush()) // no new data -> coalesced away
	tap.Send(&pgproto3.Query{String: "y"}, query.QueryReply)
	require.NoError(t, tap.Flush()) // fresh data -> enqueued again

	assert.Equal(t, []mirrorItemType{mirrorMsg, mirrorFlush, mirrorMsg, mirrorFlush}, queuedTypes(q))
}

// TestTap_FailedFlushQueuesNoBoundary: a source flush that fails returns its
// error and queues no flush sentinel, since the source never sent the batch.
func TestTap_FailedFlushQueuesNoBoundary(t *testing.T) {
	q := newMirrorQueue(queueCapRoomy, nil)
	tap, source := newTestTap(q)
	source.flushErr = errors.New("source flush failed")

	tap.Send(&pgproto3.Query{String: "x"}, query.QueryReply)
	require.ErrorIs(t, tap.Flush(), source.flushErr)

	assert.Equal(t, []mirrorItemType{mirrorMsg}, queuedTypes(q))
}

// TestTap_EmptyBatchEnqueuesNothing: a batch that sends no mirrorable data
// and drops nothing (so it isn't poisoned) never makes the worker acquire a link, so
// its flush and release sentinels are skipped and nothing is queued.
func TestTap_EmptyBatchEnqueuesNothing(t *testing.T) {
	q := newMirrorQueue(queueCapRoomy, nil)
	tap, _ := newTestTap(q)

	require.NoError(t, tap.Flush()) // no data buffered
	require.NoError(t, tap.Release())

	assert.Empty(t, queuedTypes(q), "an empty, unpoisoned batch must not queue sentinels")
}

// TestTap_ReleaseGuaranteedWhenFull: once a batch has admitted data, its
// release sentinel is admitted even though the queue is full — this is the fix for
// the stranded-shadow-link boomerang. The queue is intentionally left over its cap.
func TestTap_ReleaseGuaranteedWhenFull(t *testing.T) {
	dataCost := sizeOfFrontendMessage(&pgproto3.Query{String: "x"}) + mirrorItemStructOverhead
	q := newMirrorQueue(dataCost, nil) // room for the data message, none for the sentinel
	tap, _ := newTestTap(q)

	tap.Send(&pgproto3.Query{String: "x"}, query.QueryReply)
	require.NoError(t, tap.Release())

	assert.Equal(t, []mirrorItemType{mirrorMsg, mirrorRelease}, queuedTypes(q))
	bytes, dropped := q.stats()
	assert.Greater(t, bytes, dataCost, "the guaranteed sentinel pushes the queue over its cap")
	assert.Zero(t, dropped, "the sentinel is admitted, not dropped")
}

// TestTap_DropPoisonsBatch: a dropped message enqueues a guaranteed poison
// sentinel (once per batch) so the worker skips the whole batch, and the release
// still follows so the skip resets.
func TestTap_DropPoisonsBatch(t *testing.T) {
	dataCost := sizeOfFrontendMessage(&pgproto3.Query{String: "x"}) + mirrorItemStructOverhead
	q := newMirrorQueue(dataCost, nil) // room for one data message only
	tap, _ := newTestTap(q)

	tap.Send(&pgproto3.Query{String: "x"}, query.QueryReply) // admitted
	tap.Send(&pgproto3.Query{String: "y"}, query.QueryReply) // dropped -> poison
	tap.Send(&pgproto3.Query{String: "z"}, query.QueryReply) // dropped -> already poisoned, no second poison
	require.NoError(t, tap.Release())

	assert.Equal(t, []mirrorItemType{mirrorMsg, mirrorPoison, mirrorRelease}, queuedTypes(q))
}

// TestTap_DataLessPoisonedBatchEnqueuesNothing: a batch whose messages were
// all dropped never made the worker acquire a link, so there is nothing to skip or
// release. It queues no control items, keeping guaranteed sentinels bounded by the
// byte cap even under a flood of dropped batches.
func TestTap_DataLessPoisonedBatchEnqueuesNothing(t *testing.T) {
	q := newMirrorQueue(1, nil) // smaller than any item, so every data message drops
	tap, _ := newTestTap(q)

	tap.Send(&pgproto3.Query{String: "x"}, query.QueryReply) // dropped -> poisoned, nothing queued
	tap.Send(&pgproto3.Query{String: "y"}, query.QueryReply) // poisoned -> not even cloned
	require.NoError(t, tap.Release())

	assert.Empty(t, queuedTypes(q), "a fully-dropped batch must not force control items past the cap")
}

// TestTap_MirrorParseEnqueuesWithParseReply verifies that a Parse the
// session did not forward reaches the queue with the ParseReply expectation
// the worker's drain needs, and never reaches the source.
func TestTap_MirrorParseEnqueuesWithParseReply(t *testing.T) {
	q := newMirrorQueue(queueCapRoomy, nil)
	tap, source := newTestTap(q)

	tap.MirrorParse(&pgproto3.Parse{Name: "s1", Query: "select 1"})
	require.NoError(t, tap.Flush())

	assert.Empty(t, source.sent, "the session answered the Parse itself")
	assert.Equal(t, []mirrorItemType{mirrorMsg, mirrorFlush}, queuedTypes(q))
	it, ok := q.dequeue()
	assert.True(t, ok)
	assert.Equal(t, query.ParseReply, it.expectation)
	assert.IsType(t, &pgproto3.Parse{}, it.msg)
}

// TestTap_SkipsProxyErrorMessage: the Parse the session sends only so that
// the source fails reaches the source, but not the shadow.
func TestTap_SkipsProxyErrorMessage(t *testing.T) {
	q := newMirrorQueue(queueCapRoomy, nil)
	tap, source := newTestTap(q)

	msg := &pgproto3.Parse{Name: "pg_proxy_local_error", Query: "SELECT 1 UNION ALL SELECT 1, 2"}
	tap.Send(msg, query.ProxyErrorReply)
	require.NoError(t, tap.Flush())
	require.NoError(t, tap.Release())

	assert.Equal(t, []pgproto3.FrontendMessage{msg}, source.sent)
	assert.Empty(t, queuedTypes(q))
}

// TestTap_UsesSessionMarksWhateverTheSource: the shadow's release reads the
// marks, so a mirroring checkout needs them even when the source does not.
func TestTap_UsesSessionMarksWhateverTheSource(t *testing.T) {
	tap, source := newTestTap(newMirrorQueue(queueCapRoomy, nil))
	source.ignoreMarks = true

	require.False(t, source.UsesSessionMarks())
	assert.True(t, tap.UsesSessionMarks())
}

// TestTap_ReleaseCarriesSessionMarks: marks ride the release sentinel, so the
// worker can mark the shadow link that replayed them.
func TestTap_ReleaseCarriesSessionMarks(t *testing.T) {
	q := newMirrorQueue(queueCapRoomy, nil)
	tap, _ := newTestTap(q)

	tap.MarkSession(link.MarkClientSQL)
	tap.Send(&pgproto3.Query{String: "SET search_path = app"}, query.QueryReply)
	require.NoError(t, tap.Flush())
	require.NoError(t, tap.Release())

	require.Equal(t, []mirrorItemType{mirrorMsg, mirrorFlush, mirrorRelease}, queuedTypes(q))
	assert.Equal(t, link.MarkClientSQL, q.items[2].marks)
}
