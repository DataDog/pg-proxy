// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package mirror

import (
	"github.com/jackc/pgx/v5/pgproto3"

	pgproxy "github.com/DataDog/pg-proxy"
	"github.com/DataDog/pg-proxy/pkg/link"
	"github.com/DataDog/pg-proxy/pkg/query"
)

// Tap stands in front of one checkout's source link and mirrors what the
// session sends through it: Send, Flush, MarkSession and Release reach the
// source first, then Tap queues a clone or a batch boundary for asynchronous
// shadow replay.
//
// The session puts a Tap in front of a checkout only when it mirrors, and calls
// the source directly otherwise. The session owns the queue — Tap only holds a
// reference to enqueue into. One Tap per checkout (acquire to release), used
// only on the session goroutine.
type Tap struct {
	source link.Link
	q      *mirrorQueue
	tags   []string

	batchHasData bool              // any data admitted since acquire; gates the release sentinel
	flushHasData bool              // data admitted since the last flush; gates the flush sentinel
	poisoned     bool              // a message in this batch was dropped; worker must skip it whole
	marks        link.SessionMarks // what the batch may have done to session state; rides the release sentinel
}

// NewTap creates a mirroring tap in front of source, backed by q.
func NewTap(source link.Link, q *Queue, tags []string) *Tap {
	return &Tap{source: source, q: q, tags: tags}
}

// Send forwards msg to the source, then queues a clone for the shadow. The
// clone never blocks.
//
// A message the session sent only to make the source fail in place of a client
// message it rejected itself (query.ProxyErrorReply) is not queued: the shadow
// would record it as a statement, and its error would drop the shadow link for
// the rest of the batch.
func (t *Tap) Send(msg pgproto3.FrontendMessage, expectation query.ReplyExpectation) {
	t.source.Send(msg, expectation)
	if expectation == query.ProxyErrorReply {
		return
	}
	t.enqueue(msg, expectation)
}

// MirrorParse queues a Parse the session answered itself without forwarding it
// to the source.
func (t *Tap) MirrorParse(msg *pgproto3.Parse) {
	t.enqueue(msg, query.ParseReply) // Postgres replies ParseComplete; the drain must expect it
}

// enqueue queues a clone of msg for the shadow. Never blocks.
func (t *Tap) enqueue(msg pgproto3.FrontendMessage, expectation query.ReplyExpectation) {
	// A poisoned batch is already doomed (the worker skips it), so stop cloning.
	if t.poisoned || !canMirror(msg) {
		return
	}
	size := sizeOfFrontendMessage(msg) // size the original; clone only if it fits
	// message_mirrored counts only queued messages, so a drop isn't double-counted.
	// A drop is tagged by reason so a saturated global budget is distinguishable from
	// a single session outrunning its own cap.
	switch t.q.tryEnqueueFunc(size, func() mirrorItem {
		return mirrorItem{msg: cloneFrontendMessage(msg), expectation: expectation, size: size}
	}) {
	case mirrorEnqueued:
		// batch admitted data -> its flush/release sentinels are worth admitting
		t.batchHasData = true
		t.flushHasData = true
		_ = pgproxy.Metrics().Count("pg_proxy.session.message_mirrored", 1, t.tags, 1)
	case mirrorDroppedSessionCap:
		// A dropped Parse costs the worker its definition. It recovers on the next
		// transaction whose source conn lacks the statement, which re-sends one — but
		// not once every conn is warm.
		t.poison()
		_ = pgproxy.Metrics().Count("pg_proxy.session.message_mirror_dropped", 1, t.dropTag("reason:session"), 1)
	case mirrorDroppedGlobalBudget:
		t.poison()
		_ = pgproxy.Metrics().Count("pg_proxy.session.message_mirror_dropped", 1, t.dropTag("reason:global"), 1)
	}
}

// poison marks the batch so the worker skips it whole (a dropped message would
// otherwise replay a partial transaction on the shadow). The sentinel is only
// enqueued once data was admitted; a fully-dropped batch has nothing queued to skip,
// so it stays empty and its control items don't escape the byte cap.
func (t *Tap) poison() {
	if t.poisoned {
		return
	}
	t.poisoned = true
	if t.batchHasData {
		t.q.enqueueSentinel(mirrorItem{typ: mirrorPoison, size: mirrorItemOverhead})
	}
}

// dropTag returns t.tags with reason appended, copied so repeated calls never
// clobber the shared backing array.
func (t *Tap) dropTag(reason string) []string {
	return append(append([]string(nil), t.tags...), reason)
}

// Flush flushes the source, then marks the flush boundary (via enqueueSentinel),
// but only when data was buffered since the last one: an empty flush is a no-op
// on the shadow, which also coalesces repeats. A failed source flush queues
// nothing.
func (t *Tap) Flush() error {
	if err := t.source.Flush(); err != nil {
		return err
	}
	if t.flushHasData {
		t.q.enqueueSentinel(mirrorItem{typ: mirrorFlush, size: mirrorItemOverhead})
		t.flushHasData = false
	}
	return nil
}

// MarkSession forwards the marks to the source and keeps them for the batch.
// The worker sends the shadow the same messages without deciding their actions,
// so it would otherwise see no marks but the shadow's own ParameterStatus.
func (t *Tap) MarkSession(marks link.SessionMarks) {
	t.source.MarkSession(marks)
	t.marks |= marks
}

// UsesSessionMarks reports true whatever the source needs: the shadow's release
// reads the batch's marks, and its reset mode is not known until the worker
// acquires it.
func (t *Tap) UsesSessionMarks() bool { return true }

// Release marks the batch boundary so the worker returns its shadow link at the
// same ready-for-query point, with the batch's session marks, then releases the
// source. Guaranteed (enqueueSentinel) so a full queue can't strand the link or
// drop the marks, but only for a batch that admitted data (no data means no
// link was acquired).
func (t *Tap) Release() error {
	if t.batchHasData {
		t.q.enqueueSentinel(mirrorItem{typ: mirrorRelease, size: mirrorItemOverhead, marks: t.marks})
	}
	return t.source.Release()
}
