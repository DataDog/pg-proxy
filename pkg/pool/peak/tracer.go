// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package peak

import (
	"context"
	"reflect"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Tracer returns a pgx tracer for pgx.ConnConfig.Tracer that counts the
// pool's acquires and releases in t and passes every trace event on to
// underlying, which may be nil.
//
// If underlying is the Tracer of another Tracker, that Tracker stops counting
// a pool made from this configuration, with no error: Tracer replaces it
// rather than nesting it, and the other Tracker's Snapshot does not see this
// pool's connections. Call [FromConfig] first to reuse a Tracker already
// installed.
//
// pgxpool reads the acquire and release tracers from the pool's
// configuration when the pool is created, so set the tracer before calling
// pgxpool.NewWithConfig. Replacing another Tracker's Tracer is what lets a
// caller build a new pool, with its own Tracker, from the configuration of a
// pool that has one, such as the copy pgxpool.Pool.Config returns. A pool
// already made keeps the Tracker it was made with. Nesting would
// not work: a connection carries one mark for the Tracker that counted it, so
// the inner Tracker's mark would hide the outer one's and the outer count
// would never come down. A nil *tracer is treated as no underlying tracer.
//
// The returned tracer must stay the outermost tracer in the pool's
// configuration. A tracer that wraps it hides the Tracker from [FromConfig]
// and [FromPool], and stops the count unless it forwards
// pgxpool.AcquireTracer and pgxpool.ReleaseTracer. Wrapping the tracer of a
// single connection's configuration, as a BeforeConnect hook can, does not
// affect the count.
func (t *Tracker) Tracer(underlying pgx.QueryTracer) pgx.QueryTracer {
	if existing, ok := underlying.(*tracer); ok {
		switch {
		case existing == nil:
			underlying = nil
		case existing.tracker == t:
			return existing
		default:
			underlying = existing.query
		}
	}
	tr := &tracer{tracker: t, query: underlying}
	tr.batch, _ = underlying.(pgx.BatchTracer)
	tr.copyFrom, _ = underlying.(pgx.CopyFromTracer)
	tr.prepare, _ = underlying.(pgx.PrepareTracer)
	tr.connect, _ = underlying.(pgx.ConnectTracer)
	tr.acquire, _ = underlying.(pgxpool.AcquireTracer)
	tr.release, _ = underlying.(pgxpool.ReleaseTracer)
	return tr
}

// FromConfig returns the Tracker whose Tracer is config's
// pgx.ConnConfig.Tracer, or nil if there is none.
func FromConfig(config *pgxpool.Config) *Tracker {
	if config == nil || config.ConnConfig == nil {
		return nil
	}
	if tr, ok := config.ConnConfig.Tracer.(*tracer); ok && tr != nil {
		return tr.tracker
	}
	return nil
}

// FromPool returns the Tracker installed in pool's configuration, or nil if
// there is none, as when pool is nil or a nil pointer. pool is typically a
// *pgxpool.Pool or a resizable.Resizable. Config copies the configuration, so
// call FromPool when exporting statistics, not per query.
func FromPool(pool interface{ Config() *pgxpool.Config }) *Tracker {
	if pool == nil {
		return nil
	}
	if v := reflect.ValueOf(pool); v.Kind() == reflect.Pointer && v.IsNil() {
		return nil
	}
	return FromConfig(pool.Config())
}

// tracer counts acquires and releases and forwards every pgx and pgxpool
// tracing interface to the tracer it wraps.
type tracer struct {
	tracker *Tracker

	query    pgx.QueryTracer
	batch    pgx.BatchTracer
	copyFrom pgx.CopyFromTracer
	prepare  pgx.PrepareTracer
	connect  pgx.ConnectTracer
	acquire  pgxpool.AcquireTracer
	release  pgxpool.ReleaseTracer
}

var (
	_ pgx.QueryTracer       = (*tracer)(nil)
	_ pgx.BatchTracer       = (*tracer)(nil)
	_ pgx.CopyFromTracer    = (*tracer)(nil)
	_ pgx.PrepareTracer     = (*tracer)(nil)
	_ pgx.ConnectTracer     = (*tracer)(nil)
	_ pgxpool.AcquireTracer = (*tracer)(nil)
	_ pgxpool.ReleaseTracer = (*tracer)(nil)
)

func (t *tracer) TraceAcquireStart(ctx context.Context, pool *pgxpool.Pool, data pgxpool.TraceAcquireStartData) context.Context {
	if t.acquire != nil {
		return t.acquire.TraceAcquireStart(ctx, pool, data)
	}
	return ctx
}

func (t *tracer) TraceAcquireEnd(ctx context.Context, pool *pgxpool.Pool, data pgxpool.TraceAcquireEndData) {
	if data.Err == nil && data.Conn != nil {
		t.tracker.acquired(data.Conn.PgConn().CustomData())
	}
	if t.acquire != nil {
		t.acquire.TraceAcquireEnd(ctx, pool, data)
	}
}

func (t *tracer) TraceRelease(pool *pgxpool.Pool, data pgxpool.TraceReleaseData) {
	if data.Conn != nil {
		t.tracker.released(data.Conn.PgConn().CustomData())
	}
	if t.release != nil {
		t.release.TraceRelease(pool, data)
	}
}

func (t *tracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if t.query != nil {
		return t.query.TraceQueryStart(ctx, conn, data)
	}
	return ctx
}

func (t *tracer) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	if t.query != nil {
		t.query.TraceQueryEnd(ctx, conn, data)
	}
}

func (t *tracer) TraceBatchStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	if t.batch != nil {
		return t.batch.TraceBatchStart(ctx, conn, data)
	}
	return ctx
}

func (t *tracer) TraceBatchQuery(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchQueryData) {
	if t.batch != nil {
		t.batch.TraceBatchQuery(ctx, conn, data)
	}
}

func (t *tracer) TraceBatchEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchEndData) {
	if t.batch != nil {
		t.batch.TraceBatchEnd(ctx, conn, data)
	}
}

func (t *tracer) TraceCopyFromStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceCopyFromStartData) context.Context {
	if t.copyFrom != nil {
		return t.copyFrom.TraceCopyFromStart(ctx, conn, data)
	}
	return ctx
}

func (t *tracer) TraceCopyFromEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceCopyFromEndData) {
	if t.copyFrom != nil {
		t.copyFrom.TraceCopyFromEnd(ctx, conn, data)
	}
}

func (t *tracer) TracePrepareStart(ctx context.Context, conn *pgx.Conn, data pgx.TracePrepareStartData) context.Context {
	if t.prepare != nil {
		return t.prepare.TracePrepareStart(ctx, conn, data)
	}
	return ctx
}

func (t *tracer) TracePrepareEnd(ctx context.Context, conn *pgx.Conn, data pgx.TracePrepareEndData) {
	if t.prepare != nil {
		t.prepare.TracePrepareEnd(ctx, conn, data)
	}
}

func (t *tracer) TraceConnectStart(ctx context.Context, data pgx.TraceConnectStartData) context.Context {
	if t.connect != nil {
		return t.connect.TraceConnectStart(ctx, data)
	}
	return ctx
}

func (t *tracer) TraceConnectEnd(ctx context.Context, data pgx.TraceConnectEndData) {
	if t.connect != nil {
		t.connect.TraceConnectEnd(ctx, data)
	}
}
