// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package peak

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type ctxKey struct{}

// recordingTracer implements every pgx and pgxpool tracing interface and
// records which methods ran.
type recordingTracer struct{ calls []string }

func (r *recordingTracer) mark(ctx context.Context, name string) context.Context {
	r.calls = append(r.calls, name)
	if ctx == nil {
		return nil
	}
	return context.WithValue(ctx, ctxKey{}, name)
}

func (r *recordingTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return r.mark(ctx, "QueryStart")
}
func (r *recordingTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	r.mark(ctx, "QueryEnd")
}
func (r *recordingTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return r.mark(ctx, "BatchStart")
}
func (r *recordingTracer) TraceBatchQuery(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchQueryData) {
	r.mark(ctx, "BatchQuery")
}
func (r *recordingTracer) TraceBatchEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchEndData) {
	r.mark(ctx, "BatchEnd")
}
func (r *recordingTracer) TraceCopyFromStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceCopyFromStartData) context.Context {
	return r.mark(ctx, "CopyFromStart")
}
func (r *recordingTracer) TraceCopyFromEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceCopyFromEndData) {
	r.mark(ctx, "CopyFromEnd")
}
func (r *recordingTracer) TracePrepareStart(ctx context.Context, _ *pgx.Conn, _ pgx.TracePrepareStartData) context.Context {
	return r.mark(ctx, "PrepareStart")
}
func (r *recordingTracer) TracePrepareEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TracePrepareEndData) {
	r.mark(ctx, "PrepareEnd")
}
func (r *recordingTracer) TraceConnectStart(ctx context.Context, _ pgx.TraceConnectStartData) context.Context {
	return r.mark(ctx, "ConnectStart")
}
func (r *recordingTracer) TraceConnectEnd(ctx context.Context, _ pgx.TraceConnectEndData) {
	r.mark(ctx, "ConnectEnd")
}
func (r *recordingTracer) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	return r.mark(ctx, "AcquireStart")
}
func (r *recordingTracer) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireEndData) {
	r.mark(ctx, "AcquireEnd")
}
func (r *recordingTracer) TraceRelease(_ *pgxpool.Pool, _ pgxpool.TraceReleaseData) {
	r.mark(nil, "Release")
}

// queryOnlyTracer implements only pgx.QueryTracer.
type queryOnlyTracer struct{ queries int }

func (q *queryOnlyTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	q.queries++
	return ctx
}
func (*queryOnlyTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestTracerForwardsEveryInterface(t *testing.T) {
	underlying := &recordingTracer{}
	tr := New().Tracer(underlying).(*tracer)
	ctx := context.Background()

	started := []context.Context{
		tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{}),
		tr.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{}),
		tr.TraceCopyFromStart(ctx, nil, pgx.TraceCopyFromStartData{}),
		tr.TracePrepareStart(ctx, nil, pgx.TracePrepareStartData{}),
		tr.TraceConnectStart(ctx, pgx.TraceConnectStartData{}),
		tr.TraceAcquireStart(ctx, nil, pgxpool.TraceAcquireStartData{}),
	}
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})
	tr.TraceBatchQuery(ctx, nil, pgx.TraceBatchQueryData{})
	tr.TraceBatchEnd(ctx, nil, pgx.TraceBatchEndData{})
	tr.TraceCopyFromEnd(ctx, nil, pgx.TraceCopyFromEndData{})
	tr.TracePrepareEnd(ctx, nil, pgx.TracePrepareEndData{})
	tr.TraceConnectEnd(ctx, pgx.TraceConnectEndData{})
	tr.TraceAcquireEnd(ctx, nil, pgxpool.TraceAcquireEndData{})
	tr.TraceRelease(nil, pgxpool.TraceReleaseData{})

	assert.Equal(t, []string{
		"QueryStart", "BatchStart", "CopyFromStart", "PrepareStart", "ConnectStart", "AcquireStart",
		"QueryEnd", "BatchQuery", "BatchEnd", "CopyFromEnd", "PrepareEnd", "ConnectEnd", "AcquireEnd", "Release",
	}, underlying.calls)
	for _, got := range started {
		assert.NotNil(t, got.Value(ctxKey{}), "a start event must return the underlying tracer's context")
	}
}

func TestTracerIgnoresFailedAcquireAndMissingConnection(t *testing.T) {
	tracker := New()
	tr := tracker.Tracer(nil).(*tracer)
	tr.TraceAcquireEnd(context.Background(), nil, pgxpool.TraceAcquireEndData{Err: context.DeadlineExceeded})
	tr.TraceAcquireEnd(context.Background(), nil, pgxpool.TraceAcquireEndData{})
	tr.TraceRelease(nil, pgxpool.TraceReleaseData{})
	assert.Equal(t, Snapshot{}, tracker.Snapshot())
}

func TestTracerWithoutUnderlyingIsNoop(t *testing.T) {
	tr := New().Tracer(nil).(*tracer)
	ctx := context.Background()
	assert.Equal(t, ctx, tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{}))
	assert.Equal(t, ctx, tr.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{}))
	assert.Equal(t, ctx, tr.TraceCopyFromStart(ctx, nil, pgx.TraceCopyFromStartData{}))
	assert.Equal(t, ctx, tr.TracePrepareStart(ctx, nil, pgx.TracePrepareStartData{}))
	assert.Equal(t, ctx, tr.TraceConnectStart(ctx, pgx.TraceConnectStartData{}))
	assert.Equal(t, ctx, tr.TraceAcquireStart(ctx, nil, pgxpool.TraceAcquireStartData{}))
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})
	tr.TraceBatchQuery(ctx, nil, pgx.TraceBatchQueryData{})
	tr.TraceBatchEnd(ctx, nil, pgx.TraceBatchEndData{})
	tr.TraceCopyFromEnd(ctx, nil, pgx.TraceCopyFromEndData{})
	tr.TracePrepareEnd(ctx, nil, pgx.TracePrepareEndData{})
	tr.TraceConnectEnd(ctx, pgx.TraceConnectEndData{})
	tr.TraceAcquireEnd(ctx, nil, pgxpool.TraceAcquireEndData{})
	tr.TraceRelease(nil, pgxpool.TraceReleaseData{})
}

func TestTracerForwardsOnlyImplementedInterfaces(t *testing.T) {
	underlying := &queryOnlyTracer{}
	tr := New().Tracer(underlying).(*tracer)
	ctx := context.Background()
	tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{})
	assert.Equal(t, ctx, tr.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{}))
	tr.TraceAcquireEnd(ctx, nil, pgxpool.TraceAcquireEndData{})
	assert.Equal(t, 1, underlying.queries)
}

func TestTracerReplacesAnotherTrackersTracer(t *testing.T) {
	underlying := &queryOnlyTracer{}
	first, second := New(), New()
	firstTracer := first.Tracer(underlying)

	assert.Same(t, firstTracer, first.Tracer(firstTracer), "installing the same Tracker twice must not nest")

	secondTracer := second.Tracer(firstTracer).(*tracer)
	assert.Same(t, second, secondTracer.tracker)
	assert.Same(t, underlying, secondTracer.query, "the replaced Tracer's underlying tracer must be kept")
}

func TestTracerTreatsNilTracerAsNoUnderlying(t *testing.T) {
	tracker := New()
	tr := tracker.Tracer((*tracer)(nil)).(*tracer)
	assert.Same(t, tracker, tr.tracker)
	assert.Nil(t, tr.query)
	ctx := context.Background()
	assert.Equal(t, ctx, tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{}))
}

func TestFromConfigAndPool(t *testing.T) {
	config, err := pgxpool.ParseConfig("postgres://app@db.example.com/app_db")
	require.NoError(t, err)
	assert.Nil(t, FromConfig(config), "no Tracker installed")
	assert.Nil(t, FromConfig(nil))
	assert.Nil(t, FromConfig(&pgxpool.Config{}))
	assert.Nil(t, FromPool(nil))
	assert.Nil(t, FromPool((*pgxpool.Pool)(nil)), "a nil pool pointer has no Tracker")
	assert.Nil(t, FromPool((*configuredPointer)(nil)), "a nil pointer of any pool type has no Tracker")

	config.ConnConfig.Tracer = (*tracer)(nil)
	assert.Nil(t, FromConfig(config), "a nil tracer has no Tracker")

	config.ConnConfig.Tracer = &queryOnlyTracer{}
	assert.Nil(t, FromConfig(config), "another tracer is not a Tracker")

	tracker := New()
	config.ConnConfig.Tracer = tracker.Tracer(config.ConnConfig.Tracer)
	assert.Same(t, tracker, FromConfig(config))
	assert.Same(t, tracker, FromConfig(config.Copy()), "the Tracker must survive a config copy")
	assert.Same(t, tracker, FromPool(configured{config}))
}

type configured struct{ config *pgxpool.Config }

func (c configured) Config() *pgxpool.Config { return c.config.Copy() }

type configuredPointer struct{ config *pgxpool.Config }

func (c *configuredPointer) Config() *pgxpool.Config { return c.config.Copy() }
