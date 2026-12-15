// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package datadog

import (
	"errors"
	"time"

	pgproxy "github.com/DataDog/pg-proxy"
	"github.com/DataDog/pg-proxy/pkg/query"
)

// ChildSpanMode selects how native Datadog query phases are observed.
type ChildSpanMode string

const (
	ChildSpansFull    ChildSpanMode = "full"
	ChildSpansSampled ChildSpanMode = "sampled"
)

// Validate checks that the mode is supported.
func (m ChildSpanMode) Validate() error {
	switch m {
	case "", ChildSpansFull, ChildSpansSampled:
		return nil
	default:
		return errors.New("child span mode must be full or sampled")
	}
}

// NewTracer adapts an application-owned Datadog tracer without managing its
// lifecycle. An empty mode uses full child spans. For sampled mode, install a
// metrics client alongside the returned tracer in pgproxy.Bootstrap.
// Sampled mode rejects single-span rules configured through the environment.
// Applications that configure single-span rules in code should use full mode.
func NewTracer(mode ChildSpanMode) (pgproxy.Tracer, error) {
	if err := mode.Validate(); err != nil {
		return nil, err
	}
	if mode != ChildSpansSampled {
		return Tracer{}, nil
	}
	if hasSpanSamplingRules(nil) {
		return nil, errors.New("sampled child spans require DD_SPAN_SAMPLING_RULES and DD_SPAN_SAMPLING_RULES_FILE to be unset. Use full mode to apply single-span sampling rules")
	}
	return operationTracer{}, nil
}

type operationTracer struct{ Tracer }

func (operationTracer) StartRoot(operation, sql string) (pgproxy.Span, bool) {
	root, propagated := startRoot(operation, sql)
	return operationRoot{span: root, canSuppress: !propagated}, propagated
}

type operationRoot struct {
	span
	canSuppress bool
}

func (s operationRoot) KeepChildSpans() bool {
	return !s.canSuppress || s.Sampled()
}

// Operation tags are static and bounded. Resource and peer tags on Datadog
// APM statistics cannot be reconstructed from these metrics.
var operationTags = map[string][3][]string{
	query.HandlingMessagesOpName:    tagsForOperation("handling_messages"),
	query.ForwardOpName:             tagsForOperation("forwarding_to_postgres"),
	query.QueryExecutionAndProxying: tagsForOperation("query_execution_and_proxying"),
	query.BatchExecutionAndProxying: tagsForOperation("batch_execution_and_proxying"),
	query.DataRoundTrips:            tagsForOperation("returning_rows_to_client"),
}

func tagsForOperation(operation string) [3][]string {
	tag := "operation:" + operation
	return [3][]string{
		pgproxy.OperationSucceeded:    {tag},
		pgproxy.OperationProxyError:   {tag, "source:proxy"},
		pgproxy.OperationBackendError: {tag, "source:postgres"},
	}
}

func (operationRoot) RecordOperation(operation string, elapsed time.Duration, outcome pgproxy.OperationOutcome) {
	tags, ok := operationTags[operation]
	if !ok {
		return
	}
	metrics := pgproxy.Metrics()
	all := tags[pgproxy.OperationSucceeded]
	_ = metrics.Incr("pg_proxy.trace_operations.hits", all, 1)
	if outcome != pgproxy.OperationSucceeded {
		_ = metrics.Incr("pg_proxy.trace_operations.errors", tags[outcome], 1)
	}
	_ = metrics.Distribution("pg_proxy.trace_operations.latency_us", float64(elapsed)/float64(time.Microsecond), all, 1)
}
