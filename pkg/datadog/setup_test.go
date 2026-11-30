// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package datadog_test

import (
	"bytes"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DataDog/datadog-go/v5/statsd"
	"github.com/DataDog/dd-trace-go/v2/ddtrace/ext"
	"github.com/DataDog/dd-trace-go/v2/ddtrace/mocktracer"
	"github.com/DataDog/dd-trace-go/v2/ddtrace/tracer"
	"github.com/stretchr/testify/require"

	pgproxy "github.com/DataDog/pg-proxy"
	proxydatadog "github.com/DataDog/pg-proxy/pkg/datadog"
)

func TestReuseExistingIntegrations(t *testing.T) {
	mt := mocktracer.Start()
	defer mt.Stop()
	var logs bytes.Buffer
	metrics := &ownedMetrics{}
	handler := slog.NewTextHandler(&logs, nil)
	want := pgproxy.Dependencies{Tracer: proxydatadog.Tracer{}, Metrics: metrics, LogHandler: handler}
	// These invalid settings must not be read when the caller owns the clients.
	t.Setenv("DD_DOGSTATSD_URL", "unix:///missing/socket")
	t.Setenv("OTEL_TRACES_EXPORTER", "otlp")
	deps, shutdown, err := proxydatadog.Start(proxydatadog.Options{Dependencies: want, LogLevel: slog.LevelDebug})
	require.NoError(t, err)
	require.Equal(t, want, deps)
	require.False(t, deps.LogHandler.Enabled(t.Context(), slog.LevelDebug), "supplied handlers retain their own level")
	require.NoError(t, shutdown())
	require.False(t, metrics.closed)
	root, _ := deps.Tracer.StartRoot("still running", "SELECT 1")
	root.Finish(nil)
	require.Len(t, mt.FinishedSpans(), 1, "shutdown must not stop the caller's tracer")
}

func TestNativeLogLevel(t *testing.T) {
	for _, minimum := range []slog.Level{slog.LevelInfo, slog.LevelDebug, slog.LevelWarn, slog.LevelError} {
		t.Run(minimum.String(), func(t *testing.T) {
			var output bytes.Buffer
			deps, shutdown, err := proxydatadog.Start(proxydatadog.Options{
				Dependencies: pgproxy.Dependencies{Tracer: pgproxy.NoopTracer{}, Metrics: pgproxy.NoopMetrics{}},
				LogWriter:    &output,
				LogLevel:     minimum,
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, shutdown()) })
			logger := slog.New(deps.LogHandler).With("component", "proxy").WithGroup("query")
			for _, level := range []slog.Level{slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError} {
				logger.Log(t.Context(), level, "message-"+level.String(), "id", 7)
				if level >= minimum {
					require.Contains(t, output.String(), `"message":"message-`+level.String()+`"`)
					require.Contains(t, output.String(), `"status":"`+level.String()+`"`)
				} else {
					require.NotContains(t, output.String(), "message-"+level.String())
				}
			}
			require.Contains(t, output.String(), `"component":"proxy","query":{"id":7}`)
		})
	}
}

type ownedMetrics struct {
	pgproxy.NoopMetrics
	closed bool
}

func (m *ownedMetrics) Close() error { m.closed = true; return nil }

func TestNativeSetupErrorsLeaveExistingTracerRunning(t *testing.T) {
	mt := mocktracer.Start()
	defer mt.Stop()
	t.Setenv("OTEL_TRACES_EXPORTER", "")
	t.Setenv("DD_DOGSTATSD_URL", "")
	t.Setenv("DD_AGENT_HOST", "127.0.0.1")
	t.Setenv("DD_DOGSTATSD_PORT", "invalid-private-value")
	_, shutdown, err := proxydatadog.Start(proxydatadog.Options{})
	require.ErrorContains(t, err, "metrics client")
	require.NotContains(t, err.Error(), "invalid-private-value")
	require.Nil(t, shutdown)
	tracer.StartSpan("still running").Finish()
	require.Len(t, mt.FinishedSpans(), 1)
	for _, exporter := range []string{"otlp", "OTLP", " otlp ", "none", "NONE", " none "} {
		t.Setenv("OTEL_TRACES_EXPORTER", exporter)
		t.Setenv("DD_TRACE_AGENT_PROTOCOL_VERSION", "")
		t.Setenv("DD_TRACE_ENABLED", "")
		_, _, err := proxydatadog.Start(proxydatadog.Options{})
		require.ErrorContains(t, err, "OTEL_TRACES_EXPORTER", exporter)
	}
}

func TestFailedTracerStartStopsOwnedTracer(t *testing.T) {
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"endpoints":["/evp_proxy/v2"]}`)
	}))
	defer agent.Close()
	for key, value := range map[string]string{
		"DD_TRACE_AGENT_URL": agent.URL, "DD_TRACE_AGENT_PROTOCOL_VERSION": "0.4",
		"DD_TRACE_ENABLED": "true", "DD_TRACE_STARTUP_LOGS": "false", "DD_TRACE_DEBUG": "false",
		"DD_REMOTE_CONFIGURATION_ENABLED": "false", "DD_INSTRUMENTATION_TELEMETRY_ENABLED": "false",
		"DD_APPSEC_ENABLED": "false", "DD_RUNTIME_METRICS_ENABLED": "false", "DD_RUNTIME_METRICS_V2_ENABLED": "false",
		"DD_TRACE_STATS_COMPUTATION_ENABLED": "false", "OTEL_TRACES_EXPORTER": "",
	} {
		t.Setenv(key, value)
	}
	t.Cleanup(tracer.Stop)
	metrics := &ownedMetrics{}
	opts := proxydatadog.Options{
		Dependencies: pgproxy.Dependencies{Metrics: metrics, LogHandler: slog.NewTextHandler(io.Discard, nil)},
		// Missing ML app fails after the SDK installs the tracer and starts workers.
		TracerOptions: []tracer.StartOption{tracer.WithLLMObsEnabled(true), tracer.WithLLMObsMLApp(""), tracer.WithLLMObsAgentlessEnabled(false)},
	}
	_, shutdown, err := proxydatadog.Start(opts)
	require.ErrorContains(t, err, "could not initialize Datadog tracer")
	require.Nil(t, shutdown)
	span := tracer.StartSpan("after failed startup")
	defer span.Finish()
	require.Nil(t, span, "failed startup must restore the no-op tracer")
	require.False(t, metrics.closed, "caller-owned metrics must remain open")

	// A failed attempt must not prevent a later successful start and shutdown.
	opts.TracerOptions = []tracer.StartOption{tracer.WithLLMObsEnabled(false)}
	_, shutdown, err = proxydatadog.Start(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, shutdown()) })
	span = tracer.StartSpan("after restart")
	require.NotNil(t, span)
	span.Finish()
	require.NoError(t, shutdown())
	require.False(t, metrics.closed)
}

func TestSingleSpanSamplingWarning(t *testing.T) {
	const childOperation = "Forwarding to postgres"
	var sampledChildSent atomic.Bool
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v0.4/traces" {
			body, err := io.ReadAll(r.Body)
			if err == nil && bytes.Contains(body, []byte(childOperation)) && bytes.Contains(body, []byte("_dd.span_sampling.mechanism")) {
				sampledChildSent.Store(true)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "{}")
	}))
	t.Cleanup(agent.Close)
	for key, value := range map[string]string{
		"DD_TRACE_AGENT_URL": agent.URL, "DD_TRACE_AGENT_PROTOCOL_VERSION": "0.4",
		"DD_TRACE_ENABLED": "true", "DD_TRACE_STARTUP_LOGS": "false",
		"DD_REMOTE_CONFIGURATION_ENABLED": "false", "DD_INSTRUMENTATION_TELEMETRY_ENABLED": "false",
		"DD_APPSEC_ENABLED": "false", "DD_RUNTIME_METRICS_ENABLED": "false", "DD_RUNTIME_METRICS_V2_ENABLED": "false",
		"DD_TRACE_STATS_COMPUTATION_ENABLED": "false",
		"DD_SPAN_SAMPLING_RULES":             "", "DD_SPAN_SAMPLING_RULES_FILE": "", "OTEL_TRACES_EXPORTER": "",
	} {
		t.Setenv(key, value)
	}
	const ruleJSON = `[{"name":"Forwarding to postgres","sample_rate":1}]`
	rulesFile := filepath.Join(t.TempDir(), "rules.json")
	require.NoError(t, os.WriteFile(rulesFile, []byte(ruleJSON), 0o600))
	spanRules := tracer.SpanSamplingRules(tracer.Rule{NameGlob: childOperation, Rate: 1})
	traceRules := tracer.TraceSamplingRules(tracer.Rule{Rate: 1})
	for _, tc := range []struct {
		name  string
		mode  proxydatadog.ChildSpanMode
		env   map[string]string
		rules []tracer.SamplingRule
		warn  bool
	}{
		{name: "sampled with inline rule", mode: proxydatadog.ChildSpansSampled, env: map[string]string{"DD_SPAN_SAMPLING_RULES": ruleJSON}, warn: true},
		{name: "sampled with rule file", mode: proxydatadog.ChildSpansSampled, env: map[string]string{"DD_SPAN_SAMPLING_RULES_FILE": rulesFile}, warn: true},
		{name: "sampled with Go span rules", mode: proxydatadog.ChildSpansSampled, rules: spanRules, warn: true},
		{name: "sampled with Go trace rules", mode: proxydatadog.ChildSpansSampled, rules: traceRules},
		{name: "sampled with unrelated tracer options", mode: proxydatadog.ChildSpansSampled},
		{name: "shadow with Go span rules", mode: proxydatadog.ChildSpansShadow, rules: spanRules},
		{name: "full with Go span rules", mode: proxydatadog.ChildSpansFull, rules: spanRules},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for key, value := range tc.env {
				t.Setenv(key, value)
			}
			var logs bytes.Buffer
			sampledChildSent.Store(false)
			deps, shutdown, err := proxydatadog.Start(proxydatadog.Options{
				Dependencies:  pgproxy.Dependencies{Metrics: &ownedMetrics{}},
				ChildSpanMode: tc.mode,
				TracerOptions: []tracer.StartOption{tracer.WithService("app")},
				SamplingRules: tc.rules,
				LogWriter:     &logs,
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, shutdown()) })
			const warning = "single-span sampling rules cannot keep child spans skipped in sampled mode"
			if tc.warn {
				require.Equal(t, 1, strings.Count(logs.String(), warning))
				require.Contains(t, logs.String(), `"status":"WARN"`)
				require.Contains(t, logs.String(), "Use full mode")
			} else {
				require.NotContains(t, logs.String(), warning)
			}

			root, _ := deps.Tracer.StartRoot("query", "SELECT 1")
			root.SetTag(ext.ManualDrop, true)
			require.False(t, root.(pgproxy.SamplingReporter).Sampled())
			if reporter, ok := root.(pgproxy.OperationMetricsReporter); ok {
				require.Equal(t, tc.mode == proxydatadog.ChildSpansShadow, reporter.KeepChildSpans())
			}
			if tc.mode == proxydatadog.ChildSpansFull {
				root.StartChild(childOperation).Finish(nil)
			}
			root.Finish(nil)
			require.NoError(t, shutdown())
			require.Equal(t, tc.mode == proxydatadog.ChildSpansFull, sampledChildSent.Load())
		})
	}
}

func TestNativeMetricsAggregateDistributionSamples(t *testing.T) {
	const samples = 100
	for _, tc := range []struct {
		name  string
		opts  []statsd.Option
		lines int // lines for the metric context
	}{
		{name: "default aggregates in the client", lines: 1},
		{name: "StatsdOptions can turn it off", opts: []statsd.Option{statsd.WithoutClientSideAggregation()}, lines: samples},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agent, err := net.ListenPacket("udp", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { _ = agent.Close() })
			_, port, err := net.SplitHostPort(agent.LocalAddr().String())
			require.NoError(t, err)
			t.Setenv("DD_AGENT_HOST", "")
			t.Setenv("DD_DOGSTATSD_URL", "")
			t.Setenv("DD_DOGSTATSD_PORT", port)

			deps, shutdown, err := proxydatadog.Start(proxydatadog.Options{
				Dependencies:  pgproxy.Dependencies{Tracer: pgproxy.NoopTracer{}, LogHandler: slog.NewTextHandler(io.Discard, nil)},
				StatsdOptions: tc.opts,
			})
			require.NoError(t, err)
			for i := range samples {
				require.NoError(t, deps.Metrics.Distribution("test.latency", float64(i), []string{"db:app_db"}, 1))
			}
			require.NoError(t, shutdown(), "closing the client flushes its aggregator")

			var lines, values int
			buf := make([]byte, 65536)
			for {
				require.NoError(t, agent.SetReadDeadline(time.Now().Add(200*time.Millisecond)))
				n, _, err := agent.ReadFrom(buf)
				if err != nil {
					break // nothing more arrived
				}
				for _, line := range strings.Split(strings.TrimSpace(string(buf[:n])), "\n") {
					head, _, found := strings.Cut(line, "|")
					if !found || !strings.HasPrefix(head, "test.latency:") {
						continue
					}
					lines++
					values += strings.Count(head, ":")
				}
			}
			require.Equal(t, tc.lines, lines)
			require.Equal(t, samples, values, "every sample must reach the agent")
		})
	}
}

func TestOperationMetricsFlushBeforeDefaultInterval(t *testing.T) {
	t.Setenv("DD_AGENT_HOST", "")
	t.Setenv("DD_TRACE_ENABLED", "false")
	t.Setenv("DD_SPAN_SAMPLING_RULES", "")
	t.Setenv("DD_SPAN_SAMPLING_RULES_FILE", "")
	t.Setenv("OTEL_TRACES_EXPORTER", "")

	for _, mode := range []proxydatadog.ChildSpanMode{proxydatadog.ChildSpansShadow, proxydatadog.ChildSpansSampled} {
		t.Run(string(mode), func(t *testing.T) {
			agent, err := net.ListenPacket("udp", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { _ = agent.Close() })
			t.Setenv("DD_DOGSTATSD_URL", "udp://"+agent.LocalAddr().String())

			deps, shutdown, err := proxydatadog.Start(proxydatadog.Options{
				ChildSpanMode: mode,
				LogWriter:     io.Discard,
				StatsdOptions: []statsd.Option{statsd.WithoutTelemetry()},
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, shutdown()) })

			const metric = "pg_proxy.trace_operations.latency_us"
			require.NoError(t, agent.SetReadDeadline(time.Now().Add(1500*time.Millisecond)))
			require.NoError(t, deps.Metrics.Distribution(metric, 42, []string{"operation:handling_messages"}, 1))
			buf := make([]byte, 65536)
			for {
				n, _, err := agent.ReadFrom(buf)
				require.NoError(t, err, "aggregated sample must arrive before the SDK's 2-second default")
				if strings.Contains(string(buf[:n]), metric+":42|d") {
					break
				}
			}
		})
	}
}
