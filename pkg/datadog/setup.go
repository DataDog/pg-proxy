// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package datadog

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/DataDog/datadog-go/v5/statsd"
	"github.com/DataDog/dd-trace-go/v2/ddtrace/tracer"

	pgproxy "github.com/DataDog/pg-proxy"
)

// Options accepts existing integrations and the public SDKs' own options.
type Options struct {
	// Supplied integrations are reused and never started or stopped here.
	// Supply Tracer{} or a tracer from NewTracer to use the application's global tracer.
	Dependencies  pgproxy.Dependencies
	TracerOptions []tracer.StartOption
	// SamplingRules passes rules to the owned tracer after TracerOptions. Set
	// single-span rules here to enable the sampled-mode startup warning.
	SamplingRules []tracer.SamplingRule
	StatsdOptions []statsd.Option
	// ChildSpanMode defaults to sampled when Start owns the tracer and metrics
	// are enabled. Set ChildSpansFull to create every child span.
	ChildSpanMode ChildSpanMode
	// LogWriter defaults to stderr. Ignored when Dependencies.LogHandler is set.
	LogWriter io.Writer
	// LogLevel defaults to INFO. Ignored when Dependencies.LogHandler is set.
	LogLevel slog.Level
}

// Start creates missing integrations using DD_* environment settings. Call once
// at process startup, then install the returned dependencies with pgproxy.Bootstrap.
// With no supplied Tracer, this starts the process-global Datadog tracer, replacing
// any running instance. Applications that already own it must supply a Tracer.
// After sessions stop, shutdown flushes only the clients created here. JSON logs
// require Agent log collection; this helper does not send logs over the network.
func Start(opts Options) (pgproxy.Dependencies, func() error, error) {
	deps := opts.Dependencies
	if err := opts.ChildSpanMode.Validate(); err != nil {
		return deps, nil, err
	}
	ownsTracer := deps.Tracer == nil
	metricsEnabled := true
	switch deps.Metrics.(type) {
	case pgproxy.NoopMetrics, *pgproxy.NoopMetrics:
		metricsEnabled = false
	}
	sampled := opts.ChildSpanMode == ChildSpansSampled ||
		(opts.ChildSpanMode == "" && ownsTracer && metricsEnabled)
	if sampled && !ownsTracer {
		return deps, nil, errors.New("sampled child spans require this helper to own the native tracer")
	}
	if sampled && !metricsEnabled {
		return deps, nil, errors.New("sampled child spans require a metrics client")
	}
	if ownsTracer {
		if err := ValidateTracingEnvironment(); err != nil {
			return deps, nil, err
		}
	}
	service := os.Getenv("DD_SERVICE")
	if service == "" {
		service = "pg-proxy"
	}
	if deps.LogHandler == nil {
		writer := opts.LogWriter
		if writer == nil {
			writer = os.Stderr
		}
		handler := slog.NewJSONHandler(writer, &slog.HandlerOptions{
			Level: opts.LogLevel,
			ReplaceAttr: func(groups []string, attr slog.Attr) slog.Attr {
				if len(groups) == 0 {
					switch attr.Key {
					case slog.MessageKey:
						attr.Key = "message"
					case slog.LevelKey:
						attr.Key = "status"
					}
				}
				return attr
			},
		})
		attrs := []slog.Attr{slog.String("service", service)}
		for _, key := range []string{"env", "version"} {
			envKey := "DD_ENV"
			if key == "version" {
				envKey = "DD_VERSION"
			}
			if value := os.Getenv(envKey); value != "" {
				attrs = append(attrs, slog.String(key, value))
			}
		}
		deps.LogHandler = handler.WithAttrs(attrs)
	}
	var client *statsd.Client
	if deps.Metrics == nil {
		address := ""
		if os.Getenv("DD_AGENT_HOST") == "" && os.Getenv("DD_DOGSTATSD_URL") == "" {
			port := os.Getenv("DD_DOGSTATSD_PORT")
			if port == "" {
				port = "8125"
			}
			address = net.JoinHostPort("127.0.0.1", port)
		}
		// Needs Datadog Agent 7.25.0 or later. StatsdOptions can override it.
		options := []statsd.Option{statsd.WithExtendedClientSideAggregation()}
		if sampled {
			// Frequent flushes limit bursts of work from phase distributions.
			options = append(options, statsd.WithAggregationInterval(250*time.Millisecond))
		}
		if os.Getenv("DD_SERVICE") == "" {
			options = append(options, statsd.WithTags([]string{"service:" + service}))
		}
		options = append(options, opts.StatsdOptions...)
		var err error
		client, err = statsd.New(address, options...)
		if err != nil {
			return deps, nil, errors.New("could not initialize Datadog metrics client")
		}
		deps.Metrics = client
	}
	if ownsTracer {
		options := []tracer.StartOption{tracer.WithService(service)}
		// dd-trace-go expects host:port here, while the public StatsD client
		// accepts the standard udp:// URL. Keep the tracer's health/runtime
		// metrics working with the same DD_DOGSTATSD_URL as proxy metrics.
		if destination, err := url.Parse(os.Getenv("DD_DOGSTATSD_URL")); err == nil && destination.Scheme == "udp" && destination.Hostname() != "" {
			port := destination.Port()
			if port == "" {
				port = "8125"
			}
			options = append(options, tracer.WithDogstatsdAddr(net.JoinHostPort(destination.Hostname(), port)))
		}
		options = append(options, opts.TracerOptions...)
		if len(opts.SamplingRules) > 0 {
			options = append(options, tracer.WithSamplingRules(opts.SamplingRules))
		}
		if err := tracer.Start(options...); err != nil {
			// The SDK can fail after installing the tracer and starting workers.
			tracer.Stop()
			if client != nil {
				_ = client.Close()
			}
			return deps, nil, errors.New("could not initialize Datadog tracer")
		}
		deps.Tracer = Tracer{}
		if sampled {
			deps.Tracer = operationTracer{}
			if hasSpanSamplingRules(opts.SamplingRules) {
				slog.New(deps.LogHandler).Warn("single-span sampling rules cannot keep child spans skipped in sampled mode. Use full mode to apply the rules to every pg-proxy child span")
			}
		}
	}
	shutdown := sync.OnceValue(func() error {
		if ownsTracer {
			tracer.Stop()
		}
		if client != nil {
			return client.Close()
		}
		return nil
	})
	return deps, shutdown, nil
}

func hasSpanSamplingRules(rules []tracer.SamplingRule) bool {
	return strings.TrimSpace(os.Getenv("DD_SPAN_SAMPLING_RULES")) != "" ||
		strings.TrimSpace(os.Getenv("DD_SPAN_SAMPLING_RULES_FILE")) != "" ||
		slices.ContainsFunc(rules, func(rule tracer.SamplingRule) bool {
			return rule.RuleType() == tracer.SamplingRuleSpan
		})
}

// ValidateTracingEnvironment checks native tracing's exporter-selection
// constraints without starting clients or replacing the process-global tracer.
// Callers that supply their own tracer do not need these environment settings.
func ValidateTracingEnvironment() error {
	// The public SDK also reads OTel exporter selection. Reject conflicts rather
	// than silently disabling native tracing or routing it to OTLP.
	switch strings.ToLower(strings.TrimSpace(os.Getenv("OTEL_TRACES_EXPORTER"))) {
	case "otlp":
		if os.Getenv("DD_TRACE_AGENT_PROTOCOL_VERSION") == "" {
			return errors.New("native Datadog tracing requires OTEL_TRACES_EXPORTER to be unset or DD_TRACE_AGENT_PROTOCOL_VERSION to be set")
		}
	case "none":
		if os.Getenv("DD_TRACE_ENABLED") == "" {
			return errors.New("native Datadog tracing requires OTEL_TRACES_EXPORTER to be unset or DD_TRACE_ENABLED to be set")
		}
	}
	return nil
}
