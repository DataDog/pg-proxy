// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"sync"
	"sync/atomic"
	"testing"
)

// Use separate registries so the comparison includes two lookups per message.
// Atomic updates provide a minimal sink shared by both variants.
type lookupMessageMetrics struct {
	counters  sync.Map
	latencies sync.Map
}

func benchmarkMetric(registry *sync.Map, key string) *atomic.Int64 {
	if handle, ok := registry.Load(key); ok {
		return handle.(*atomic.Int64)
	}
	handle, _ := registry.LoadOrStore(key, &atomic.Int64{})
	return handle.(*atomic.Int64)
}

func (m *lookupMessageMetrics) Count(name string, value int64, tags MetricTags) {
	if name == MetricMessages {
		benchmarkMetric(&m.counters, tags.Key()).Add(value)
	}
}

func (m *lookupMessageMetrics) Distribution(name string, value float64, tags MetricTags) {
	if name == MetricMessageLatency {
		benchmarkMetric(&m.latencies, tags.Key()).Add(int64(value))
	}
}

type bindingMessageMetrics struct{ lookupMessageMetrics }

func (m *bindingMessageMetrics) BindMessageMetrics(tags MetricTags) MessageMetricHandles {
	counter := benchmarkMetric(&m.counters, tags.Key())
	latency := benchmarkMetric(&m.latencies, tags.Key())
	return MessageMetricHandles{
		Increment:      func() { counter.Add(1) },
		ObserveLatency: func(micros float64) { latency.Add(int64(micros)) },
	}
}

func BenchmarkProtocolCycleMessageMetrics(b *testing.B) {
	for _, cycle := range protocolCycles {
		if !cycle.prepared && cycle.statements == 1 {
			continue
		}
		b.Run(cycle.name, func(b *testing.B) {
			for _, variant := range []struct {
				name string
				sink Metrics
			}{
				{"lookup", &lookupMessageMetrics{}},
				{"bound", &bindingMessageMetrics{}},
			} {
				b.Run(variant.name, func(b *testing.B) {
					client, script := cycle.prepare(b, newCycleHarness(b, false), func(cfg *Config) { cfg.Metrics = variant.sink })
					if err := client.run(script); err != nil {
						b.Fatal(err)
					}
					b.ReportAllocs()
					for b.Loop() {
						if err := client.run(script); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}
