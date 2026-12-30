// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package datadog_test

import (
	"testing"

	"github.com/DataDog/dd-trace-go/v2/ddtrace/mocktracer"
	proxydatadog "github.com/DataDog/pg-proxy/pkg/datadog"
)

func BenchmarkProxyTracingCycle(b *testing.B) {
	tracer := mocktracer.Start()
	defer tracer.Stop()
	proxyTracer := proxydatadog.Tracer{}

	b.ReportAllocs()
	for b.Loop() {
		root, _ := proxyTracer.StartRoot("proxy query", "SELECT $1")
		for _, operation := range []string{"handle", "send", "receive", "rows"} {
			root.StartChild(operation).Finish(nil)
		}
		root.Finish(nil)
		tracer.Reset()
	}
}
