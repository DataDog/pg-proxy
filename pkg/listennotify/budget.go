// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package listennotify

import "sync/atomic"

// QueueBudget bounds total buffered notification bytes across all subscriber
// sessions sharing the budget (typically proxy-wide across all cluster brokers).
type QueueBudget struct {
	used atomic.Int64
	cap  int64
}

// NewQueueBudget creates a QueueBudget capped at maxBytes. Non-positive values
// select DefaultGlobalQueueMaxBytes.
func NewQueueBudget(maxBytes int64) *QueueBudget {
	if maxBytes <= 0 {
		maxBytes = DefaultGlobalQueueMaxBytes
	}
	return &QueueBudget{cap: maxBytes}
}

// Reserve atomically reserves n bytes from the budget, returning false
// without reserving anything if doing so would exceed the cap.
func (b *QueueBudget) Reserve(n int64) bool {
	if n <= 0 {
		return true
	}
	for {
		cur := b.used.Load()
		if n > b.cap-cur {
			return false
		}
		if b.used.CompareAndSwap(cur, cur+n) {
			return true
		}
	}
}

// Release returns n previously reserved bytes to the budget.
func (b *QueueBudget) Release(n int64) {
	if n <= 0 {
		return
	}
	for {
		cur := b.used.Load()
		next := cur - n
		if next < 0 {
			next = 0
		}
		if b.used.CompareAndSwap(cur, next) {
			return
		}
	}
}

// Bytes returns the bytes currently reserved across all queues.
func (b *QueueBudget) Bytes() int64 { return b.used.Load() }

// Cap returns the maximum bytes permitted by this budget.
func (b *QueueBudget) Cap() int64 { return b.cap }
