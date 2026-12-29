// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package resizable

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResizableGateRejectsInvalidLimits(t *testing.T) {
	_, err := newResizableGate(0)
	require.EqualError(t, err, "connection limit must be positive: 0")

	gate, err := newResizableGate(1)
	require.NoError(t, err)
	require.EqualError(t, gate.resize(-1), "connection limit must be positive: -1")
	assert.EqualValues(t, 1, gate.getLimit())
}

func TestResizableGateDoesNotExceedLimitConcurrently(t *testing.T) {
	const (
		limit      = int32(5)
		contenders = 100
	)
	gate, err := newResizableGate(limit)
	require.NoError(t, err)

	start := make(chan struct{})
	results := make(chan bool, contenders)
	var wg sync.WaitGroup
	for range contenders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results <- gate.reserve() == nil
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	var reserved int32
	for ok := range results {
		if ok {
			reserved++
		}
	}
	assert.Equal(t, limit, reserved)
	assert.Equal(t, limit, gate.getTotalOpenConns())
}

func TestResizableGateConnCloseWakesWaiterAtAvailableCapacity(t *testing.T) {
	gate, err := newResizableGate(1)
	require.NoError(t, err)
	require.NoError(t, gate.reserve())
	signal := gate.getAvailabilitySignal()

	(&budgetConn{gate: gate}).refund()
	require.NoError(t, gate.wait(context.Background(), signal))
	assert.EqualValues(t, 0, gate.getTotalOpenConns())
	assert.NoError(t, gate.reserve())
}

func TestResizableGateResizeUpWakesWaiter(t *testing.T) {
	gate, err := newResizableGate(1)
	require.NoError(t, err)
	require.NoError(t, gate.reserve())
	signal := gate.getAvailabilitySignal()

	require.NoError(t, gate.resize(2))
	require.NoError(t, gate.wait(context.Background(), signal))
	assert.NoError(t, gate.reserve())
	assert.EqualValues(t, 2, gate.getTotalOpenConns())
}

func TestResizableGateResizeDownWaitsForEnoughConnectionsToClose(t *testing.T) {
	gate, err := newResizableGate(3)
	require.NoError(t, err)
	for range 3 {
		require.NoError(t, gate.reserve())
	}
	signal := gate.getAvailabilitySignal()
	require.NoError(t, gate.resize(1))

	(&budgetConn{gate: gate}).refund()
	(&budgetConn{gate: gate}).refund()
	assert.False(t, channelClosed(signal), "capacity is still at the smaller limit")
	require.ErrorIs(t, gate.reserve(), errVirtualConnectionLimit)

	(&budgetConn{gate: gate}).refund()
	assert.True(t, channelClosed(signal), "capacity is now below the smaller limit")
	assert.NoError(t, gate.reserve())
}

func TestResizableGateRetiresOnlyConcurrentExcess(t *testing.T) {
	gate, err := newResizableGate(5)
	require.NoError(t, err)
	sockets := make([]*budgetConn, 5)
	for i := range sockets {
		require.NoError(t, gate.reserve())
		sockets[i] = &budgetConn{gate: gate}
	}
	require.NoError(t, gate.resize(2))

	gate.mu.Lock()
	var retiring int
	for _, c := range sockets {
		if c.retireLocked(false) {
			retiring++
		}
	}
	gate.mu.Unlock()
	assert.Equal(t, 3, retiring)
	assert.EqualValues(t, 3, gate.getNumConnsRetiring())

	for _, c := range sockets[:retiring] {
		c.retiring = true
		c.refund()
	}
	assert.EqualValues(t, 2, gate.getTotalOpenConns())
	assert.EqualValues(t, 0, gate.getNumConnsRetiring())
}

func TestResizableGateIdleNotificationWakesWaiterWithoutFreeingSlot(t *testing.T) {
	gate, err := newResizableGate(1)
	require.NoError(t, err)
	require.NoError(t, gate.reserve())
	signal := gate.getAvailabilitySignal()

	gate.notifyIdleConnAvailability()
	require.NoError(t, gate.wait(context.Background(), signal))
	assert.EqualValues(t, 1, gate.getTotalOpenConns())
	require.ErrorIs(t, gate.reserve(), errVirtualConnectionLimit)
}

func TestResizableGateWaitHonorsContext(t *testing.T) {
	gate, err := newResizableGate(1)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err = gate.wait(ctx, gate.getAvailabilitySignal())
	require.ErrorIs(t, err, context.Canceled)
}

func TestResizableGateCapturedSignalPreventsLostWake(t *testing.T) {
	gate, err := newResizableGate(1)
	require.NoError(t, err)
	signal := gate.getAvailabilitySignal()

	gate.notifyIdleConnAvailability()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, gate.wait(ctx, signal))
}

func TestConcurrentBudgetAndRetirement(t *testing.T) {
	gate, err := newResizableGate(5)
	require.NoError(t, err)
	var wg sync.WaitGroup
	var held []*budgetConn
	var mu sync.Mutex
	for range 100 {
		wg.Go(func() {
			if gate.reserve() == nil {
				mu.Lock()
				held = append(held, &budgetConn{gate: gate})
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	require.Len(t, held, 5)
	require.NoError(t, gate.resize(2))
	gate.mu.Lock()
	for _, c := range held {
		c.retireLocked(false)
	}
	gate.mu.Unlock()
	require.EqualValues(t, 3, gate.getNumConnsRetiring())
	require.EqualValues(t, 5, gate.getTotalOpenConns())
	for _, c := range held {
		if c.retiring {
			c.refund()
		}
	}
	require.EqualValues(t, 2, gate.getTotalOpenConns())
	require.ErrorIs(t, gate.reserve(), errVirtualConnectionLimit)
}

func TestRetryOnlyWhenEveryCauseIsCapacity(t *testing.T) {
	capacity := fmt.Errorf("dial: %w", errVirtualConnectionLimit)
	require.True(t, onlyVirtualLimit(fmt.Errorf("connect: %w", errors.Join(capacity, capacity))))
	require.False(t, onlyVirtualLimit(errors.Join(capacity, errors.New("auth rejected"))))
	require.False(t, onlyVirtualLimit(context.DeadlineExceeded))
}

func testGate(t *testing.T, limit int32) *resizableGate {
	t.Helper()
	gate, err := newResizableGate(limit)
	require.NoError(t, err)
	return gate
}

func testSocket(t *testing.T, g *resizableGate) *budgetConn {
	t.Helper()
	require.NoError(t, g.reserve())
	a, b := net.Pipe()
	t.Cleanup(func() { _ = b.Close() })
	return &budgetConn{Conn: a, gate: g}
}

func channelClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
