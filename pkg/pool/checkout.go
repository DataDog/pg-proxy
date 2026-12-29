// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package pool

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	pgproxy "github.com/DataDog/pg-proxy"
	"github.com/DataDog/pg-proxy/internal/liveness"
)

// AcquireLive checks for a peer shutdown that arrived while a connection was
// idle. pgx normally skips its ping for short idle intervals. A shutdown can
// already be visible to the kernel while pgx still considers the link open.
// Retry only checkout, before sending any client messages. As in pgxpool,
// allow a full pool of stale connections plus one replacement attempt.
// Wrappers can advertise PhysicalMaxConns() int32 or MaxConns() int32.
// A pool without an advertised capacity gets one retry.
func AcquireLive(ctx context.Context, p Pool) (*pgxpool.Conn, error) {
	// A concrete FallbackPool checks each route itself. Always call the
	// supplied Acquire method so wrappers retain their admission hooks.
	if routes, ok := p.(*FallbackPool); ok {
		return routes.Acquire(ctx)
	}
	var retries int32
	for attempt := int32(0); ; attempt++ {
		conn, err := p.Acquire(ctx)
		if err != nil || conn == nil {
			return conn, err
		}
		probe := liveness.NewTCP(conn.Conn().PgConn().Conn())
		if probe == nil || !probe.IsDisconnected() {
			return conn, nil
		}
		// Closing before Release makes pgxpool destroy the resource and
		// preserves release accounting on pools with custom hooks.
		pgproxy.Logger().Debug("discarding disconnected backend at checkout")
		_ = conn.Conn().Close(ctx)
		conn.Release()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if attempt == 0 {
			retries = checkoutRetries(p)
		}
		if attempt >= retries {
			return nil, fmt.Errorf("backend disconnected during checkout")
		}
	}
}

// Read the capacity only after a disconnect. Direct and primary pools
// can have different limits, or may not advertise a limit at all.
func checkoutRetries(p Pool) int32 {
	if cfg := PGXPoolConfig(p); cfg != nil {
		return max(1, cfg.MaxConns)
	}
	var source any = p
	if direct, ok := p.(*DirectOnlyPool); ok {
		source = direct.Direct
	}
	// Resize retires idle connections asynchronously. The pool can still
	// contain more stale connections than the current virtual limit.
	if sized, ok := source.(interface{ PhysicalMaxConns() int32 }); ok {
		if n := sized.PhysicalMaxConns(); n > 0 {
			return n
		}
	}
	if sized, ok := source.(interface{ MaxConns() int32 }); ok {
		return max(1, sized.MaxConns())
	}
	return 1
}
