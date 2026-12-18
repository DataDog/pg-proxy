// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package listennotify

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/DataDog/pg-proxy/pkg/sessionsql"
)

var brokerKeepAliveConfig = net.KeepAliveConfig{
	Enable:   true,
	Idle:     10 * time.Second,
	Interval: 5 * time.Second,
	Count:    3,
}

// Conn is the wire connection used by a Broker to issue LISTEN/UNLISTEN
// commands and receive asynchronous NotificationResponse messages.
// SendQuery and Close may be called concurrently with Receive.
type Conn interface {
	SendQuery(ctx context.Context, sql string) error
	Receive() (pgproto3.BackendMessage, error)
	Close() error
}

// DialFunc opens a dedicated primary PostgreSQL connection outside the
// transaction pool for LISTEN/NOTIFY multiplexing.
type DialFunc func(ctx context.Context) (Conn, error)

// NewPGDialer builds a DialFunc that dials the primary described by poolCfg
// directly via pgconn.ConnectConfig (consuming zero slots from the transaction
// pool and bypassing pool release/reset hooks). Callers should obtain poolCfg
// from pool.PGXPoolConfig (or Resizable.DialConfig) so pool-accounting hooks
// are not attached. It verifies immediately that the connected server is not in
// recovery (standby) before returning.
func NewPGDialer(poolCfg *pgxpool.Config) DialFunc {
	if poolCfg == nil {
		return nil
	}
	return NewDynamicPGDialer(func() (*pgxpool.Config, error) {
		return poolCfg, nil
	})
}

// NewDynamicPGDialer builds a DialFunc that calls resolve on every dial attempt
// to obtain the current primary's pgxpool.Config (supporting dynamic direct
// leader pools as well as static pgxpool configs). It verifies immediately that
// the connected server is not in recovery (standby) before returning.
func NewDynamicPGDialer(resolve func() (*pgxpool.Config, error)) DialFunc {
	if resolve == nil {
		return nil
	}
	return func(ctx context.Context) (Conn, error) {
		poolCfg, err := resolve()
		if err != nil {
			return nil, err
		}
		if poolCfg == nil {
			return nil, ErrNoDialer
		}
		connCfg := poolCfg.ConnConfig.Copy()
		if connCfg.RuntimeParams == nil {
			connCfg.RuntimeParams = make(map[string]string, 1)
		}
		connCfg.RuntimeParams["application_name"] = listenNotifyApplicationName(connCfg.RuntimeParams["application_name"])
		if poolCfg.BeforeConnect != nil {
			if err := poolCfg.BeforeConnect(ctx, connCfg); err != nil {
				return nil, err
			}
		}
		pgConn, err := pgconn.ConnectConfig(ctx, &connCfg.Config)
		if err != nil {
			return nil, err
		}
		// Reject standbys immediately on dial: PostgreSQL permits LISTEN on hot
		// standbys even though NOTIFY is not WAL-replicated to standbys.
		if err := verifyPrimary(ctx, pgConn); err != nil {
			closePGConnBounded(pgConn)
			return nil, err
		}
		hijacked, err := pgConn.Hijack()
		if err != nil {
			closePGConnBounded(pgConn)
			return nil, err
		}
		configureBrokerKeepalive(hijacked.Conn)
		return &pgConnAdapter{hijacked: hijacked}, nil
	}
}

const dialCloseTimeout = time.Second

func closePGConnBounded(pgConn *pgconn.PgConn) {
	closeCtx, cancel := context.WithTimeout(context.Background(), dialCloseTimeout)
	defer cancel()
	if err := pgConn.Close(closeCtx); err != nil && pgConn.Conn() != nil {
		_ = pgConn.Conn().Close()
	}
}

func verifyPrimary(ctx context.Context, pgConn *pgconn.PgConn) error {
	results, err := pgConn.Exec(ctx, heartbeatQuery).ReadAll()
	if err != nil {
		return fmt.Errorf("verify primary on broker dial: %w", err)
	}
	if len(results) != 1 || len(results[0].Rows) != 1 || len(results[0].Rows[0]) != 1 {
		return errors.New("verify primary on broker dial: unexpected pg_is_in_recovery() response")
	}
	if got := string(results[0].Rows[0][0]); got != "f" {
		return fmt.Errorf("broker dialed a standby in recovery (pg_is_in_recovery=%q)", got)
	}
	return nil
}

func configureBrokerKeepalive(conn net.Conn) {
	if tlsConn, ok := conn.(*tls.Conn); ok {
		conn = tlsConn.NetConn()
	}
	if tcpConn, ok := conn.(*net.TCPConn); ok {
		_ = tcpConn.SetKeepAliveConfig(brokerKeepAliveConfig)
	}
}

func listenNotifyApplicationName(base string) string {
	if base == "" {
		return "pg-proxy-listen-notify"
	}
	return sessionsql.TruncateIdentifier(base + "-listen-notify")
}

// pgConnAdapter adapts a hijacked pgconn connection to Conn.
// SendQuery encodes and writes directly to hijacked.Conn under writeMu so it
// shares no mutable state with hijacked.Frontend.Receive(). Close closes the
// underlying socket immediately without blocking behind an in-flight TLS Write.
type pgConnAdapter struct {
	hijacked *pgconn.HijackedConn
	writeMu  sync.Mutex
	closed   atomic.Bool
}

func (a *pgConnAdapter) SendQuery(ctx context.Context, sql string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	buf, err := (&pgproto3.Query{String: sql}).Encode(nil)
	if err != nil {
		return err
	}

	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if a.closed.Load() {
		return io.EOF
	}
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		deadline = time.Now().Add(defaultCommandTimeout)
	}
	_ = a.hijacked.Conn.SetWriteDeadline(deadline)
	_, err = a.hijacked.Conn.Write(buf)
	if err == nil && !a.closed.Load() {
		_ = a.hijacked.Conn.SetWriteDeadline(time.Time{})
	}
	return err
}

func (a *pgConnAdapter) Receive() (pgproto3.BackendMessage, error) {
	return a.hijacked.Frontend.Receive()
}

func (a *pgConnAdapter) Close() error {
	if !a.closed.CompareAndSwap(false, true) {
		return nil
	}
	return a.hijacked.Conn.Close()
}
