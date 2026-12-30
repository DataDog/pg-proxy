// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

//go:build integration

package integration

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DataDog/pg-proxy/internal/itest"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

func TestClientMessageLimitBoundary(t *testing.T) {
	const limit = 512
	cfg := proxyConfig()
	cfg.Proxy.ClientMessageLimit = limit
	proxy := itest.MustStartProxy(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
	require.NoError(t, err)
	defer conn.Close(context.Background())

	payload := []byte{0, 255, 0, 128, 1}
	var result []byte
	require.NoError(t, conn.QueryRow(ctx, "SELECT $1::bytea", payload).Scan(&result))
	require.Equal(t, payload, result)

	// Query's terminating zero is part of its body; the five-byte header is not.
	query := "SELECT 1 /*" + strings.Repeat("x", limit-1-len("SELECT 1 /**/")) + "*/"
	_, err = conn.PgConn().Exec(ctx, query).ReadAll()
	require.NoError(t, err)
	_, err = conn.PgConn().Exec(ctx, query+" ").ReadAll()
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "54000", pgErr.Code)
	require.Equal(t, "FATAL", pgErr.Severity)
	require.True(t, conn.IsClosed())
}

func TestClientMessageLimitRollsBackTransaction(t *testing.T) {
	cfg := proxyConfig()
	cfg.Proxy.ClientMessageLimit = 512
	proxy := itest.MustStartProxy(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	admin, err := backend.Connect(ctx, "postgres")
	require.NoError(t, err)
	defer admin.Close(context.Background())
	_, err = admin.Exec(ctx, "CREATE TABLE client_limit_rows (id int)")
	require.NoError(t, err)
	defer admin.Exec(context.Background(), "DROP TABLE client_limit_rows")
	client, err := proxy.Connect(ctx, dbPooled, itest.PostgresUser)
	require.NoError(t, err)
	defer client.Close(context.Background())
	healthy, err := proxy.Connect(ctx, dbPooled, itest.PostgresUser)
	require.NoError(t, err)
	defer healthy.Close(context.Background())
	tx, err := client.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "INSERT INTO client_limit_rows VALUES (1)")
	require.NoError(t, err)

	raw := client.PgConn().Conn()
	require.NoError(t, raw.SetDeadline(time.Now().Add(2*time.Second)))
	_, err = raw.Write([]byte{'B', 0x40, 0, 0, 4})
	require.NoError(t, err)
	msg, err := client.PgConn().Frontend().Receive()
	require.NoError(t, err)
	response, ok := msg.(*pgproto3.ErrorResponse)
	require.True(t, ok)
	require.Equal(t, "54000", response.Code)
	_, err = client.PgConn().Frontend().Receive()
	require.Error(t, err)

	var rows int
	require.NoError(t, healthy.QueryRow(ctx, "SELECT count(*) FROM client_limit_rows").Scan(&rows))
	require.Zero(t, rows, "rejected client's uncommitted write must be rolled back")
}

func TestClientMessageLimitRepeatedRejections(t *testing.T) {
	cfg := proxyConfig()
	cfg.Proxy.ClientMessageLimit = 512
	proxy := itest.MustStartProxy(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	healthy, err := proxy.Connect(ctx, dbPooled, itest.PostgresUser)
	require.NoError(t, err)
	defer healthy.Close(context.Background())

	const workers, attempts = 4, 16
	failures := make(chan error, workers)
	var writers sync.WaitGroup
	writers.Add(workers)
	for range workers {
		go func() {
			defer writers.Done()
			for range attempts {
				conn, err := proxy.Connect(ctx, dbDefault, itest.PostgresUser)
				if err != nil {
					failures <- err
					return
				}
				raw := conn.PgConn().Conn()
				err = raw.SetDeadline(time.Now().Add(2 * time.Second))
				if err == nil {
					_, err = raw.Write([]byte{'B', 0x40, 0, 0, 4})
				}
				if err == nil {
					var message pgproto3.BackendMessage
					message, err = conn.PgConn().Frontend().Receive()
					if err == nil {
						response, ok := message.(*pgproto3.ErrorResponse)
						if !ok || response.Code != "54000" || response.Severity != "FATAL" {
							err = fmt.Errorf("expected FATAL 54000, got %T: %v", message, message)
						}
					}
				}
				_ = conn.Close(ctx)
				if err != nil {
					failures <- err
					return
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() { writers.Wait(); close(failures); close(done) }()
	// Keep a real SQL connection active while other clients reconnect and
	// retry oversized Bind headers, without allocating their advertised bodies.
	var healthyErr error
	queries := 0
queryLoop:
	for {
		select {
		case <-done:
			break queryLoop
		default:
		}
		var value int
		healthyErr = healthy.QueryRow(ctx, "SELECT 1").Scan(&value)
		if healthyErr != nil {
			cancel()
			break
		}
		if value != 1 {
			healthyErr = fmt.Errorf("unexpected query result: %d", value)
			cancel()
			break
		}
		queries++
	}
	<-done
	require.NoError(t, healthyErr, "healthy client failed during oversized retries")
	for err := range failures {
		require.NoError(t, err)
	}
	require.Positive(t, queries)
	require.NoError(t, healthy.Ping(ctx), "healthy connection must remain usable")
	select {
	case <-proxy.Done():
		t.Fatalf("proxy exited during oversized retries: %v", proxy.Err())
	default:
	}
}
