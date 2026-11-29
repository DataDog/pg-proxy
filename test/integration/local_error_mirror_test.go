// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

//go:build integration

package integration

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/internal/itest"
	"github.com/DataDog/pg-proxy/pkg/link"
	"github.com/DataDog/pg-proxy/pkg/mirror"
	pgsession "github.com/DataDog/pg-proxy/pkg/session"
)

// The binary does not configure mirroring, so exercise the embeddable session
// with real source/shadow SessionLinks and the existing raw protocol client.
type localErrorMirrorBackend struct{ pool *pgxpool.Pool }

func (b *localErrorMirrorBackend) Acquire(ctx context.Context, req pgsession.LinkRequest) (link.Link, error) {
	conn, err := b.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	backendLink, err := link.New(conn, link.Options{MaxPreparedStmts: req.MaxPreparedStmts})
	if err != nil {
		conn.Release()
	}
	return backendLink, err
}

func (*localErrorMirrorBackend) LoadShedder() pgsession.LoadShedder {
	return localErrorMirrorLoadShedder{}
}

type localErrorMirrorLoadShedder struct{}

func (localErrorMirrorLoadShedder) Run(_ context.Context, fn func() error, _ pgsession.Priority) (error, error) {
	return fn(), nil
}

func TestLocalErrorMirrorSavepoint(t *testing.T) {
	shadow, err := itest.StartPostgres(t.Context())
	require.NoError(t, err)
	defer shadow.Terminate(context.Background())
	for _, kind := range []string{"no_error", "missing_bind", "missing_describe", "duplicate_parse"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			for _, pg := range []*itest.Postgres{backend, shadow} {
				require.NoError(t, pg.Exec(ctx,
					"DROP TABLE IF EXISTS local_error_mirror_events", "CREATE TABLE local_error_mirror_events (id int)",
					"DROP TABLE IF EXISTS local_error_mirror_barrier", "CREATE TABLE local_error_mirror_barrier (id int)"))
			}
			newBackend := func(pg *itest.Postgres) *localErrorMirrorBackend {
				config, err := pgxpool.ParseConfig(pg.URL("postgres"))
				require.NoError(t, err)
				config.MaxConns = 1
				pool, err := pgxpool.NewWithConfig(ctx, config)
				require.NoError(t, err)
				t.Cleanup(pool.Close)
				return &localErrorMirrorBackend{pool: pool}
			}
			sourceBackend, shadowBackend := newBackend(backend), newBackend(shadow)
			clientConn, sessionConn := net.Pipe()
			disableAt := time.Now().Add(time.Hour)
			session := pgsession.New(pgsession.Config{
				Context: ctx, User: itest.PostgresUser, Database: "postgres", LogicalDatabase: "source",
				Client: pgproto3.NewBackend(sessionConn, sessionConn), ClientConn: sessionConn, Backend: sourceBackend,
				MirrorBudget: mirror.NewBudget(4 << 20),
				Mirroring: pgsession.Mirroring{
					Policy: func(context.Context) pgsession.MirrorPolicy {
						return pgsession.MirrorPolicy{Enabled: true, SourceDatabase: "source", ShadowDatabase: "shadow", DisableAt: disableAt, QueueSize: 1 << 20}
					},
					AcquireShadow: func(ctx context.Context, _ string, req pgsession.LinkRequest) (link.Link, error) {
						return shadowBackend.Acquire(ctx, req)
					},
				},
			})
			done := make(chan struct{})
			go func() {
				_ = session.Run()
				_ = sessionConn.Close()
				close(done)
			}()
			client := &rawClient{conn: clientConn, frontend: pgproto3.NewFrontend(clientConn, clientConn), timeout: 10 * time.Second}
			defer func() {
				client.close()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					_ = sessionConn.Close()
					t.Error("session did not finish bounded teardown")
				}
			}()

			steps := []step{
				ready(&pgproto3.Parse{Name: "existing", Query: "SELECT 11"}, &pgproto3.Sync{}),
				simpleQuery("BEGIN"), simpleQuery("INSERT INTO local_error_mirror_events VALUES (10)"),
				simpleQuery("SAVEPOINT before_error"),
			}
			want := [][]string{
				{"ParseComplete", "ReadyForQuery I"},
				{"CommandComplete BEGIN", "ReadyForQuery T"},
				{"CommandComplete INSERT 0 1", "ReadyForQuery T"},
				{"CommandComplete SAVEPOINT", "ReadyForQuery T"},
			}
			batch := []pgproto3.FrontendMessage{
				&pgproto3.Parse{Name: "write", Query: "INSERT INTO local_error_mirror_events VALUES (1)"},
				&pgproto3.Bind{PreparedStatement: "write"}, &pgproto3.Execute{},
			}
			code := "26000"
			switch kind {
			case "missing_bind":
				batch = append(batch, &pgproto3.Bind{PreparedStatement: "missing"})
			case "missing_describe":
				batch = append(batch, &pgproto3.Describe{ObjectType: 'S', Name: "missing"})
			case "duplicate_parse":
				batch = append(batch, &pgproto3.Parse{Name: "existing", Query: "SELECT 12"})
				code = "42P05"
			}
			steps = append(steps, ready(append(batch, &pgproto3.Sync{})...), simpleQuery("SELECT 1"))
			faultReply := []string{"ParseComplete", "BindComplete", "CommandComplete INSERT 0 1"}
			if kind == "no_error" {
				want = append(want, append(faultReply, "ReadyForQuery T"),
					[]string{"RowDescription", "DataRow 1", "CommandComplete SELECT 1", "ReadyForQuery T"})
			} else {
				want = append(want, append(faultReply, "ErrorResponse "+code, "ReadyForQuery E"),
					[]string{"ErrorResponse 25P02", "ReadyForQuery E"})
			}
			steps = append(steps, simpleQuery("ROLLBACK TO SAVEPOINT before_error"), simpleQuery("COMMIT"),
				simpleQuery("INSERT INTO local_error_mirror_barrier VALUES (99)"), simpleQuery("SELECT 1"))
			want = append(want, []string{"CommandComplete ROLLBACK", "ReadyForQuery T"},
				[]string{"CommandComplete COMMIT", "ReadyForQuery I"},
				[]string{"CommandComplete INSERT 0 1", "ReadyForQuery I"},
				[]string{"RowDescription", "DataRow 1", "CommandComplete SELECT 1", "ReadyForQuery I"})
			var replies [][]pgproto3.BackendMessage
			for _, step := range steps {
				replies = append(replies, client.do(t, step))
			}
			requireReplies(t, replies, want...)

			observer, err := shadow.Connect(ctx, "postgres")
			require.NoError(t, err)
			defer observer.Close(context.Background())
			// The marker's later checkout is in the same FIFO. Seeing it commit
			// proves replay passed recovery and COMMIT, without closing the queue
			// or treating an arbitrary delay as proof of completion.
			require.EventuallyWithT(t, func(collect *assert.CollectT) {
				var observed bool
				if assert.NoError(collect, observer.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM local_error_mirror_barrier WHERE id = 99)").Scan(&observed)) {
					assert.True(collect, observed, "shadow must reach the post-commit FIFO marker")
				}
			}, 10*time.Second, 10*time.Millisecond)
			for _, pg := range []*itest.Postgres{backend, shadow} {
				observer, err := pg.Connect(ctx, "postgres")
				require.NoError(t, err)
				defer observer.Close(context.Background())
				var rows []int32
				require.NoError(t, observer.QueryRow(ctx, "SELECT COALESCE(array_agg(id ORDER BY id), '{}'::int[]) FROM local_error_mirror_events").Scan(&rows))
				require.Equal(t, []int32{10}, rows, "source and shadow retain only the pre-savepoint write")
			}
		})
	}
}
