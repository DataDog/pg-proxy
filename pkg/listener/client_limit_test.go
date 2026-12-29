// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package listener

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/DataDog/pg-proxy/pkg/protocol"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

func TestClientLimitRejectsHeaderBeforeReadingBody(t *testing.T) {
	for _, authenticate := range []bool{false, true} {
		name := "without authentication"
		if authenticate {
			name = "with authentication"
		}
		t.Run(name, func(t *testing.T) {
			engine, admission, _, err := newTestListener(t.Context())
			require.NoError(t, err)
			defer engine.Close()
			engine.cfg.ClientMessageLimit = 64
			engine.cfg.AuthenticationMessageLimit = 256
			if authenticate {
				engine.cfg.Hooks.Authenticate = func(_ context.Context, _ StartupRequest, _ StartupResult[struct{}], ex protocol.Exchange) (AuthenticationResult, error) {
					_, err := protocol.GetCleartextPassword(ex)
					return AuthenticationResult{Service: "app"}, err
				}
			}
			connect := func() (net.Conn, *pgproto3.Frontend) {
				conn := testListenerConn(t, engine)
				frontend := pgproto3.NewFrontend(conn, conn)
				_, err := conn.Write(startupPacket(t))
				require.NoError(t, err)
				if authenticate {
					msg, err := frontend.Receive()
					require.NoError(t, err)
					require.IsType(t, &pgproto3.AuthenticationCleartextPassword{}, msg)
					// Authentication is allowed to exceed the subsequent SQL limit.
					frontend.Send(&pgproto3.PasswordMessage{Password: strings.Repeat("x", 128)})
					require.NoError(t, frontend.Flush())
				}
				for {
					msg, err := frontend.Receive()
					require.NoError(t, err)
					if _, ok := msg.(*pgproto3.ReadyForQuery); ok {
						break
					}
				}
				return conn, frontend
			}
			_, healthy := connect()
			conn, oversized := connect()
			// Advertise a 1 GiB Bind body without sending any body bytes.
			// Rejection must finish without waiting for or allocating the body.
			_, err = conn.Write([]byte{'B', 0x40, 0, 0, 4})
			require.NoError(t, err)
			msg, err := oversized.Receive()
			require.NoError(t, err)
			response, ok := msg.(*pgproto3.ErrorResponse)
			require.True(t, ok)
			require.Equal(t, "FATAL", response.Severity)
			require.Equal(t, pgerrcode.ProgramLimitExceeded, response.Code)
			require.Equal(t, (&pgproto3.ExceededMaxBodyLenErr{MaxExpectedBodyLen: 64, ActualBodyLen: 1 << 30}).Error(), response.Detail)
			_, err = oversized.Receive()
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			require.Eventually(t, func() bool { return admission.GetGlobalCount() == 1 }, time.Second, time.Millisecond)
			healthy.Send(&pgproto3.Terminate{})
			require.NoError(t, healthy.Flush())
			_, err = healthy.Receive()
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			require.Eventually(t, func() bool { return admission.GetGlobalCount() == 0 }, time.Second, time.Millisecond)
		})
	}
}

func TestNegativeClientLimitFailsBeforeListen(t *testing.T) {
	_, err := New(t.Context(), Config[struct{}]{ClientMessageLimit: -1})
	require.ErrorContains(t, err, "client message limit")
}
