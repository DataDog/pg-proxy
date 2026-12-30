// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

func TestClientLimitProtocolCycles(t *testing.T) {
	for name, messages := range map[string][]pgproto3.FrontendMessage{
		"simple query":     {&pgproto3.Query{String: "SELECT 1"}},
		"text parameter":   {&pgproto3.Parse{Query: "SELECT $1"}, &pgproto3.Bind{Parameters: [][]byte{[]byte("example")}}, &pgproto3.Execute{}, &pgproto3.Sync{}},
		"binary parameter": {&pgproto3.Parse{Query: "SELECT $1"}, &pgproto3.Bind{ParameterFormatCodes: []int16{1}, Parameters: [][]byte{{0, 1, 0, 255}}}, &pgproto3.Execute{}, &pgproto3.Sync{}},
		"many parameters":  {&pgproto3.Parse{Query: "SELECT $1, $2, $3"}, &pgproto3.Bind{Parameters: [][]byte{[]byte("one"), []byte("two"), []byte("three")}}, &pgproto3.Execute{}, &pgproto3.Sync{}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newCycleHarness(t, false)
			maxBody := 0
			for _, msg := range messages {
				maxBody = max(maxBody, len(encodeMessages(t, msg))-5)
			}
			replies := []pgproto3.BackendMessage{&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}, cycleReadyForQuery()}
			if len(messages) > 1 {
				replies = append([]pgproto3.BackendMessage{&pgproto3.ParseComplete{}, &pgproto3.BindComplete{}}, replies...)
			}
			script := h.script(t, messages, replies)
			// The largest message is accepted exactly at the configured boundary.
			client := h.newClient(func(cfg *Config) { cfg.Client.(*pgproto3.Backend).SetMaxBodyLen(maxBody) })
			require.NoError(t, client.run(script))
			// Zero preserves compatibility with unrestricted clients.
			client = h.newClient(func(cfg *Config) { cfg.Client.(*pgproto3.Backend).SetMaxBodyLen(0) })
			require.NoError(t, client.run(script))
		})
	}
}

func TestClientLimitRejectsOversizedMessages(t *testing.T) {
	for name, message := range map[string]pgproto3.FrontendMessage{
		"query one byte over":        &pgproto3.Query{String: strings.Repeat("x", 64)},
		"single text parameter":      &pgproto3.Bind{Parameters: [][]byte{make([]byte, 96)}},
		"single binary parameter":    &pgproto3.Bind{ParameterFormatCodes: []int16{1}, Parameters: [][]byte{make([]byte, 96)}},
		"aggregate small parameters": &pgproto3.Bind{Parameters: [][]byte{make([]byte, 24), make([]byte, 24), make([]byte, 24)}},
		"copy data":                  &pgproto3.CopyData{Data: make([]byte, 96)},
	} {
		t.Run(name, func(t *testing.T) {
			h := newCycleHarness(t, false)
			client := h.newClient(func(cfg *Config) { cfg.Client.(*pgproto3.Backend).SetMaxBodyLen(64) })
			encoded := encodeMessages(t, message)
			err := client.run(cycleScript{frontend: encoded})
			var oversized *pgproto3.ExceededMaxBodyLenErr
			require.ErrorAs(t, err, &oversized)
			require.Equal(t, len(encoded)-5, oversized.ActualBodyLen)
			require.Zero(t, h.backend.acquisitions.Load(), "oversized message must not reach a backend")
		})
	}
}

func TestClientLimitReleasesOpenTransaction(t *testing.T) {
	h := newCycleHarness(t, false)
	client := h.newClient(func(cfg *Config) { cfg.Client.(*pgproto3.Backend).SetMaxBodyLen(64) })
	input := encodeMessages(t, &pgproto3.Query{String: "BEGIN"})
	input = append(input, 'B', 0, 1, 0, 4)
	err := client.run(cycleScript{frontend: input, backend: encodeMessages[pgproto3.BackendMessage](t,
		&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")}, &pgproto3.ReadyForQuery{TxStatus: 'T'},
	)})
	var oversized *pgproto3.ExceededMaxBodyLenErr
	require.ErrorAs(t, err, &oversized)
	require.Nil(t, client.session.CurrentLink())
	require.Eventually(t, func() bool { return h.pool.Stat().AcquiredConns() == 0 }, time.Second, time.Millisecond)
	require.Zero(t, h.pool.Stat().IdleConns(), "an open transaction must not return to the idle pool")
}

func TestClientLimitCloseDoesNotWaitForClientToRead(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	backend := pgproto3.NewBackend(server, server)
	backend.SetMaxBodyLen(64)
	session := newPortableSession(t.Context(), backend, server, nil, nil)
	done := make(chan error, 1)
	go func() { done <- session.Run() }()
	header := []byte{'B', 0, 0, 0, 0}
	binary.BigEndian.PutUint32(header[1:], 1024+4)
	require.NoError(t, client.SetWriteDeadline(time.Now().Add(time.Second)))
	_, err := client.Write(header)
	require.NoError(t, err)
	select {
	case err := <-done:
		var oversized *pgproto3.ExceededMaxBodyLenErr
		require.True(t, errors.As(err, &oversized))
	case <-time.After(2 * time.Second):
		t.Fatal("session blocked writing to a client that never reads")
	}
}

func TestClientLimitPreservesBackendResponseErrors(t *testing.T) {
	for name, limit := range map[string]int{"disabled": 0, "enabled": 64} {
		t.Run(name, func(t *testing.T) {
			h := newCycleHarness(t, false)
			client := h.newClient(func(cfg *Config) {
				cfg.Client.(*pgproto3.Backend).SetMaxBodyLen(limit)
			})
			client.conn.frames = true
			err := client.run(cycleScript{
				frontend: encodeMessages(t, &pgproto3.Query{String: "SELECT 1"}),
				// Exceed pgx's response limit without allocating its advertised body.
				backend: []byte{'D', 0x40, 0, 0, 4},
			})
			var oversized *pgproto3.ExceededMaxBodyLenErr
			require.ErrorAs(t, err, &oversized)
			message, err := pgproto3.NewFrontend(bytes.NewReader(client.conn.lastWrite), io.Discard).Receive()
			require.NoError(t, err)
			response, ok := message.(*pgproto3.ErrorResponse)
			require.True(t, ok)
			require.Equal(t, "FATAL", response.Severity)
			require.Equal(t, pgerrcode.ConnectionFailure, response.Code)
			require.Contains(t, response.Message, "error receiving message from linked postgres conn")
			require.NotContains(t, response.Message, "client message exceeds configured size limit")
		})
	}
}
