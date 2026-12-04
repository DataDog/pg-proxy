// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package link

import "github.com/jackc/pgx/v5/pgproto3"

// RawDataRowReceiver is an optional link capability for reading raw DataRows.
type RawDataRowReceiver interface {
	PeekMessageType() (byte, error)
	ReceiveRawDataRow() (pgproto3.BackendMessage, error)
}

// PeekMessageType returns the next backend message type without consuming the message.
func (link *SessionLink) PeekMessageType() (byte, error) {
	return link.pgConn.PeekMessageType()
}

// ReceiveRawDataRow reads a DataRow as *pgproto3.RawBackendMessage after PeekMessageType returns 'D'.
// A nil message and nil error leaves the pending message for Receive. The row
// borrows storage until the next call that reads or peeks at the backend.
func (link *SessionLink) ReceiveRawDataRow() (pgproto3.BackendMessage, error) {
	return link.pgConn.ReceiveRaw()
}
