// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package link

import "github.com/jackc/pgx/v5/pgproto3"

// DataRowBatchReceiver is an optional link capability for reading raw DataRows.
type DataRowBatchReceiver interface {
	PeekMessageType() (byte, error)
	ReceiveMessageBatch(maxBytes int) ([]pgproto3.BackendMessage, error)
}

// PeekMessageType returns the next backend message type without consuming the message.
func (link *SessionLink) PeekMessageType() (byte, error) {
	return link.pgConn.PeekMessageType()
}

// ReceiveMessageBatch reads consecutive *pgproto3.RawDataRow messages. A nil batch and nil error
// leaves the pending message for Receive. The batch borrows storage until the
// next call that reads or peeks at the backend.
func (link *SessionLink) ReceiveMessageBatch(maxBytes int) ([]pgproto3.BackendMessage, error) {
	return link.pgConn.ReceiveRawBatch(pgproto3.DataRowMessageType, maxBytes)
}
