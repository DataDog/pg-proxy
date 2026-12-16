// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package link

import "github.com/jackc/pgx/v5/pgproto3"

// RawDataRowReceiver is an optional link capability for reading raw DataRows.
type RawDataRowReceiver interface {
	PeekMessageType() (byte, error)
	ReceiveRaw() (pgproto3.BackendMessage, error)
}

// PeekMessageType returns the next backend message type without consuming the message.
func (link *SessionLink) PeekMessageType() (byte, error) {
	return link.pgConn.PeekMessageType()
}

// ReceiveRaw reads one backend message without decoding its body.
// A returned message borrows storage until the next call that reads or peeks
// at the backend. [pgproto3.ErrRawReceiveUnavailable] defers to Receive.
func (link *SessionLink) ReceiveRaw() (pgproto3.BackendMessage, error) {
	msg, err := link.pgConn.ReceiveRaw()
	if err != nil {
		return nil, err
	}
	return msg, nil
}
