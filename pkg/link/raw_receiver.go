// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package link

import "github.com/jackc/pgx/v5/pgproto3"

// MessageOrDataRowsReceiver is an optional capability on a Link. It returns either a
// typed backend message or consecutive encoded DataRows. The raw bytes are
// valid until the next call that reads or peeks at the backend.
type MessageOrDataRowsReceiver interface {
	ReceiveMessage(maxBytes int) (msg pgproto3.BackendMessage, rows []byte, count int, err error)
}

// ReceiveMessage returns a typed backend message or a batch of encoded DataRows.
func (link *SessionLink) ReceiveMessage(maxBytes int) (pgproto3.BackendMessage, []byte, int, error) {
	kind, err := link.pgConn.PeekMessageType()
	if err != nil {
		return nil, nil, 0, err
	}
	if kind == 'D' {
		raw, count, err := link.pgConn.ReceiveRawBatch(kind, maxBytes)
		if raw != nil || err != nil {
			return nil, raw, count, err
		}
	}
	msg, err := link.Receive()
	return msg, nil, 0, err
}
