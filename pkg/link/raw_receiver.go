// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package link

import "github.com/jackc/pgx/v5/pgproto3"

// MessageOrDataRowsReceiver is an optional capability on a Link. It returns either a
// typed backend message or consecutive encoded DataRows. The raw bytes are
// valid until the next receive.
type MessageOrDataRowsReceiver interface {
	ReceiveMessageOrDataRows(maxBytes int) (msg pgproto3.BackendMessage, rows []byte, count int, err error)
}

// ReceiveMessageOrDataRows returns a typed backend message or a batch of encoded DataRows.
func (link *SessionLink) ReceiveMessageOrDataRows(maxBytes int) (pgproto3.BackendMessage, []byte, int, error) {
	raw, count, err := link.pgConn.ReceiveRawBatch('D', maxBytes)
	if err != nil {
		return nil, nil, 0, err
	}
	if raw == nil {
		msg, err := link.Receive()
		return msg, nil, 0, err
	}
	if raw[0] == 'D' {
		return nil, raw, count, nil
	}
	msg, err := link.pgConn.DecodeRawMessage(raw)
	if _, ok := msg.(*pgproto3.ParameterStatus); ok {
		link.marks |= MarkParameterStatus
	}
	return msg, nil, 0, err
}
