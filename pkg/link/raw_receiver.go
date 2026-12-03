// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package link

import "github.com/jackc/pgx/v5/pgproto3"

// MessageOrDataRowsReceiver returns one typed message or a batch of raw DataRows.
// The slice and its messages are valid until the next receive or peek on the link.
type MessageOrDataRowsReceiver interface {
	ReceiveMessage(maxBytes int, allowRawRows bool) ([]pgproto3.BackendMessage, error)
}

// ReceiveMessage reads one typed backend message or, when allowed, a batch of raw DataRows.
func (link *SessionLink) ReceiveMessage(maxBytes int, allowRawRows bool) ([]pgproto3.BackendMessage, error) {
	if allowRawRows {
		kind, err := link.pgConn.PeekMessageType()
		if err != nil {
			return nil, err
		}
		if kind == 'D' {
			messages, err := link.pgConn.ReceiveRawBatch(kind, maxBytes)
			if messages != nil || err != nil {
				return messages, err
			}
		}
	}

	msg, err := link.Receive()
	if err != nil {
		return nil, err
	}
	link.typedReply[0] = msg
	return link.typedReply[:], nil
}
