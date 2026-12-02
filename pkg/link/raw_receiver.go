// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package link

import "github.com/jackc/pgx/v5/pgproto3"

// RawRowsReceiver is an optional capability on a Link. It returns either a
// typed backend message or consecutive encoded DataRows. The raw bytes are
// valid until the next receive.
type RawRowsReceiver interface {
	ReceiveRawRows(maxBytes int) (msg pgproto3.BackendMessage, rows []byte, count int, err error)
}

// ReceiveRawRows reads a DataRow batch or decodes the next control message.
func (link *SessionLink) ReceiveRawRows(maxBytes int) (pgproto3.BackendMessage, []byte, int, error) {
	frame, count, err := link.pgConn.ReceiveRawBatch('D', maxBytes)
	if err != nil {
		return nil, nil, 0, err
	}
	if frame == nil {
		msg, err := link.Receive()
		return msg, nil, 0, err
	}
	if frame[0] == 'D' {
		return nil, frame, count, nil
	}
	msg, err := link.pgConn.DecodeRaw(frame)
	if _, ok := msg.(*pgproto3.ParameterStatus); ok {
		link.marks |= MarkParameterStatus
	}
	return msg, nil, 0, err
}
