// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/pg-proxy/pkg/query"
)

const testReplyFlushSize = 10_240 // the default PostgresMessageBufferSize

// rangeScanReply returns a reply like the reply to
// SELECT aid, bid, abalance, filler FROM pgbench_accounts: one DataRow for each row,
// each with a filler of fillerLen bytes.
func rangeScanReply(rows, fillerLen int) []pgproto3.BackendMessage {
	return filledReply(rows, fillerLen, 'x')
}

// filledReply is rangeScanReply with fillers made of the fill byte.
func filledReply(rows, fillerLen int, fill byte) []pgproto3.BackendMessage {
	reply := []pgproto3.BackendMessage{&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
		{Name: []byte("aid")}, {Name: []byte("bid")}, {Name: []byte("abalance")}, {Name: []byte("filler")},
	}}}
	filler := bytes.Repeat([]byte{fill}, fillerLen)
	for i := range rows {
		reply = append(reply, &pgproto3.DataRow{Values: [][]byte{[]byte(strconv.Itoa(i + 1)), []byte("1"), []byte("0"), filler}})
	}
	return append(reply,
		&pgproto3.CommandComplete{CommandTag: []byte("SELECT " + strconv.Itoa(rows))},
		&pgproto3.ReadyForQuery{TxStatus: 'I'})
}

// reusableReplyLink returns a link that sends the messages of reply in order, and a function
// that rewinds it to the first message.
func reusableReplyLink(reply []pgproto3.BackendMessage) (*testLink, func()) {
	next := 0
	backendLink := &testLink{
		nextExpectation: func() query.ReplyExpectation { return query.QueryReply },
		receive: func() (pgproto3.BackendMessage, error) {
			msg := reply[next]
			next++
			return msg, nil
		},
	}
	return backendLink, func() { next = 0 }
}

// encodeReply returns the encoded reply and the length of each client write that flushPostgres
// makes for it: one write each time the buffered bytes reach flushSize, and one for the rest.
func encodeReply(t *testing.T, reply []pgproto3.BackendMessage, flushSize int) ([]byte, []int) {
	t.Helper()
	var encoded []byte
	var writes []int
	pending := 0
	for _, msg := range reply {
		before := len(encoded)
		var err error
		encoded, err = msg.Encode(encoded)
		require.NoError(t, err)
		pending += len(encoded) - before
		if pending >= flushSize {
			writes = append(writes, pending)
			pending = 0
		}
	}
	if pending > 0 {
		writes = append(writes, pending)
	}
	return encoded, writes
}

// Replies of every size reach the client with the same bytes in the same writes, with the
// reply buffer pool off and on, also when the next replies on the session reuse its buffers.
// The session's retained buffer stays at maxRetainedReplyBufCap or smaller.
func TestFlushPostgresReplySizes(t *testing.T) {
	largeFirstRow := rangeScanReply(20, 84)
	largeFirstRow[1] = &pgproto3.DataRow{Values: [][]byte{[]byte("1"), []byte("1"), []byte("0"), bytes.Repeat([]byte("y"), 4<<10)}}
	for _, test := range []struct {
		name  string
		reply []pgproto3.BackendMessage
	}{
		{name: "small reply", reply: rangeScanReply(1, 84)},
		{name: "reply larger than half of the retained buffer", reply: rangeScanReply(6, 84)},
		{name: "reply larger than the flush size", reply: rangeScanReply(100, 84)},
		{name: "one row larger than the retained buffer", reply: rangeScanReply(1, 4<<10)},
		{name: "large first row, then small rows", reply: largeFirstRow},
		{name: "one row larger than a pooled buffer", reply: rangeScanReply(1, pooledReplyBufCap+1)},
		{name: "one row larger than the pool limit", reply: rangeScanReply(1, maxPooledReplyBufCap+1)},
	} {
		for _, pool := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, pool %v", test.name, pool), func(t *testing.T) {
				wantBytes, wantWrites := encodeReply(t, test.reply, testReplyFlushSize)
				clientConn := &writeRecordingConn{}
				s := New(Config{Client: &testClient{}, ClientConn: clientConn, PostgresMsgBufferSize: testReplyFlushSize, ReplyBufferPool: pool})
				for round := range 3 {
					clientConn.written, clientConn.writeLens = nil, nil
					backendLink, _ := reusableReplyLink(test.reply)
					s.setLink(backendLink, nil)

					_, err := s.flushPostgres()
					require.NoError(t, err, "round %d", round)
					require.True(t, bytes.Equal(wantBytes, clientConn.written), "round %d: the client got other bytes", round)
					require.Equal(t, wantWrites, clientConn.writeLens, "round %d", round)
					require.LessOrEqual(t, cap(s.clientReplyBuf), maxRetainedReplyBufCap, "round %d", round)
				}
			})
		}
	}
}

// When an error stops a reply, the rows that came before the error still reach the client,
// with the reply buffer pool off and on. With the pool on, they reach it before the buffer goes
// back to the pool.
func TestFlushPostgresLargeReplyDeliversRowsBeforeError(t *testing.T) {
	rows := rangeScanReply(20, 84)
	rows = rows[:len(rows)-2] // without CommandComplete and ReadyForQuery
	wantRows, _ := encodeReply(t, rows, testReplyFlushSize)
	require.Greater(t, len(wantRows), maxRetainedReplyBufCap)
	require.Less(t, len(wantRows), testReplyFlushSize, "the rows must stay in the buffer until the error")

	reply := append(rows[:len(rows):len(rows)], &pgproto3.ErrorResponse{
		Severity: "FATAL", Code: "57P01", Message: "terminating connection due to administrator command",
	})
	for _, pool := range []bool{false, true} {
		t.Run(fmt.Sprintf("pool %v", pool), func(t *testing.T) {
			errorLink, _ := reusableReplyLink(reply)
			clientConn := &writeRecordingConn{}
			s := New(Config{
				Client: &testClient{}, ClientConn: clientConn, InitialLink: errorLink,
				PostgresMsgBufferSize: testReplyFlushSize, ReplyBufferPool: pool,
			})

			_, err := s.flushPostgres()
			require.Error(t, err)
			require.True(t, bytes.HasPrefix(clientConn.written, wantRows), "the rows before the error did not reach the client")
			require.LessOrEqual(t, cap(s.clientReplyBuf), maxRetainedReplyBufCap)
		})
	}
}

// poisonConn takes a buffer from replyBufPool, overwrites all of it, and returns it before it
// records each write. If flushPostgres returned its buffer to the pool before its last write,
// the pool would give that buffer to poisonConn, and the write would contain the poison bytes.
type poisonConn struct {
	writeRecordingConn
}

func (c *poisonConn) Write(p []byte) (int, error) {
	buf := replyBufPool.Get().(*[]byte)
	all := (*buf)[:cap(*buf)]
	for i := range all {
		all[i] = 0xEE
	}
	replyBufPool.Put(buf)
	return c.writeRecordingConn.Write(p)
}

// flushPostgres returns a pooled buffer only after its last write, also when an error ends the
// reply.
func TestFlushPostgresReturnsPooledBufferAfterLastWrite(t *testing.T) {
	complete := rangeScanReply(20, 84)
	rows := complete[: len(complete)-2 : len(complete)-2]
	failed := append(rows, &pgproto3.ErrorResponse{Severity: "FATAL", Code: "57P01", Message: "terminating connection"})
	for _, test := range []struct {
		name    string
		reply   []pgproto3.BackendMessage
		want    []pgproto3.BackendMessage
		wantErr bool
	}{
		{name: "complete reply", reply: complete, want: complete},
		{name: "reply that an error ends", reply: failed, want: rows, wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			want, _ := encodeReply(t, test.want, testReplyFlushSize)
			clientConn := &poisonConn{}
			backendLink, _ := reusableReplyLink(test.reply)
			s := New(Config{Client: &testClient{}, ClientConn: clientConn, InitialLink: backendLink, PostgresMsgBufferSize: testReplyFlushSize, ReplyBufferPool: true})

			_, err := s.flushPostgres()
			if test.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.True(t, bytes.HasPrefix(clientConn.written, want), "a write contained bytes from another use of the buffer")
		})
	}
}

// Sessions that forward replies at the same time get only their own bytes, so no buffer is in
// two replies at once.
func TestFlushPostgresConcurrentSessionsKeepTheirOwnBytes(t *testing.T) {
	const sessions, rounds = 16, 300
	type expected struct {
		reply []pgproto3.BackendMessage
		bytes []byte
	}
	all := make([][]expected, sessions)
	for i := range sessions {
		fill := byte('a' + i)
		for _, reply := range [][]pgproto3.BackendMessage{
			filledReply(1, 84, fill), filledReply(8, 84, fill), filledReply(100, 84, fill), filledReply(1, 4<<10, fill),
		} {
			want, _ := encodeReply(t, reply, testReplyFlushSize)
			all[i] = append(all[i], expected{reply: reply, bytes: want})
		}
	}
	errs := make(chan error, sessions)
	var wg sync.WaitGroup
	for i := range sessions {
		wg.Add(1)
		go func(replies []expected) {
			defer wg.Done()
			clientConn := &writeRecordingConn{}
			s := New(Config{Client: &testClient{}, ClientConn: clientConn, PostgresMsgBufferSize: testReplyFlushSize, ReplyBufferPool: true})
			for round := range rounds {
				r := replies[round%len(replies)]
				clientConn.written, clientConn.writeLens = nil, nil
				backendLink, _ := reusableReplyLink(r.reply)
				s.setLink(backendLink, nil)
				if _, err := s.flushPostgres(); err != nil {
					errs <- err
					return
				}
				if !bytes.Equal(r.bytes, clientConn.written) {
					errs <- fmt.Errorf("round %d: the client got bytes of another reply", round)
					return
				}
			}
		}(all[i])
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

type discardConn struct{ net.Conn }

func (discardConn) Write(p []byte) (int, error) { return len(p), nil }

// allocsPerReply returns the allocations that flushPostgres makes to forward reply, after one
// reply has set up the session's buffers.
func allocsPerReply(t *testing.T, reply []pgproto3.BackendMessage, pool bool) float64 {
	t.Helper()
	backendLink, rewind := reusableReplyLink(reply)
	s := New(Config{Client: &testClient{}, ClientConn: discardConn{}, PostgresMsgBufferSize: testReplyFlushSize, ReplyBufferPool: pool})
	forward := func() {
		rewind()
		s.setLink(backendLink, nil)
		if _, err := s.flushPostgres(); err != nil {
			t.Fatal(err)
		}
	}
	forward()
	return testing.AllocsPerRun(100, forward)
}

// With the reply buffer pool on, a reply larger than the flush size makes no more allocations
// than a small reply: it grows neither the session's retained buffer nor a new buffer each time.
// With the pool off, the large reply grows its own buffer, as before the pool.
func TestFlushPostgresLargeReplyAllocations(t *testing.T) {
	if raceEnabled {
		t.Skip("with the race detector, sync.Pool drops some buffers, so the allocations vary")
	}
	small, large := rangeScanReply(1, 84), rangeScanReply(100, 84)
	require.LessOrEqual(t, allocsPerReply(t, large, true), allocsPerReply(t, small, true), "allocations for a 100-row reply with the pool on")
	require.Greater(t, allocsPerReply(t, large, false), allocsPerReply(t, small, false), "with the pool off, a 100-row reply must grow its own buffer")
}

// BenchmarkFlushPostgresReply forwards one reply for each iteration, with the reply buffer pool
// off and on. Its allocation counts show that, with the pool on, a reply of many rows does not
// grow a new buffer each time.
func BenchmarkFlushPostgresReply(b *testing.B) {
	for _, bench := range []struct {
		name            string
		rows, fillerLen int
	}{
		{name: "1 row", rows: 1, fillerLen: 84},
		{name: "5 rows", rows: 5, fillerLen: 84},
		{name: "100 rows", rows: 100, fillerLen: 84},
		{name: "1 row of 4 KiB", rows: 1, fillerLen: 4 << 10},
		{name: "1 row of 1 MiB", rows: 1, fillerLen: 1 << 20},
	} {
		for _, pool := range []bool{false, true} {
			b.Run(fmt.Sprintf("pool=%v/%s", pool, bench.name), func(b *testing.B) {
				backendLink, rewind := reusableReplyLink(rangeScanReply(bench.rows, bench.fillerLen))
				s := New(Config{Client: &testClient{}, ClientConn: discardConn{}, PostgresMsgBufferSize: testReplyFlushSize, ReplyBufferPool: pool})
				b.ReportAllocs()
				for b.Loop() {
					rewind()
					s.setLink(backendLink, nil)
					if _, err := s.flushPostgres(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

type rawRowsTestLink struct {
	*testLink
	peekMessageType func() (byte, error)
	receiveRawRow   func() (pgproto3.BackendMessage, error)
}

func (l *rawRowsTestLink) PeekMessageType() (byte, error) {
	return l.peekMessageType()
}

func (l *rawRowsTestLink) ReceiveRaw() (pgproto3.BackendMessage, error) {
	return l.receiveRawRow()
}

type rowObserver struct {
	NoopObserver
	rows int
}

func (o *rowObserver) OnBackendMessage(msg pgproto3.BackendMessage) {
	if _, ok := msg.(*pgproto3.DataRow); ok {
		o.rows++
	}
}

func TestFlushPostgresRawRows(t *testing.T) {
	reply := rangeScanReply(2, 1024)
	rowBytes, _ := encodeReply(t, reply[1:3], testReplyFlushSize)
	want, _ := encodeReply(t, reply, testReplyFlushSize)
	for _, name := range []string{"raw", "raw defers", "read error", "hook", "observer"} {
		t.Run(name, func(t *testing.T) {
			frontend := pgproto3.NewFrontend(bytes.NewReader(rowBytes), io.Discard)
			client := &writeRecordingConn{}
			observer := &rowObserver{}
			messageTypes := []byte{'T', 'D', 'D', 'C', 'Z'}
			next := 0
			rawCalls, peekCalls := 0, 0
			typed := &testLink{
				nextExpectation: func() query.ReplyExpectation { return query.QueryReply },
				receive: func() (pgproto3.BackendMessage, error) {
					msg := reply[next]
					next++
					return msg, nil
				},
			}
			backend := &rawRowsTestLink{
				testLink: typed,
				peekMessageType: func() (byte, error) {
					peekCalls++
					return messageTypes[next], nil
				},
				receiveRawRow: func() (pgproto3.BackendMessage, error) {
					rawCalls++
					require.Equal(t, byte('D'), messageTypes[next])
					switch name {
					case "raw defers":
						return nil, fmt.Errorf("raw receive: %w", pgproto3.ErrRawReceiveUnavailable)
					case "read error":
						return nil, io.ErrUnexpectedEOF
					}
					next++
					msg, err := frontend.ReceiveRaw()
				if err != nil {
					return nil, err
				}
				return msg, nil
				},
			}
			cfg := Config{Client: &testClient{}, ClientConn: client, InitialLink: backend,
				PostgresMsgBufferSize: testReplyFlushSize, ReplyBufferPool: true}
			switch name {
			case "hook":
				cfg.Hooks.BackendMessage = observer.OnBackendMessage
			case "observer":
				cfg.Observers = []Observer{observer}
			}
			s := New(cfg)

			_, err := s.flushPostgres()
			if name == "read error" {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
				require.Equal(t, 1, rawCalls)
				require.Equal(t, 1, typed.calls.receive)
				return
			}
			require.NoError(t, err)
			require.Equal(t, want, client.written)
			require.LessOrEqual(t, cap(s.clientReplyBuf), maxRetainedReplyBufCap)
			switch name {
			case "raw":
				require.Equal(t, 5, peekCalls)
				require.Equal(t, 2, rawCalls)
				require.Equal(t, 3, typed.calls.receive)
			case "raw defers":
				require.Equal(t, 5, peekCalls)
				require.Equal(t, 2, rawCalls)
				require.Equal(t, 5, typed.calls.receive)
			default:
				require.Zero(t, peekCalls)
				require.Zero(t, rawCalls)
				require.Equal(t, 2, observer.rows)
			}
		})
	}
}
