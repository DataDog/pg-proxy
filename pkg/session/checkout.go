// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/DataDog/pg-proxy/pkg/link"
	"github.com/DataDog/pg-proxy/pkg/mirror"
	"github.com/DataDog/pg-proxy/pkg/prepared"
	"github.com/DataDog/pg-proxy/pkg/query"
)

// linkProtocol is the part of a link the session reads and tracks. It leaves
// out linkSender's methods, so a mirroring checkout's sends can't skip its tap,
// and Cancel and ForceClose, which go through the session's AbortHandle.
type linkProtocol interface {
	Receive() (pgproto3.BackendMessage, error)
	NextExpectation() query.ReplyExpectation
	ResolveNextExpectation()
	DiscardUntilSync()
	Idle() bool
	HandleReadyForQuery(txStatus query.TxStatus)
	RecordNewNamedPreparedStmt(preparedStatement prepared.PreparedStatement) error
	RecordExistingNamedPreparedStmtUsed(preparedStatement prepared.PreparedStatement) error
	HasExistingNamedPreparedStmt(preparedStatement prepared.PreparedStatement) bool
}

// linkSender is the part of a link a traffic mirror must observe.
type linkSender interface {
	Send(msg pgproto3.FrontendMessage, expectation query.ReplyExpectation)
	Flush() error
	MarkSession(marks link.SessionMarks)
	UsesSessionMarks() bool
	Release() error
}

var (
	_ linkProtocol = link.Link(nil)
	_ linkSender   = link.Link(nil)
	_ linkSender   = (*mirror.Tap)(nil)
)

// checkout is the link the session holds from checkout to release. Both fields
// hold that link, except that a mirroring checkout puts its *mirror.Tap in
// linkSender, so every send also feeds the shadow. The zero value holds no link.
//
// checkout has no Cancel or ForceClose, so it is not a link.Link and can't be
// passed where one is expected. Hooks, observers and AbortHandleFor get the bare
// link from setLink.
type checkout struct {
	linkProtocol
	linkSender
	typedReply [1]pgproto3.BackendMessage
}

func newCheckout(backendLink link.Link, tap *mirror.Tap) checkout {
	if backendLink == nil {
		return checkout{} // no link: no tap either, so held and tap agree
	}
	if tap == nil { // a nil *Tap stored in linkSender would not be a nil interface
		return checkout{linkProtocol: backendLink, linkSender: backendLink}
	}
	return checkout{linkProtocol: backendLink, linkSender: tap}
}

func (c *checkout) ReceiveMessage(maxBytes int, allowRawRows bool) ([]pgproto3.BackendMessage, error) {
	if receiver, ok := c.linkProtocol.(link.MessageOrDataRowsReceiver); ok {
		return receiver.ReceiveMessage(maxBytes, allowRawRows)
	}
	msg, err := c.Receive()
	if err != nil {
		return nil, err
	}
	c.typedReply[0] = msg
	return c.typedReply[:], nil
}

// held reports whether the session holds a link.
func (c checkout) held() bool { return c.linkProtocol != nil }

// bare returns the checked-out link, or nil when none is held.
func (c checkout) bare() link.Link {
	backendLink, _ := c.linkProtocol.(link.Link)
	return backendLink
}

// tap returns the checkout's mirror tap, or nil when it does not mirror.
func (c checkout) tap() *mirror.Tap {
	tap, _ := c.linkSender.(*mirror.Tap)
	return tap
}
