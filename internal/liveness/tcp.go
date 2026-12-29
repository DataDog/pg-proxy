// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

// Package liveness detects TCP peer shutdown without consuming buffered data.
package liveness

import (
	"crypto/tls"
	"errors"
	"net"
	"syscall"

	"golang.org/x/sys/unix"

	pgproxy "github.com/DataDog/pg-proxy"
)

// Probe observes a socket without reading it.
type Probe interface{ IsDisconnected() bool }

// pollRDHUP is the Linux-specific POLLRDHUP event flag (peer closed writing
// half of the connection). On non-Linux platforms poll() silently ignores
// unknown event bits, so the probe degrades to only detecting POLLERR/POLLHUP.
// This is acceptable because pg-proxy only runs on Linux in production.
const pollRDHUP = 0x2000

// tcpLivenessProbe checks a TCP socket for disconnection using poll(2) with
// POLLRDHUP on the raw file descriptor.
type tcpLivenessProbe struct {
	rawConn syscall.RawConn
}

// IsDisconnected performs a non-blocking poll on the socket to detect whether
// the peer has closed the connection. Unlike MSG_PEEK-based approaches, POLLRDHUP
// detects FIN at the TCP layer regardless of buffered data in the receive queue,
// so pipelined client messages do not mask a disconnection.
func (p *tcpLivenessProbe) IsDisconnected() bool {
	var disconnected bool
	err := p.rawConn.Control(func(fd uintptr) {
		fds := []unix.PollFd{{
			Fd:     int32(fd),
			Events: pollRDHUP,
		}}
		n, err := unix.Poll(fds, 0) // timeout=0: non-blocking
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				// Signal interrupted the call, not a disconnect.
				return
			}
			pgproxy.Logger().Warn("unexpected poll error on TCP socket", "fd", fd, "err", err)
			disconnected = true
			return
		}
		if n > 0 && fds[0].Revents&(pollRDHUP|unix.POLLERR|unix.POLLHUP) != 0 {
			disconnected = true
		}
	})
	if err != nil {
		pgproxy.Logger().Warn("TCP liveness raw connection control failed", "err", err)
		disconnected = true
	}
	return disconnected
}

// NewTCP creates a probe for the given connection, unwrapping
// TLS if necessary. Returns nil if the connection is not TCP.
//
// For TLS connections, the probe operates on the raw TCP socket below the TLS
// layer. POLLRDHUP detects FIN/RST at the TCP level regardless of buffered
// ciphertext, so TLS close_notify-only disconnects (without TCP shutdown) are
// not detected. In practice this is fine: PostgreSQL clients close the socket
// directly.
func NewTCP(conn net.Conn) Probe {
	// Unwrap TLS to poll the underlying TCP socket.
	if tlsConn, ok := conn.(*tls.Conn); ok {
		conn = tlsConn.NetConn()
	}

	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		return nil
	}

	rawConn, err := tcpConn.SyscallConn()
	if err != nil {
		pgproxy.Logger().Warn("failed to get syscall connection for TCP liveness probe", "err", err)
		return nil
	}

	return &tcpLivenessProbe{rawConn: rawConn}
}
