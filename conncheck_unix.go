//go:build unix

package redis

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"syscall"
)

var errUnexpectedRead = errors.New("unexpected read from idle connection")

// connCheck does a non-blocking read on the socket of an idle connection. A healthy idle connection has
// nothing to read (EAGAIN); EOF, a reset or stray bytes mean the peer closed it or the stream is out of sync.
// (SetReadDeadline(now)+Read cannot be used: Go fails the read on the expired deadline before it looks at the
// socket, so a closed peer would go unnoticed.)
func connCheck(conn net.Conn) error {
	if tc, ok := conn.(*tls.Conn); ok {
		conn = tc.NetConn()
	}

	sc, ok := conn.(syscall.Conn)
	if !ok {
		return nil
	}

	rc, err := sc.SyscallConn()
	if err != nil {
		return err
	}

	var sysErr error

	err = rc.Read(func(fd uintptr) bool {
		var buf [1]byte

		n, err := syscall.Read(int(fd), buf[:])

		switch {
		case n == 0 && err == nil:
			sysErr = io.EOF
		case n > 0:
			sysErr = errUnexpectedRead
		case err == syscall.EAGAIN || err == syscall.EWOULDBLOCK:
			sysErr = nil
		default:
			sysErr = err
		}

		return true
	})
	if err != nil {
		return err
	}

	return sysErr
}
