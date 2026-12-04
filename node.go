// Copyright 2015 Joel Wu
// Copyright 2012 Gary Burd
//
// Licensed under the Apache License, Version 2.0 (the "License"): you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package redis

import (
	"bufio"
	"bytes"
	"container/list"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"time"
)

type redisConn struct {
	c net.Conn
	t time.Time

	br *bufio.Reader
	bw *bufio.Writer
	ir *idleReader

	readTimeout  time.Duration
	writeTimeout time.Duration

	// Pending replies to be read in redis pipeling.
	pending int

	// Scratch space for formatting argument length.
	lenScratch [32]byte

	// Scratch space for formatting integer and float.
	numScratch [40]byte
}

// idleReader arms the read deadline of the connection before every Read, so a
// reply that stops arriving fails with a timeout after `timeout` of silence
// instead of blocking forever. A large reply that keeps flowing is not
// interrupted: every successful read starts a new window.
//
// Before this, receive() called SetWriteDeadline, which made Options.ReadTimeout
// a no-op: a node that stopped answering blocked the caller (and its pooled
// connection) indefinitely.
type idleReader struct {
	c       net.Conn
	timeout time.Duration

	// A blocking command (BLPOP, BZPOPMIN, ...) is legitimately silent for as long as its own timeout argument:
	// the reply deadline is then that time plus the normal timeout. A zero timeout argument blocks forever,
	// which means no deadline. Reset when the connection returns to the pool.
	blockFor time.Duration
	forever  bool
}

func (r *idleReader) Read(p []byte) (int, error) {
	switch {
	case r.forever || r.timeout <= 0:
		// also clears a deadline left over from an earlier read
		if err := r.c.SetReadDeadline(time.Time{}); err != nil {
			return 0, err
		}
	default:
		if err := r.c.SetReadDeadline(time.Now().Add(r.timeout + r.blockFor)); err != nil {
			return 0, err
		}
	}

	return r.c.Read(p)
}

// allowBlocking extends the reply deadline for a command that blocks on the server.
func (r *idleReader) allowBlocking(d time.Duration, forever bool) {
	if forever {
		r.forever = true
	} else if d > r.blockFor {
		r.blockFor = d
	}
}

func (r *idleReader) resetBlocking() {
	r.blockFor, r.forever = 0, false
}

type redisNode struct {
	address string

	conns     list.List
	keepAlive int
	aliveTime time.Duration

	connTimeout  time.Duration
	readTimeout  time.Duration
	writeTimeout time.Duration

	tlsConfig *tls.Config
	username  string
	password  string

	mutex sync.Mutex

	updateTime time.Time

	closed bool
}

func (node *redisNode) getConn() (*redisConn, error) {
	for {
		node.mutex.Lock()

		if node.closed {
			node.mutex.Unlock()

			return nil, fmt.Errorf("getConn: connection has been closed")
		}

		node.evictStaleLocked()

		// most recently used first: the idle tail then ages out and gets closed instead of being kept alive
		// forever by round-robin reuse
		elem := node.conns.Front()
		if elem == nil {
			node.mutex.Unlock()

			break
		}

		node.conns.Remove(elem)
		node.mutex.Unlock()

		conn := elem.Value.(*redisConn)
		if conn.healthy() {
			return conn, nil
		}

		// the peer closed it (idle timeout, restart, failover): do not hand a dead connection to a caller
		conn.shutdown()
	}

	return node.dial()
}

// authError is a failed AUTH: not a connectivity problem, so it must not be reported (or retried) as one.
type authError struct{ msg string }

func (e *authError) Error() string { return "AUTH failed: " + e.msg }

func (node *redisNode) dial() (*redisConn, error) {
	dialer := &net.Dialer{Timeout: node.connTimeout}

	var (
		c   net.Conn
		err error
	)

	if node.tlsConfig != nil {
		// the dialer's timeout covers the TLS handshake too
		c, err = tls.DialWithDialer(dialer, "tcp", node.address, node.tlsConfig.Clone())
	} else {
		c, err = dialer.Dial("tcp", node.address)
	}

	if err != nil {
		return nil, err
	}

	ir := &idleReader{c: c, timeout: node.readTimeout}

	conn := &redisConn{
		c:            c,
		br:           bufio.NewReader(ir),
		ir:           ir,
		bw:           bufio.NewWriter(c),
		readTimeout:  node.readTimeout,
		writeTimeout: node.writeTimeout,
	}

	if node.password != "" {
		if err = conn.authenticate(node.username, node.password); err != nil {
			conn.shutdown()

			return nil, err
		}
	}

	return conn, nil
}

func (conn *redisConn) authenticate(username, password string) error {
	args := []interface{}{password}
	if username != "" {
		args = []interface{}{username, password}
	}

	if err := conn.send("AUTH", args...); err != nil {
		return err
	}

	if err := conn.flush(); err != nil {
		return err
	}

	reply, err := conn.receive()
	if err != nil {
		return err
	}

	if e, ok := reply.(redisError); ok {
		return &authError{msg: string(e)}
	}

	return nil
}

// evictStaleLocked closes pooled connections that have been idle for longer than aliveTime.
func (node *redisNode) evictStaleLocked() {
	now := time.Now()

	for {
		elem := node.conns.Back()
		if elem == nil {
			return
		}

		conn := elem.Value.(*redisConn)
		if conn.t.Add(node.aliveTime).After(now) {
			return
		}

		node.conns.Remove(elem)
		conn.shutdown()
	}
}

// healthy reports whether an idle pooled connection is still usable.
func (conn *redisConn) healthy() bool {
	if conn.br.Buffered() > 0 || conn.pending != 0 {
		return false
	}

	return connCheck(conn.c) == nil
}

func (node *redisNode) releaseConn(conn *redisConn) {
	node.mutex.Lock()
	defer node.mutex.Unlock()

	// Connection still has pending replies, just close it.
	if conn.pending > 0 || node.closed {
		conn.shutdown()
		return
	}

	if node.conns.Len() >= node.keepAlive || node.aliveTime <= 0 {
		conn.shutdown()
		return
	}

	if conn.ir != nil {
		conn.ir.resetBlocking()
	}

	conn.t = time.Now()
	node.conns.PushFront(conn)
}

func (conn *redisConn) shutdown() {
	conn.c.Close()
}

func (node *redisNode) shutdown() {
	node.mutex.Lock()
	defer node.mutex.Unlock()

	for {
		elem := node.conns.Back()
		if elem == nil {
			break
		}

		conn := elem.Value.(*redisConn)
		conn.c.Close()
		node.conns.Remove(elem)
	}

	node.closed = true
}

func (conn *redisConn) send(cmd string, args ...interface{}) error {
	conn.pending += 1

	if d, forever, ok := blockingTimeout(cmd, args); ok && conn.ir != nil {
		conn.ir.allowBlocking(d, forever)
	}

	if conn.writeTimeout > 0 {
		conn.c.SetWriteDeadline(time.Now().Add(conn.writeTimeout))
	}

	if err := conn.writeCommand(cmd, args); err != nil {
		return err
	}

	return nil
}

func (conn *redisConn) flush() error {
	if conn.writeTimeout > 0 {
		conn.c.SetWriteDeadline(time.Now().Add(conn.writeTimeout))
	}

	if err := conn.bw.Flush(); err != nil {
		return err
	}

	return nil
}

func (conn *redisConn) receive() (interface{}, error) {
	// The read timeout is enforced by idleReader (see getConn), which arms the
	// read deadline before every socket read.
	if conn.pending <= 0 {
		return nil, errors.New("no more pending reply")
	}

	conn.pending -= 1

	return conn.readReply()
}

func (node *redisNode) do(cmd string, args ...interface{}) (interface{}, error) {
	conn, err := node.getConn()
	if err != nil {
		var authErr *authError
		if errors.As(err, &authErr) {
			return nil, err
		}

		return redisError("ECONNTIMEOUT"), nil
	}

	if err = conn.send(cmd, args...); err != nil {
		conn.shutdown()
		return nil, err
	}

	if err = conn.flush(); err != nil {
		conn.shutdown()
		return nil, err
	}

	reply, err := conn.receive()
	if err != nil {
		conn.shutdown()
		return nil, err
	}

	node.releaseConn(conn)

	return reply, err
}

func (conn *redisConn) writeLen(prefix byte, n int) error {
	conn.lenScratch[len(conn.lenScratch)-1] = '\n'
	conn.lenScratch[len(conn.lenScratch)-2] = '\r'
	i := len(conn.lenScratch) - 3

	for {
		conn.lenScratch[i] = byte('0' + n%10)
		i -= 1
		n = n / 10
		if n == 0 {
			break
		}
	}

	conn.lenScratch[i] = prefix
	_, err := conn.bw.Write(conn.lenScratch[i:])

	return err
}

func (conn *redisConn) writeString(s string) error {
	conn.writeLen('$', len(s))
	conn.bw.WriteString(s)
	_, err := conn.bw.WriteString("\r\n")

	return err
}

func (conn *redisConn) writeBytes(p []byte) error {
	conn.writeLen('$', len(p))
	conn.bw.Write(p)
	_, err := conn.bw.WriteString("\r\n")

	return err
}

func (conn *redisConn) writeInt64(n int64) error {
	return conn.writeBytes(strconv.AppendInt(conn.numScratch[:0], n, 10))
}

func (conn *redisConn) writeFloat64(n float64) error {
	return conn.writeBytes(strconv.AppendFloat(conn.numScratch[:0], n, 'g', -1, 64))
}

func (conn *redisConn) writeUint64(n uint64) error {
	return conn.writeBytes(strconv.AppendUint(conn.numScratch[:0], n, 10))
}

// Args must be integers, floats, string or []byte, other types are not supported for safe reason.
func (conn *redisConn) writeCommand(cmd string, args []interface{}) error {
	conn.writeLen('*', len(args)+1)
	err := conn.writeString(cmd)

	for _, arg := range args {
		if err != nil {
			break
		}

		switch arg := arg.(type) {
		case int:
			err = conn.writeInt64(int64(arg))
		case int8:
			err = conn.writeInt64(int64(arg))
		case int16:
			err = conn.writeInt64(int64(arg))
		case int32:
			err = conn.writeInt64(int64(arg))
		case int64:
			err = conn.writeInt64(arg)
		case uint:
			err = conn.writeUint64(uint64(arg))
		case uint8:
			err = conn.writeUint64(uint64(arg))
		case uint16:
			err = conn.writeUint64(uint64(arg))
		case uint32:
			err = conn.writeUint64(uint64(arg))
		case uint64:
			err = conn.writeUint64(arg)
		case float32:
			err = conn.writeBytes(strconv.AppendFloat(conn.numScratch[:0], float64(arg), 'g', -1, 32))
		case float64:
			err = conn.writeFloat64(arg)
		case string:
			err = conn.writeString(arg)
		case []byte:
			err = conn.writeBytes(arg)
		default:
			err = fmt.Errorf("unknown type %T", arg)
		}
	}

	return err
}

const (
	// Limits that protect the client from corrupt or hostile replies. A desynchronized stream (or any
	// non-Redis peer) can produce arbitrary "lengths"; trusting them used to crash the process with an
	// unrecoverable out-of-memory error.
	maxBulkLen    = 512 << 20 // Redis proto-max-bulk-len default
	maxArrayLen   = 1 << 28
	maxReplyDepth = 16
	maxLineLen    = 1 << 20 // simple strings, errors, integers and length prefixes

	// replies up to this size are read into one up-front allocation, larger ones grow with the data received
	bulkDirectLimit = 1 << 20
	arrayPrealloc   = 1024
)

var errInvalidResponse = errors.New("invalid response")

// readLine reads a single CRLF-terminated line (without the terminator). Only used for lines that cannot
// contain CRLF themselves; bulk strings are read by length.
func (conn *redisConn) readLine() ([]byte, error) {
	var line []byte

	for {
		chunk, err := conn.br.ReadSlice('\n')
		if err == nil {
			line = append(line, chunk...)

			break
		}

		if err != bufio.ErrBufferFull {
			return nil, err
		}

		line = append(line, chunk...)
		if len(line) > maxLineLen {
			return nil, errInvalidResponse
		}
	}

	n := len(line) - 2
	if n < 0 || line[n] != '\r' || len(line) > maxLineLen {
		return nil, errInvalidResponse
	}

	return line[:n], nil
}

// parseLen parses a bulk string or array length: -1 (null) or 0..max.
func parseLen(p []byte, max int) (int, error) {
	if len(p) == 0 {
		return -1, errInvalidResponse
	}

	// null element.
	if len(p) == 2 && p[0] == '-' && p[1] == '1' {
		return -1, nil
	}

	// 10 digits is enough for every legal length and cannot overflow int on 32 bits
	if len(p) > 10 {
		return -1, errInvalidResponse
	}

	var n int

	for _, b := range p {
		if b < '0' || b > '9' {
			return -1, errInvalidResponse
		}

		n = n*10 + int(b-'0')
	}

	if n > max {
		return -1, errInvalidResponse
	}

	return n, nil
}

// parseInt parses an integer reply.
func parseInt(p []byte) (int64, error) {
	if len(p) == 0 {
		return 0, errInvalidResponse
	}

	n, err := strconv.ParseInt(string(p), 10, 64)
	if err != nil {
		return 0, errInvalidResponse
	}

	return n, nil
}

// readBulk reads a bulk string payload of n bytes plus its CRLF terminator, binary-safe.
func (conn *redisConn) readBulk(n int) ([]byte, error) {
	var buf []byte

	if n <= bulkDirectLimit {
		buf = make([]byte, n+2)
		if _, err := io.ReadFull(conn.br, buf); err != nil {
			return nil, err
		}
	} else {
		// do not trust the announced size with memory before the data has actually arrived
		var b bytes.Buffer

		b.Grow(bulkDirectLimit)

		if _, err := io.CopyN(&b, conn.br, int64(n)+2); err != nil {
			return nil, err
		}

		buf = b.Bytes()
	}

	if buf[n] != '\r' || buf[n+1] != '\n' {
		return nil, errInvalidResponse
	}

	return buf[:n], nil
}

var (
	okReply   interface{} = "OK"
	pongReply interface{} = "PONG"
)

type redisError string

func (err redisError) Error() string { return string(err) }

func (conn *redisConn) readReply() (interface{}, error) {
	return conn.readReplyDepth(0)
}

func (conn *redisConn) readReplyDepth(depth int) (interface{}, error) {
	if depth > maxReplyDepth {
		return nil, errInvalidResponse
	}

	line, err := conn.readLine()
	if err != nil {
		return nil, err
	}

	if len(line) == 0 {
		return nil, errInvalidResponse
	}

	switch line[0] {
	case '+':
		switch {
		case len(line) == 3 && line[1] == 'O' && line[2] == 'K':
			// Avoid allocation for frequent "+OK" response.
			return okReply, nil
		case len(line) == 5 && line[1] == 'P' && line[2] == 'O' && line[3] == 'N' && line[4] == 'G':
			// Avoid allocation in PING command benchmarks :)
			return pongReply, nil
		default:
			return string(line[1:]), nil
		}
	case '-':
		return redisError(string(line[1:])), nil
	case ':':
		return parseInt(line[1:])
	case '$':
		n, err := parseLen(line[1:], maxBulkLen)
		if err != nil || n < 0 {
			return nil, err
		}

		return conn.readBulk(n)
	case '*':
		n, err := parseLen(line[1:], maxArrayLen)
		if err != nil || n < 0 {
			return nil, err
		}

		// grow with the elements actually received, not with the announced count
		r := make([]interface{}, 0, min(n, arrayPrealloc))

		for i := 0; i < n; i++ {
			elem, err := conn.readReplyDepth(depth + 1)
			if err != nil {
				return nil, err
			}

			r = append(r, elem)
		}

		return r, nil
	}

	return nil, errInvalidResponse
}
