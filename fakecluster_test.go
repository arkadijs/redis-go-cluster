package redis

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeCluster is a set of in-memory nodes that speak enough RESP and Redis Cluster protocol (slot ownership,
// MOVED/ASK/READONLY, CLUSTER SLOTS) to exercise the client's failure handling without a real server.
type fakeCluster struct {
	t *testing.T

	mu     sync.Mutex
	shards []*fakeShard
	owner  [kClusterSlots]int // slot -> shard index
	// migrating[slot] = shard index the slot is being moved to (keys not present here get ASK)
	migrating map[uint16]int
	// slotsFormat renders one node entry of CLUSTER SLOTS; default is the Redis 3-6 shape.
	slotsFormat func(host string, port int) string
	// rawSlots, when set, is returned verbatim for CLUSTER SLOTS.
	rawSlots string
	// tlsConfig, when set, makes the nodes speak TLS.
	tlsConfig *tls.Config
	// username/password, when password is set, require AUTH before any other command.
	username string
	password string
}

type fakeShard struct {
	fc   *fakeCluster
	idx  int
	addr string // 127.0.0.1:port, stable across stop/start

	mu       sync.Mutex
	ln       net.Listener
	conns    map[net.Conn]*fakeConnState
	kv       map[string]string
	readonly bool
	// override, when set, may answer a command before the normal handling.
	override func(cmd string, args []string) (string, bool)
	commands []string // names of commands received, for assertions
	accepted int
}

type fakeConnState struct {
	asking bool
	authed bool
}

func newFakeCluster(t *testing.T, nodes int) *fakeCluster {
	t.Helper()

	fc := &fakeCluster{t: t, migrating: map[uint16]int{}}

	for i := 0; i < nodes; i++ {
		s := &fakeShard{fc: fc, idx: i, kv: map[string]string{}}
		fc.shards = append(fc.shards, s)
		s.start()
		t.Cleanup(s.stop)
	}

	// even split of the slot space
	per := kClusterSlots / nodes
	for slot := range fc.owner {
		idx := slot / per
		if idx >= nodes {
			idx = nodes - 1
		}

		fc.owner[slot] = idx
	}

	return fc
}

func (fc *fakeCluster) addrs() []string {
	out := make([]string, len(fc.shards))
	for i, s := range fc.shards {
		out[i] = s.addr
	}

	return out
}

// keyOn returns a key that hashes to a slot owned by shard idx.
func (fc *fakeCluster) keyOn(idx int) string {
	fc.mu.Lock()
	defer fc.mu.Unlock()

	for i := 0; ; i++ {
		k := "key" + strconv.Itoa(i)
		if fc.owner[hash(k)] == idx {
			return k
		}
	}
}

// moveAll hands every slot of shard `from` to shard `to` (a failover / rebalance).
func (fc *fakeCluster) moveAll(from, to int) {
	fc.mu.Lock()
	defer fc.mu.Unlock()

	for slot := range fc.owner {
		if fc.owner[slot] == from {
			fc.owner[slot] = to
		}
	}
}

func (fc *fakeCluster) slotsReply(host string) string {
	fc.mu.Lock()
	defer fc.mu.Unlock()

	if fc.rawSlots != "" {
		return fc.rawSlots
	}

	var entries []string

	start := 0

	for slot := 1; slot <= kClusterSlots; slot++ {
		if slot < kClusterSlots && fc.owner[slot] == fc.owner[start] {
			continue
		}

		s := fc.shards[fc.owner[start]]
		_, p, _ := net.SplitHostPort(s.addr)
		port, _ := strconv.Atoi(p)

		node := "*3\r\n" + bulk("127.0.0.1") + fmt.Sprintf(":%d\r\n", port) + bulk(fmt.Sprintf("%040d", s.idx))
		if fc.slotsFormat != nil {
			node = fc.slotsFormat("127.0.0.1", port)
		}

		entries = append(entries, fmt.Sprintf("*3\r\n:%d\r\n:%d\r\n%s", start, slot-1, node))
		start = slot
	}

	return fmt.Sprintf("*%d\r\n%s", len(entries), strings.Join(entries, ""))
}

func (s *fakeShard) start() {
	s.mu.Lock()
	defer s.mu.Unlock()

	addr := s.addr
	if addr == "" {
		addr = "127.0.0.1:0"
	}

	var (
		ln  net.Listener
		err error
	)

	for i := 0; i < 50; i++ { // the port may linger briefly after stop()
		if ln, err = net.Listen("tcp", addr); err == nil {
			break
		}

		time.Sleep(20 * time.Millisecond)
	}

	if err != nil {
		s.fc.t.Fatal(err)
	}

	s.addr = ln.Addr().String()

	if s.fc.tlsConfig != nil {
		ln = tls.NewListener(ln, s.fc.tlsConfig)
	}

	s.ln = ln
	s.conns = map[net.Conn]*fakeConnState{}

	go s.serve(ln)
}

// stop closes the listener and drops all connections (a crashed node).
func (s *fakeShard) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.ln != nil {
		_ = s.ln.Close()
		s.ln = nil
	}

	for c := range s.conns {
		_ = c.Close()
	}

	s.conns = map[net.Conn]*fakeConnState{}
}

func (s *fakeShard) serve(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}

		st := &fakeConnState{}

		s.mu.Lock()
		s.conns[conn] = st
		s.accepted++
		s.mu.Unlock()

		go func() {
			defer func() {
				_ = conn.Close()

				s.mu.Lock()
				delete(s.conns, conn)
				s.mu.Unlock()
			}()

			br := bufio.NewReader(conn)

			for {
				args, err := readCommand(br)
				if err != nil {
					return
				}

				if _, err = conn.Write([]byte(s.handle(args, st))); err != nil {
					return
				}
			}
		}()
	}
}

func (s *fakeShard) seen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]string(nil), s.commands...)
}

func (s *fakeShard) acceptedConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.accepted
}

func (s *fakeShard) openConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.conns)
}

func (s *fakeShard) setReadonly(v bool) {
	s.mu.Lock()
	s.readonly = v
	s.mu.Unlock()
}

func (s *fakeShard) handle(args []string, st *fakeConnState) string {
	cmd := strings.ToUpper(args[0])

	s.mu.Lock()
	s.commands = append(s.commands, cmd)
	override := s.override
	s.mu.Unlock()

	if override != nil {
		if reply, ok := override(cmd, args); ok {
			return reply
		}
	}

	s.fc.mu.Lock()
	username, password := s.fc.username, s.fc.password
	s.fc.mu.Unlock()

	if cmd == "AUTH" {
		user, pass := "default", ""

		switch len(args) {
		case 2:
			pass = args[1]
		case 3:
			user, pass = args[1], args[2]
		}

		wantUser := username
		if wantUser == "" {
			wantUser = "default"
		}

		if password == "" || user != wantUser || pass != password {
			return "-WRONGPASS invalid username-password pair or user is disabled.\r\n"
		}

		st.authed = true

		return "+OK\r\n"
	}

	if password != "" && !st.authed {
		return "-NOAUTH Authentication required.\r\n"
	}

	switch cmd {
	case "PING":
		return "+PONG\r\n"
	case "CLUSTER":
		return s.fc.slotsReply("127.0.0.1")
	case "ASKING":
		st.asking = true

		return "+OK\r\n"
	}

	if len(args) < 2 {
		return "-ERR wrong number of arguments\r\n"
	}

	key := args[1]
	slot := hash(key)

	s.fc.mu.Lock()
	owner := s.fc.owner[slot]
	target, migrating := s.fc.migrating[slot]
	s.fc.mu.Unlock()

	asking := st.asking
	st.asking = false

	s.mu.Lock()
	defer s.mu.Unlock()

	if owner != s.idx && !asking {
		return fmt.Sprintf("-MOVED %d %s\r\n", slot, s.fc.shards[owner].addr)
	}

	if owner == s.idx && migrating {
		if _, have := s.kv[key]; !have {
			return fmt.Sprintf("-ASK %d %s\r\n", slot, s.fc.shards[target].addr)
		}
	}

	switch cmd {
	case "GET":
		if v, ok := s.kv[key]; ok {
			return bulk(v)
		}

		return nilBulk
	case "SET":
		if s.readonly {
			return "-READONLY You can't write against a read only replica.\r\n"
		}

		s.kv[key] = args[2]

		return "+OK\r\n"
	case "MGET":
		out := fmt.Sprintf("*%d\r\n", len(args)-1)

		for _, k := range args[1:] {
			if v, ok := s.kv[k]; ok {
				out += bulk(v)
			} else {
				out += nilBulk
			}
		}

		return out
	case "MSET":
		for i := 1; i+1 < len(args); i += 2 {
			s.kv[args[i]] = args[i+1]
		}

		return "+OK\r\n"
	}

	return "-ERR unknown command\r\n"
}

// dropConns closes every open connection but keeps listening (idle timeout, failover reset).
func (s *fakeShard) dropConns() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for c := range s.conns {
		_ = c.Close()
	}

	s.conns = map[net.Conn]*fakeConnState{}
}

func (s *fakeShard) setOverride(f func(cmd string, args []string) (string, bool)) {
	s.mu.Lock()
	s.override = f
	s.mu.Unlock()
}

func (s *fakeShard) count(cmd string) int {
	n := 0

	for _, c := range s.seen() {
		if c == cmd {
			n++
		}
	}

	return n
}

func (s *fakeShard) value(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	v, ok := s.kv[key]

	return v, ok
}

func testOptions(addrs ...string) *Options {
	return &Options{
		StartNodes:   addrs,
		ConnTimeout:  500 * time.Millisecond,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 500 * time.Millisecond,
		KeepAlive:    8,
		AliveTime:    time.Minute,
	}
}

func mustCluster(t *testing.T, opts *Options) *Cluster {
	t.Helper()

	c, err := NewCluster(opts)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}

	t.Cleanup(c.Close)

	return c
}

func (fc *fakeCluster) setPassword(user, password string) {
	fc.mu.Lock()
	fc.username, fc.password = user, password
	fc.mu.Unlock()
}
