package redis

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeRedis is a tiny in-memory Redis speaking RESP, enough for the commands
// used by the tests, so they run without a Redis server on 127.0.0.1:6379.
type fakeRedis struct {
	mu      sync.Mutex
	strs    map[string]string
	lists   map[string][]string
	hashes  map[string]map[string]string
	hashOrd map[string][]string
}

func newFakeRedis() *fakeRedis {
	f := &fakeRedis{}
	f.reset()

	return f
}

func (f *fakeRedis) reset() {
	f.strs = map[string]string{}
	f.lists = map[string][]string{}
	f.hashes = map[string]map[string]string{}
	f.hashOrd = map[string][]string{}
}

func bulk(s string) string { return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s) }

const (
	nilBulk   = "$-1\r\n"
	wrongType = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
)

func (f *fakeRedis) typeOf(key string) string {
	switch {
	case f.strs[key] != "" || func() bool { _, ok := f.strs[key]; return ok }():
		return "string"
	case f.lists[key] != nil:
		return "list"
	case f.hashes[key] != nil:
		return "hash"
	}

	return ""
}

func (f *fakeRedis) incr(key string, by int64) string {
	if t := f.typeOf(key); t != "" && t != "string" {
		return wrongType
	}

	cur := int64(0)

	if s, ok := f.strs[key]; ok {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return "-ERR value is not an integer or out of range\r\n"
		}

		cur = v
	}

	cur += by
	f.strs[key] = strconv.FormatInt(cur, 10)

	return fmt.Sprintf(":%d\r\n", cur)
}

// handle executes one command and returns the RESP reply.
func (f *fakeRedis) handle(args []string) string {
	f.mu.Lock()
	defer f.mu.Unlock()

	cmd := strings.ToUpper(args[0])
	a := args[1:]

	switch cmd {
	case "PING":
		return "+PONG\r\n"
	case "FLUSHALL":
		f.reset()

		return "+OK\r\n"
	case "SET":
		f.strs[a[0]] = a[1]

		return "+OK\r\n"
	case "SETEX":
		f.strs[a[0]] = a[2]

		return "+OK\r\n"
	case "GET":
		if t := f.typeOf(a[0]); t != "" && t != "string" {
			return wrongType
		}

		if v, ok := f.strs[a[0]]; ok {
			return bulk(v)
		}

		return nilBulk
	case "INCR":
		return f.incr(a[0], 1)
	case "INCRBY":
		n, err := strconv.ParseInt(a[1], 10, 64)
		if err != nil {
			return "-ERR value is not an integer or out of range\r\n"
		}

		return f.incr(a[0], n)
	case "MSET":
		for i := 0; i+1 < len(a); i += 2 {
			f.strs[a[i]] = a[i+1]
		}

		return "+OK\r\n"
	case "MGET":
		out := fmt.Sprintf("*%d\r\n", len(a))

		for _, k := range a {
			if v, ok := f.strs[k]; ok {
				out += bulk(v)
			} else {
				out += nilBulk
			}
		}

		return out
	case "HMSET", "HSET":
		key := a[0]
		if t := f.typeOf(key); t != "" && t != "hash" {
			return wrongType
		}

		if f.hashes[key] == nil {
			f.hashes[key] = map[string]string{}
		}

		added := 0

		for i := 1; i+1 < len(a); i += 2 {
			if _, ok := f.hashes[key][a[i]]; !ok {
				added++

				f.hashOrd[key] = append(f.hashOrd[key], a[i])
			}

			f.hashes[key][a[i]] = a[i+1]
		}

		if cmd == "HMSET" {
			return "+OK\r\n"
		}

		return fmt.Sprintf(":%d\r\n", added)
	case "HGETALL":
		if t := f.typeOf(a[0]); t != "" && t != "hash" {
			return wrongType
		}

		out := fmt.Sprintf("*%d\r\n", 2*len(f.hashes[a[0]]))

		for _, field := range f.hashOrd[a[0]] {
			out += bulk(field) + bulk(f.hashes[a[0]][field])
		}

		return out
	case "LPUSH":
		if t := f.typeOf(a[0]); t != "" && t != "list" {
			return wrongType
		}

		for _, v := range a[1:] {
			f.lists[a[0]] = append([]string{v}, f.lists[a[0]]...)
		}

		return fmt.Sprintf(":%d\r\n", len(f.lists[a[0]]))
	case "RPOP":
		l := f.lists[a[0]]
		if len(l) == 0 {
			return nilBulk
		}

		v := l[len(l)-1]
		f.lists[a[0]] = l[:len(l)-1]

		return bulk(v)
	case "LRANGE":
		l := f.lists[a[0]]
		start, _ := strconv.Atoi(a[1])
		stop, _ := strconv.Atoi(a[2])

		if stop < 0 {
			stop += len(l)
		}

		if start < 0 {
			start += len(l)
		}

		if stop >= len(l) {
			stop = len(l) - 1
		}

		if start > stop {
			return "*0\r\n"
		}

		out := fmt.Sprintf("*%d\r\n", stop-start+1)
		for _, v := range l[start : stop+1] {
			out += bulk(v)
		}

		return out
	}

	return "-ERR unknown command '" + args[0] + "'\r\n"
}

// newRedisNode starts a fresh fake Redis (own data, so tests do not share keys)
// and returns a node connected to it.
func newRedisNode(t *testing.T) *redisNode {
	t.Helper()

	store := newFakeRedis()
	srv := startFakeNode(t, func(conn net.Conn, args []string) {
		_, _ = conn.Write([]byte(store.handle(args)))
	})

	return &redisNode{
		address:      srv.addr(),
		keepAlive:    3,
		aliveTime:    60 * time.Second,
		connTimeout:  time.Second,
		readTimeout:  time.Second,
		writeTimeout: time.Second,
	}
}
