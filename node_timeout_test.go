package redis

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fakeNode is a minimal RESP server for a single-node "cluster". It answers
// CLUSTER SLOTS and delegates every other command to handler.
type fakeNode struct {
	ln net.Listener
}

func startFakeNode(t *testing.T, handler func(conn net.Conn, args []string)) *fakeNode {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = ln.Close() })

	port := ln.Addr().(*net.TCPAddr).Port

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}

			go func() {
				defer conn.Close()

				br := bufio.NewReader(conn)

				for {
					args, err := readCommand(br)
					if err != nil {
						return
					}

					if strings.EqualFold(args[0], "CLUSTER") {
						fmt.Fprintf(conn, "*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n$9\r\n127.0.0.1\r\n:%d\r\n", port)

						continue
					}

					handler(conn, args)
				}
			}()
		}
	}()

	return &fakeNode{ln: ln}
}

func (f *fakeNode) addr() string { return f.ln.Addr().String() }

func readCommand(br *bufio.Reader) ([]string, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return nil, err
	}

	n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil {
		return nil, err
	}

	args := make([]string, 0, n)

	for i := 0; i < n; i++ {
		line, err = br.ReadString('\n')
		if err != nil {
			return nil, err
		}

		size, err := strconv.Atoi(strings.TrimSpace(line[1:]))
		if err != nil {
			return nil, err
		}

		buf := make([]byte, size+2)
		if _, err = io.ReadFull(br, buf); err != nil {
			return nil, err
		}

		args = append(args, string(buf[:size]))
	}

	return args, nil
}

func newTestCluster(t *testing.T, addr string, readTimeout time.Duration) *Cluster {
	t.Helper()

	cluster, err := NewCluster(&Options{
		StartNodes:   []string{addr},
		ConnTimeout:  time.Second,
		ReadTimeout:  readTimeout,
		WriteTimeout: time.Second,
		KeepAlive:    4,
		AliveTime:    time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(cluster.Close)

	return cluster
}

// A node that accepts the command but never replies must not block the caller
// longer than the read timeout.
func TestDoReturnsWhenNodeStopsReplying(t *testing.T) {
	node := startFakeNode(t, func(net.Conn, []string) {})
	cluster := newTestCluster(t, node.addr(), 200*time.Millisecond)

	done := make(chan error, 1)

	go func() {
		_, err := cluster.Do("GET", "key")
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected a timeout error, got nil")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Do blocked although ReadTimeout is 200ms")
	}
}

// The timeout is an idle timeout: a reply that arrives in pieces, each within
// the window, must still succeed even if the whole reply takes longer.
func TestDoAllowsSlowButProgressingReply(t *testing.T) {
	node := startFakeNode(t, func(conn net.Conn, _ []string) {
		fmt.Fprint(conn, "$10\r\n")

		for i := 0; i < 5; i++ {
			time.Sleep(120 * time.Millisecond)
			fmt.Fprint(conn, "ab")
		}

		fmt.Fprint(conn, "\r\n")
	})
	cluster := newTestCluster(t, node.addr(), 300*time.Millisecond)

	got, err := String(cluster.Do("GET", "key"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got != "ababababab" {
		t.Fatalf("unexpected reply %q", got)
	}
}

// A timed-out connection must be dropped, so the next command works on a fresh
// one instead of reading the late reply of the previous command.
func TestDoAfterTimeoutUsesFreshConnection(t *testing.T) {
	var first atomic.Bool

	first.Store(true)

	node := startFakeNode(t, func(conn net.Conn, _ []string) {
		if first.CompareAndSwap(true, false) {
			time.Sleep(500 * time.Millisecond)
			fmt.Fprint(conn, "$4\r\nlate\r\n")

			return
		}

		fmt.Fprint(conn, "$2\r\nok\r\n")
	})
	cluster := newTestCluster(t, node.addr(), 150*time.Millisecond)

	if _, err := cluster.Do("GET", "key"); err == nil {
		t.Fatal("expected a timeout on the first command")
	}

	got, err := String(cluster.Do("GET", "key"))
	if err != nil || got != "ok" {
		t.Fatalf("second command: got %q, err %v", got, err)
	}
}
