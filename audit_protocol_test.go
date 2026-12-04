package redis

import (
	"net"
	"strings"
	"testing"
	"time"
)

// rawServer answers every non-CLUSTER command with a fixed byte string.
func rawServer(t *testing.T, reply string) *Cluster {
	t.Helper()

	node := startFakeNode(t, func(conn net.Conn, _ []string) {
		_, _ = conn.Write([]byte(reply))
	})

	return mustCluster(t, testOptions(node.addr()))
}

// Values are binary: CRLF, bare LF and NUL inside a bulk string must survive.
func TestReplyBulkIsBinarySafe(t *testing.T) {
	fc := newFakeCluster(t, 1)
	cluster := mustCluster(t, testOptions(fc.addrs()...))

	for _, v := range []string{"line1\r\nline2", "a\nb", "\r\n", "\x00\x01\r\n\xff", strings.Repeat("x\r\n", 5000)} {
		if _, err := cluster.Do("SET", "k", v); err != nil {
			t.Fatal(err)
		}

		got, err := String(cluster.Do("GET", "k"))
		if err != nil || got != v {
			t.Fatalf("value %q came back as %q (err %v)", v, got, err)
		}
	}

	// ... also inside arrays
	if _, err := cluster.Do("SET", "k2", "x\r\ny"); err != nil {
		t.Fatal(err)
	}

	vals, err := Strings(cluster.Do("MGET", "k", "k2"))
	if err != nil || len(vals) != 2 || vals[1] != "x\r\ny" {
		t.Fatalf("MGET returned %q, %v", vals, err)
	}
}

// A corrupt or hostile length must be rejected, not turned into a huge allocation or an endless wait.
func TestReplyAbsurdLengthsAreRejected(t *testing.T) {
	for name, reply := range map[string]string{
		"bulk 4GiB":           "$4294967296\r\n",
		"bulk 2^63":           "$9223372036854775808\r\n",
		"bulk negative":       "$-5\r\n",
		"bulk non-numeric":    "$abc\r\n",
		"array 2^40":          "*1099511627776\r\n",
		"array negative":      "*-7\r\n",
		"array overflowing":   "*99999999999999999999999\r\n",
		"integer garbage":     ":12x\r\n",
		"unknown type":        "?what\r\n",
		"bulk bad terminator": "$3\r\nabcXY",
	} {
		t.Run(name, func(t *testing.T) {
			cluster := rawServer(t, reply)

			done := make(chan error, 1)

			go func() {
				v, err := cluster.Do("GET", "k")
				if err == nil {
					if _, isErr := v.(redisError); !isErr && v != nil {
						err = nil
					}
				}

				done <- err
			}()

			select {
			case err := <-done:
				if err == nil && reply != "$-5\r\n" && reply != "*-7\r\n" {
					t.Fatal("expected an error")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("hung")
			}
		})
	}
}

func TestReplyTruncatedBulkTimesOutAndDropsConnection(t *testing.T) {
	cluster := rawServer(t, "$10\r\nabc")

	start := time.Now()

	if _, err := cluster.Do("GET", "k"); err == nil {
		t.Fatal("expected an error for a truncated reply")
	}

	if time.Since(start) > 3*time.Second {
		t.Fatalf("took %v", time.Since(start))
	}
}

func TestReplyNestingIsBounded(t *testing.T) {
	cluster := rawServer(t, strings.Repeat("*1\r\n", 100000)+":1\r\n")

	done := make(chan error, 1)

	go func() {
		_, err := cluster.Do("GET", "k")
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an error for absurd nesting")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("hung")
	}
}

func TestReplySimpleValuesStillWork(t *testing.T) {
	cluster := rawServer(t, "*5\r\n+OK\r\n-ERR boom\r\n:42\r\n$-1\r\n*2\r\n$1\r\na\r\n$0\r\n\r\n")

	vals, err := Values(cluster.Do("GET", "k"))
	if err != nil || len(vals) != 5 {
		t.Fatalf("%v %v", vals, err)
	}

	if vals[0] != "OK" || vals[2] != int64(42) || vals[3] != nil {
		t.Fatalf("unexpected %v", vals)
	}

	if e, ok := vals[1].(redisError); !ok || e.Error() != "ERR boom" {
		t.Fatalf("unexpected error element %v", vals[1])
	}

	inner, _ := vals[4].([]interface{})
	if len(inner) != 2 || string(inner[0].([]byte)) != "a" || len(inner[1].([]byte)) != 0 {
		t.Fatalf("unexpected nested %v", vals[4])
	}
}
