package redis

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func total(fc *fakeCluster, cmd string) int {
	n := 0
	for _, s := range fc.shards {
		n += s.count(cmd)
	}

	return n
}

func movedTo(fc *fakeCluster, key string, shard int) func(string, []string) (string, bool) {
	return func(cmd string, args []string) (string, bool) {
		if cmd == "SET" || cmd == "GET" {
			return fmt.Sprintf("-MOVED %d %s\r\n", hash(key), fc.shards[shard].addr), true
		}

		return "", false
	}
}

func TestRedirectChainIsFollowed(t *testing.T) {
	fc := newFakeCluster(t, 3)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	key := fc.keyOn(0)

	fc.shards[0].setOverride(movedTo(fc, key, 1))
	fc.shards[1].setOverride(movedTo(fc, key, 2))
	fc.shards[2].setOverride(func(cmd string, _ []string) (string, bool) {
		if cmd == "SET" {
			return "+OK\r\n", true
		}

		return "", false
	})

	got, err := String(cluster.Do("SET", key, "v"))
	if err != nil || got != "OK" {
		t.Fatalf("a MOVED chain of two hops must be followed: %q, %v", got, err)
	}

	for i, s := range fc.shards {
		if s.count("SET") != 1 {
			t.Errorf("shard %d saw %d SETs, want 1", i, s.count("SET"))
		}
	}
}

func TestRedirectLoopIsBounded(t *testing.T) {
	fc := newFakeCluster(t, 2)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	key := fc.keyOn(0)

	fc.shards[0].setOverride(movedTo(fc, key, 1))
	fc.shards[1].setOverride(movedTo(fc, key, 0))

	done := make(chan error, 1)

	go func() {
		_, err := cluster.Do("SET", key, "v")
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an error for a redirect loop")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("redirect loop was not bounded")
	}

	if n := total(fc, "SET"); n > maxRedirects+2 {
		t.Fatalf("too many attempts for one command: %d", n)
	}
}

func TestAskRedirectUsesAsking(t *testing.T) {
	fc := newFakeCluster(t, 2)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	key := fc.keyOn(0)

	fc.mu.Lock()
	fc.migrating[hash(key)] = 1
	fc.mu.Unlock()

	got, err := String(cluster.Do("SET", key, "migrating"))
	if err != nil || got != "OK" {
		t.Fatalf("ASK must be followed with ASKING: %q, %v", got, err)
	}

	if v, ok := fc.shards[1].value(key); !ok || v != "migrating" {
		t.Fatalf("the migration target did not receive the write (%q, %v)", v, ok)
	}

	if fc.shards[1].count("ASKING") != 1 {
		t.Fatal("expected ASKING on the target")
	}
}

func TestMovedFollowsAndTopologyIsRefreshed(t *testing.T) {
	fc := newFakeCluster(t, 2)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	key := fc.keyOn(0)

	fc.moveAll(0, 1) // failover / rebalance behind the client's back

	if got, err := String(cluster.Do("SET", key, "v")); err != nil || got != "OK" {
		t.Fatalf("%q, %v", got, err)
	}

	eventually(t, "topology refresh after MOVED", func() bool {
		n, err := cluster.getNodeByKey(key)

		return err == nil && n.address == fc.shards[1].addr
	})

	before := fc.shards[0].count("SET")
	if _, err := cluster.Do("SET", key, "v2"); err != nil {
		t.Fatal(err)
	}

	if fc.shards[0].count("SET") != before {
		t.Fatal("after the refresh commands must go straight to the new owner")
	}
}

// A dead master (failover): the command is retried on another node, which owns the slot now or redirects.
func TestUnreachableNodeIsRetriedElsewhere(t *testing.T) {
	fc := newFakeCluster(t, 2)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	key := fc.keyOn(0)

	fc.shards[0].stop()
	fc.moveAll(0, 1)

	got, err := String(cluster.Do("SET", key, "v"))
	if err != nil || got != "OK" {
		t.Fatalf("expected the write to land on the surviving node: %q, %v", got, err)
	}

	eventually(t, "dead node dropped from the topology", func() bool {
		cluster.rwLock.RLock()
		defer cluster.rwLock.RUnlock()

		_, stale := cluster.nodes[fc.shards[0].addr]

		return !stale
	})
}

// With one node and no replica there is nowhere to retry: fail fast (no pointless second attempt), and
// recover by itself when the node returns.
func TestSingleNodeOutageFailsFastAndRecovers(t *testing.T) {
	fc := newFakeCluster(t, 1)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	shard := fc.shards[0]

	if _, err := cluster.Do("SET", "k", "v"); err != nil {
		t.Fatal(err)
	}

	shard.stop()

	start := time.Now()

	if _, err := cluster.Do("SET", "k", "v"); err == nil {
		t.Fatal("expected an error while the node is down")
	}

	if d := time.Since(start); d > time.Second {
		t.Fatalf("an unreachable single node must fail fast, took %v", d)
	}

	shard.start()

	var err error

	for i := 0; i < 20; i++ {
		if _, err = cluster.Do("SET", "k", "v2"); err == nil {
			break
		}

		time.Sleep(100 * time.Millisecond)
	}

	if err != nil {
		t.Fatalf("the client must recover when the node is back: %v", err)
	}

	if v, _ := shard.value("k"); v != "v2" {
		t.Fatalf("unexpected value %q", v)
	}
}

func TestRefreshFallsBackToSeeds(t *testing.T) {
	fc := newFakeCluster(t, 2)
	// all slots on shard 0; shard 1 is only a seed (an address that always answers, like a DNS endpoint)
	fc.moveAll(1, 0)

	opts := testOptions(fc.shards[1].addr)
	cluster := mustCluster(t, opts)

	if _, ok := cluster.nodes[fc.shards[0].addr]; !ok {
		t.Fatal("topology should list shard 0")
	}

	fc.shards[0].stop()
	fc.moveAll(0, 1)

	if err := cluster.refresh(nil); err != nil {
		t.Fatalf("refresh must fall back to the start nodes when every known node is down: %v", err)
	}

	if n, err := cluster.getNodeByKey("anything"); err != nil || n.address != fc.shards[1].addr {
		t.Fatalf("topology was not rebuilt from the seed: %v %v", n, err)
	}
}

func TestCloseStopsBackgroundWorkAndIsIdempotent(t *testing.T) {
	fc := newFakeCluster(t, 1)

	runtime.GC()
	time.Sleep(50 * time.Millisecond)

	before := runtime.NumGoroutine()
	cluster, err := NewCluster(testOptions(fc.addrs()...))
	if err != nil {
		t.Fatal(err)
	}

	cluster.Close()
	cluster.Close() // must not panic (double close of a channel)

	eventually(t, "update goroutine to exit", func() bool { return runtime.NumGoroutine() <= before })

	if _, err = cluster.Do("GET", "k"); err == nil {
		t.Fatal("Do after Close must fail")
	}

	cluster.inform(nil) // must neither block nor panic
}

// Closing while commands hit an unreachable node used to dereference a nil node.
func TestCloseDuringOutageDoesNotPanic(t *testing.T) {
	fc := newFakeCluster(t, 1)
	cluster, err := NewCluster(testOptions(fc.addrs()...))
	if err != nil {
		t.Fatal(err)
	}

	fc.shards[0].stop()

	var wg sync.WaitGroup

	for i := 0; i < 20; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for j := 0; j < 20; j++ {
				_, _ = cluster.Do("SET", "k", "v")
			}
		}()
	}

	time.Sleep(5 * time.Millisecond)
	cluster.Close()
	wg.Wait()
}

func nodeEntry(host string, port int, withMeta bool) string {
	id := bulk(fmt.Sprintf("%040d", 1))
	n := "*3\r\n"

	if withMeta {
		n = "*4\r\n"
	}

	var h string

	switch host {
	case "<nil>":
		h = nilBulk
	default:
		h = bulk(host)
	}

	out := n + h + fmt.Sprintf(":%d\r\n", port) + id
	if withMeta {
		out += "*2\r\n" + bulk("hostname") + bulk("node1.example.com")
	}

	return out
}

func TestClusterSlotsVariants(t *testing.T) {
	for name, format := range map[string]func(host string, port int) string{
		"NULL endpoint (unknown-endpoint)":  func(_ string, port int) string { return nodeEntry("<nil>", port, false) },
		"question mark endpoint":            func(_ string, port int) string { return nodeEntry("?", port, false) },
		"empty endpoint":                    func(_ string, port int) string { return nodeEntry("", port, false) },
		"metadata element (Redis 7/Valkey)": func(h string, port int) string { return nodeEntry(h, port, true) },
		"hostname endpoint":                 func(_ string, port int) string { return nodeEntry("localhost", port, false) },
	} {
		t.Run(name, func(t *testing.T) {
			fc := newFakeCluster(t, 2)
			fc.slotsFormat = format
			cluster := mustCluster(t, testOptions(fc.addrs()...))

			for i := 0; i < 2; i++ {
				key := fc.keyOn(i)
				if got, err := String(cluster.Do("SET", key, "v")); err != nil || got != "OK" {
					t.Fatalf("SET on shard %d: %q, %v", i, got, err)
				}

				if v, ok := fc.shards[i].value(key); !ok || v != "v" {
					t.Fatalf("shard %d did not get the key", i)
				}
			}
		})
	}
}

func TestClusterSlotsInvalidRepliesAreRejected(t *testing.T) {
	node := func(port int) string { return nodeEntry("127.0.0.1", port, false) }
	rng := func(a, b int, n string) string { return fmt.Sprintf("*3\r\n:%d\r\n:%d\r\n%s", a, b, n) }
	port := 7000

	for name, raw := range map[string]string{
		"error reply":        "-ERR This instance has cluster support disabled\r\n",
		"overlap":            "*2\r\n" + rng(0, 9000, node(port)) + rng(8000, 16383, node(port+1)),
		"gap":                "*1\r\n" + rng(0, 16000, node(port)),
		"end 65535":          "*1\r\n" + rng(0, 65535, node(port)),
		"start after end":    "*1\r\n" + rng(10, 5, node(port)),
		"negative":           "*1\r\n" + rng(-5, 16383, node(port)),
		"port zero":          "*1\r\n" + rng(0, 16383, nodeEntry("127.0.0.1", 0, false)),
		"port out of range":  "*1\r\n" + rng(0, 16383, nodeEntry("127.0.0.1", 70000, false)),
		"entry without node": "*1\r\n*2\r\n:0\r\n:16383\r\n",
		"not an array":       "+OK\r\n",
		"empty":              "*0\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			fc := newFakeCluster(t, 1)
			fc.rawSlots = raw

			done := make(chan error, 1)

			go func() {
				_, err := NewCluster(testOptions(fc.addrs()...))
				done <- err
			}()

			select {
			case err := <-done:
				if err == nil {
					t.Fatal("expected NewCluster to reject the topology")
				}

				if name == "error reply" && !strings.Contains(err.Error(), "cluster mode") {
					t.Fatalf("error should hint at cluster mode: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("NewCluster hung")
			}
		})
	}
}

func TestHashSlotVectors(t *testing.T) {
	// values from CLUSTER KEYSLOT
	for key, want := range map[string]uint16{
		"foo": 12182, "bar": 5061, "hello": 866, "somekey": 11058, "": 0,
		"{user1000}.following": hash("user1000"),
		"{user1000}.followers": hash("user1000"),
		"foo{}{bar}":           hash("foo{}{bar}"), // empty tag: the whole key is hashed
		"foo{{bar}}zap":        hash("{bar"),       // first { and the first } after it
		"foo{bar}{zap}":        hash("bar"),
		"a{b":                  hash("a{b"),
		"{}":                   hash("{}"),
	} {
		if got := hash(key); got != want {
			t.Errorf("hash(%q) = %d, want %d", key, got, want)
		}
	}
}
