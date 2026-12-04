package redis

import (
	"fmt"
	"net"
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

func TestLowercaseMultiKeyCommandsAreAggregated(t *testing.T) {
	fc := newFakeCluster(t, 2)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	k0, k1 := fc.keyOn(0), fc.keyOn(1)

	if _, err := cluster.Do("mset", k0, "a", k1, "b"); err != nil {
		t.Fatal(err)
	}

	vals, err := Strings(cluster.Do("mget", k0, k1))
	if err != nil || len(vals) != 2 || vals[0] != "a" || vals[1] != "b" {
		t.Fatalf("lowercase mget/mset must be aggregated across nodes: %v, %v", vals, err)
	}
}

func TestMultiGetFollowsMovedAndKeepsOrder(t *testing.T) {
	fc := newFakeCluster(t, 2)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	k0, k1 := fc.keyOn(0), fc.keyOn(1)

	if _, err := cluster.Do("MSET", k0, "a", k1, "b"); err != nil {
		t.Fatal(err)
	}

	// shard 0's slots move to shard 1 (with data), the client does not know yet
	fc.shards[1].mu.Lock()
	fc.shards[1].kv[k0] = "a"
	fc.shards[1].mu.Unlock()
	fc.moveAll(0, 1)

	vals, err := Strings(cluster.Do("MGET", k1, k0, k1))
	if err != nil || len(vals) != 3 || vals[0] != "b" || vals[1] != "a" || vals[2] != "b" {
		t.Fatalf("MGET after a topology change: %v, %v", vals, err)
	}
}

func TestMultiSetFollowsMoved(t *testing.T) {
	fc := newFakeCluster(t, 2)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	k0, k1 := fc.keyOn(0), fc.keyOn(1)

	fc.moveAll(0, 1)

	if _, err := cluster.Do("MSET", k0, "a", k1, "b"); err != nil {
		t.Fatalf("MSET after a topology change: %v", err)
	}

	for _, k := range []string{k0, k1} {
		if _, ok := fc.shards[1].value(k); !ok {
			t.Errorf("%s was not written to the new owner", k)
		}
	}
}

// A node answering with fewer elements than keys asked used to index out of range (panic).
func TestMultiGetShortReplyIsAnErrorNotAPanic(t *testing.T) {
	fc := newFakeCluster(t, 1)
	cluster := mustCluster(t, testOptions(fc.addrs()...))

	fc.shards[0].setOverride(func(cmd string, _ []string) (string, bool) {
		if cmd == "MGET" {
			return "*1\r\n" + bulk("only-one"), true
		}

		return "", false
	})

	if _, err := cluster.Do("MGET", "{x}a", "{x}b", "{x}c"); err == nil {
		t.Fatal("expected an error for a short MGET reply")
	}
}

func TestBatchOrderAcrossNodes(t *testing.T) {
	fc := newFakeCluster(t, 2)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	k0, k1 := fc.keyOn(0), fc.keyOn(1)

	batch := cluster.NewBatch()
	for _, c := range [][]interface{}{{"SET", k0, "a"}, {"SET", k1, "b"}, {"GET", k0}, {"GET", k1}, {"GET", k0}} {
		if err := batch.Put(c[0].(string), c[1:]...); err != nil {
			t.Fatal(err)
		}
	}

	replies, err := cluster.RunBatch(batch)
	if err != nil || len(replies) != 5 {
		t.Fatalf("%v %v", replies, err)
	}

	if string(replies[2].([]byte)) != "a" || string(replies[3].([]byte)) != "b" || string(replies[4].([]byte)) != "a" {
		t.Fatalf("replies out of order: %v", replies)
	}
}

func TestBatchRepeatedCommandsOnSameNodeArePipelined(t *testing.T) {
	fc := newFakeCluster(t, 1)
	cluster := mustCluster(t, testOptions(fc.addrs()...))

	batch := cluster.NewBatch()
	for i := 0; i < 10; i++ {
		_ = batch.Put("SET", "k", fmt.Sprint(i))
	}

	before := fc.shards[0].acceptedConns()

	if _, err := cluster.RunBatch(batch); err != nil {
		t.Fatal(err)
	}

	if fc.shards[0].acceptedConns()-before > 1 {
		t.Fatal("a batch for one node must use one connection")
	}
}

func TestBatchFollowsMoved(t *testing.T) {
	fc := newFakeCluster(t, 2)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	k0 := fc.keyOn(0)

	fc.moveAll(0, 1)

	batch := cluster.NewBatch()
	_ = batch.Put("SET", k0, "a")
	_ = batch.Put("GET", k0)

	replies, err := cluster.RunBatch(batch)
	if err != nil {
		t.Fatal(err)
	}

	if e, ok := replies[0].(redisError); ok {
		t.Fatalf("a MOVED reply leaked into the batch result: %v", e)
	}

	if got, _ := Bytes(replies[1], nil); string(got) != "a" {
		t.Fatalf("GET after redirected SET returned %q", got)
	}
}

// An unsupported argument type used to be ignored in a batch, sending a corrupt command stream.
func TestBatchBadArgumentFailsCleanly(t *testing.T) {
	fc := newFakeCluster(t, 1)
	cluster := mustCluster(t, testOptions(fc.addrs()...))

	batch := cluster.NewBatch()
	_ = batch.Put("SET", "k", "v")
	_ = batch.Put("SET", "k2", struct{}{})

	if _, err := cluster.RunBatch(batch); err == nil {
		t.Fatal("expected an error for an unsupported argument type")
	}

	// the connection must not be poisoned for the next command
	if got, err := String(cluster.Do("SET", "k3", "v")); err != nil || got != "OK" {
		t.Fatalf("after a failed batch: %q, %v", got, err)
	}
}

func TestUnsupportedArgumentDoesNotPoisonTheConnection(t *testing.T) {
	fc := newFakeCluster(t, 1)
	cluster := mustCluster(t, testOptions(fc.addrs()...))

	if _, err := cluster.Do("SET", "k", struct{}{}); err == nil {
		t.Fatal("expected an error")
	}

	if got, err := String(cluster.Do("SET", "k", "v")); err != nil || got != "OK" {
		t.Fatalf("%q, %v", got, err)
	}
}

func TestScalarArgumentTypes(t *testing.T) {
	fc := newFakeCluster(t, 1)
	cluster := mustCluster(t, testOptions(fc.addrs()...))

	for i, v := range []interface{}{int8(-8), int16(16), int32(-32), int64(64), uint(7), uint8(8), uint16(16), uint32(32),
		uint64(1<<63 + 5), float32(1.5), float64(2.25), "s", []byte("b")} {
		key := fmt.Sprintf("k%d", i)

		if _, err := cluster.Do("SET", key, v); err != nil {
			t.Fatalf("SET %T: %v", v, err)
		}

		// the same key given as a number must hash like the text that was sent
		got, _ := fc.shards[0].value(key)

		want := fmt.Sprint(v)
		if b, ok := v.([]byte); ok {
			want = string(b)
		}

		if got != want {
			t.Errorf("%T %v was sent as %q", v, v, got)
		}
	}

	for _, k := range []interface{}{int8(5), uint16(5), int32(5), uint64(5), uint(5)} {
		if _, err := cluster.Do("SET", k, "x"); err != nil {
			t.Fatalf("key of type %T: %v", k, err)
		}

		if _, ok := fc.shards[0].value("5"); !ok {
			t.Fatalf("key of type %T was not stored as \"5\"", k)
		}
	}
}

// A demoted master answers writes with READONLY: that must refresh the topology, but a flood of such errors
// must not flood the cluster with CLUSTER SLOTS.
func TestReadonlyRefreshesTopologyAtABoundedRate(t *testing.T) {
	fc := newFakeCluster(t, 1)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	shard := fc.shards[0]
	before := shard.count("CLUSTER")

	shard.setReadonly(true)

	deadline := time.Now().Add(400 * time.Millisecond)
	for time.Now().Before(deadline) {
		reply, err := cluster.Do("SET", "k", "v")
		if err != nil {
			t.Fatal(err)
		}

		if e, ok := reply.(redisError); !ok || !strings.HasPrefix(string(e), "READONLY") {
			t.Fatalf("expected the READONLY reply, got %v", reply)
		}
	}

	time.Sleep(1500 * time.Millisecond)

	refreshes := shard.count("CLUSTER") - before
	if refreshes < 1 {
		t.Fatal("READONLY must trigger a topology refresh")
	}

	if refreshes > 3 {
		t.Fatalf("topology refreshes are not rate limited: %d", refreshes)
	}
}

func TestWriteTimeoutWhenServerStopsReading(t *testing.T) {
	node := startFakeNode(t, func(_ net.Conn, _ []string) { time.Sleep(10 * time.Second) })
	opts := testOptions(node.addr())
	opts.WriteTimeout = 300 * time.Millisecond
	opts.ReadTimeout = 300 * time.Millisecond
	cluster := mustCluster(t, opts)

	// the first command makes the server stop reading, the big second one cannot be written
	go func() { _, _ = cluster.Do("GET", "a") }()

	time.Sleep(100 * time.Millisecond)

	done := make(chan error, 1)

	go func() {
		_, err := cluster.Do("SET", "b", strings.Repeat("x", 128<<20))
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected a write timeout")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("write did not time out")
	}
}

func TestConnectTimeoutToUnresponsiveNode(t *testing.T) {
	// 192.0.2.0/24 is reserved for documentation: packets go nowhere (or fail at once on sandboxed networks)
	opts := testOptions("192.0.2.1:6379")
	opts.ConnTimeout = 300 * time.Millisecond

	start := time.Now()

	if _, err := NewCluster(opts); err == nil {
		t.Fatal("expected an error")
	}

	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("connect timeout not honoured: %v", d)
	}
}

func TestLargeValuesRoundTrip(t *testing.T) {
	fc := newFakeCluster(t, 1)
	cluster := mustCluster(t, testOptions(fc.addrs()...))

	opts := testOptions(fc.addrs()...)
	opts.ReadTimeout, opts.WriteTimeout = 5*time.Second, 5*time.Second
	cluster = mustCluster(t, opts)

	for _, size := range []int{0, 1, bulkDirectLimit - 1, bulkDirectLimit, bulkDirectLimit + 1, 5 << 20} {
		v := strings.Repeat("\xff\r\n", size/3+1)[:size]

		if _, err := cluster.Do("SET", "big", v); err != nil {
			t.Fatalf("size %d: %v", size, err)
		}

		got, err := String(cluster.Do("GET", "big"))
		if err != nil || got != v {
			t.Fatalf("size %d: round trip failed (%v, got %d bytes)", size, err, len(got))
		}
	}
}

// Everything at once, under -race: commands from many goroutines while nodes die and come back and slots move.
func TestConcurrentUseWithTopologyChurn(t *testing.T) {
	fc := newFakeCluster(t, 3)
	opts := testOptions(fc.addrs()...)
	opts.KeepAlive = 4
	cluster := mustCluster(t, opts)

	stop := make(chan struct{})

	var wg sync.WaitGroup

	for g := 0; g < 12; g++ {
		wg.Add(1)

		go func(g int) {
			defer wg.Done()

			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}

				k := fmt.Sprintf("key-%d-%d", g, i%50)

				switch i % 4 {
				case 0:
					_, _ = cluster.Do("SET", k, "v")
				case 1:
					_, _ = cluster.Do("GET", k)
				case 2:
					_, _ = cluster.Do("MGET", k, "other", "{t}a")
				default:
					b := cluster.NewBatch()
					_ = b.Put("SET", k, "v")
					_ = b.Put("GET", k)
					_, _ = cluster.RunBatch(b)
				}
			}
		}(g)
	}

	for round := 0; round < 4; round++ {
		time.Sleep(60 * time.Millisecond)
		fc.shards[1].stop()
		fc.moveAll(1, 0)
		time.Sleep(60 * time.Millisecond)
		fc.shards[1].start()
		fc.moveAll(0, 1)
		fc.shards[2].dropConns()
	}

	close(stop)
	wg.Wait()

	// settled: the client must work again after the churn
	var err error

	for i := 0; i < 30; i++ {
		if _, err = cluster.Do("SET", fc.keyOn(1), "v"); err == nil {
			break
		}

		time.Sleep(100 * time.Millisecond)
	}

	if err != nil {
		t.Fatalf("not usable after topology churn: %v", err)
	}
}
