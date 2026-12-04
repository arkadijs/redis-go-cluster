package redis

import (
	"testing"
	"time"
)

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)

	for time.Now().Before(deadline) {
		if cond() {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for: %s", what)
}

func TestPoolReusesIdleConnection(t *testing.T) {
	fc := newFakeCluster(t, 1)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	shard := fc.shards[0]

	for i := 0; i < 20; i++ {
		if _, err := cluster.Do("SET", "k", "v"); err != nil {
			t.Fatal(err)
		}
	}

	// one connection for the topology lookup at most, one for the commands
	if n := shard.acceptedConns(); n > 2 {
		t.Fatalf("sequential commands should reuse a connection, but %d were accepted", n)
	}
}

// Idle connections older than AliveTime must be closed, not just forgotten (leaked sockets stay open on the
// server, which is how Valkey's connection count creeps up).
func TestPoolClosesEvictedIdleConnections(t *testing.T) {
	fc := newFakeCluster(t, 1)
	opts := testOptions(fc.addrs()...)
	opts.AliveTime = 150 * time.Millisecond
	cluster := mustCluster(t, opts)
	shard := fc.shards[0]

	// open several connections at once, then let them all go idle
	done := make(chan struct{})

	for i := 0; i < 5; i++ {
		go func() {
			_, _ = cluster.Do("GET", "k")
			done <- struct{}{}
		}()
	}

	for i := 0; i < 5; i++ {
		<-done
	}

	time.Sleep(400 * time.Millisecond) // all idle connections are now stale

	if _, err := cluster.Do("GET", "k"); err != nil {
		t.Fatal(err)
	}

	eventually(t, "stale idle connections to be closed", func() bool { return shard.openConns() <= 1 })
}

// The server may close idle connections (timeout, restart, failover reset). The next command must not fail
// because it happened to pick the dead pooled connection.
func TestPoolReplacesConnectionClosedByServer(t *testing.T) {
	fc := newFakeCluster(t, 1)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	shard := fc.shards[0]

	if _, err := cluster.Do("SET", "k", "v"); err != nil {
		t.Fatal(err)
	}

	before := shard.acceptedConns()

	shard.dropConns()
	time.Sleep(50 * time.Millisecond)

	for i := 0; i < 5; i++ {
		got, err := String(cluster.Do("GET", "k"))
		if err != nil || got != "v" {
			t.Fatalf("attempt %d after the server dropped idle connections: %q, %v", i, got, err)
		}
	}

	if shard.acceptedConns() <= before {
		t.Fatal("expected a new connection to be opened")
	}
}

func TestPoolDoesNotKeepMoreThanKeepAlive(t *testing.T) {
	fc := newFakeCluster(t, 1)
	opts := testOptions(fc.addrs()...)
	opts.KeepAlive = 2
	cluster := mustCluster(t, opts)
	shard := fc.shards[0]

	done := make(chan struct{})

	for i := 0; i < 10; i++ {
		go func() {
			_, _ = cluster.Do("GET", "k")
			done <- struct{}{}
		}()
	}

	for i := 0; i < 10; i++ {
		<-done
	}

	eventually(t, "surplus connections to be closed", func() bool { return shard.openConns() <= 2 })
}

func TestNewClusterDoesNotLeakTopologyConnection(t *testing.T) {
	fc := newFakeCluster(t, 1)
	cluster := mustCluster(t, testOptions(fc.addrs()...))
	_ = cluster

	eventually(t, "topology lookup connection to be closed", func() bool { return fc.shards[0].openConns() == 0 })
}
