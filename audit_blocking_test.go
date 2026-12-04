package redis

import (
	"testing"
	"time"
)

func TestBlockingTimeoutParsing(t *testing.T) {
	for _, c := range []struct {
		cmd     string
		args    []interface{}
		d       time.Duration
		forever bool
		ok      bool
	}{
		{"BZPOPMIN", []interface{}{"k", 50}, 50 * time.Second, false, true},
		{"bzpopmin", []interface{}{"k", int64(5)}, 5 * time.Second, false, true},
		{"BLPOP", []interface{}{"a", "b", 2.5}, 2500 * time.Millisecond, false, true},
		{"BRPOP", []interface{}{"k", "3"}, 3 * time.Second, false, true},
		{"BRPOP", []interface{}{"k", []byte("0.5")}, 500 * time.Millisecond, false, true},
		{"BLMOVE", []interface{}{"s", "d", "LEFT", "RIGHT", 7}, 7 * time.Second, false, true},
		{"BRPOPLPUSH", []interface{}{"s", "d", 4}, 4 * time.Second, false, true},
		{"BZPOPMAX", []interface{}{"k", 0}, 0, true, true},
		{"BLPOP", []interface{}{"k", uint8(9)}, 9 * time.Second, false, true},
		{"BZPOPMIN", []interface{}{"k", -1}, 0, false, false},
		{"BZPOPMIN", []interface{}{"k", "soon"}, 0, false, false},
		{"BZPOPMIN", []interface{}{"k", struct{}{}}, 0, false, false},
		{"BZPOPMIN", []interface{}{"k"}, 0, false, false},
		{"GET", []interface{}{"k", 5}, 0, false, false},
		{"ZADD", []interface{}{"k", 1, "m"}, 0, false, false},
	} {
		d, forever, ok := blockingTimeout(c.cmd, c.args)
		if d != c.d || forever != c.forever || ok != c.ok {
			t.Errorf("%s %v: got (%v, %v, %v), want (%v, %v, %v)", c.cmd, c.args, d, forever, ok, c.d, c.forever, c.ok)
		}
	}
}

func replyAfter(delay time.Duration, reply string) func(string, []string) (string, bool) {
	return func(cmd string, _ []string) (string, bool) {
		if cmd == "BZPOPMIN" || cmd == "BLPOP" || cmd == "BRPOP" {
			time.Sleep(delay)

			return reply, true
		}

		return "", false
	}
}

// BZPOPMIN k 50 is a long poll: the server answers after up to 50 s. The read timeout must not cut it short.
func TestBlockingCommandIsNotCutByReadTimeout(t *testing.T) {
	fc := newFakeCluster(t, 1)
	opts := testOptions(fc.addrs()...)
	opts.ReadTimeout = 300 * time.Millisecond
	cluster := mustCluster(t, opts)

	fc.shards[0].setOverride(replyAfter(1200*time.Millisecond, "*-1\r\n"))

	start := time.Now()

	reply, err := cluster.Do("BZPOPMIN", "k", 1)
	if err != nil || reply != nil {
		t.Fatalf("a blocking command that times out on the server must return the empty reply, got %v, %v", reply, err)
	}

	if time.Since(start) < 1100*time.Millisecond {
		t.Fatalf("returned too early: %v", time.Since(start))
	}
}

func TestBlockingCommandStillTimesOutWhenServerIsSilent(t *testing.T) {
	fc := newFakeCluster(t, 1)
	opts := testOptions(fc.addrs()...)
	opts.ReadTimeout = 300 * time.Millisecond
	cluster := mustCluster(t, opts)

	fc.shards[0].setOverride(replyAfter(10*time.Second, "*-1\r\n"))

	start := time.Now()

	if _, err := cluster.Do("BZPOPMIN", "k", 1); err == nil {
		t.Fatal("expected a timeout")
	}

	if d := time.Since(start); d < time.Second || d > 2500*time.Millisecond {
		t.Fatalf("a 1 s blocking command with a 300 ms margin must fail after about 1.3 s, took %v", d)
	}
}

func TestBlockingFractionalAndForeverTimeouts(t *testing.T) {
	fc := newFakeCluster(t, 1)
	opts := testOptions(fc.addrs()...)
	opts.ReadTimeout = 200 * time.Millisecond
	cluster := mustCluster(t, opts)

	fc.shards[0].setOverride(replyAfter(550*time.Millisecond, "*-1\r\n"))

	if _, err := cluster.Do("BLPOP", "k", 0.5); err != nil {
		t.Fatalf("fractional timeout: %v", err)
	}

	if _, err := cluster.Do("BRPOP", "k", "0.5"); err != nil {
		t.Fatalf("fractional timeout as text: %v", err)
	}

	// timeout 0 blocks until an element arrives: no deadline
	if _, err := cluster.Do("BLPOP", "k", 0); err != nil {
		t.Fatalf("timeout 0 (forever): %v", err)
	}
}

// After a blocking command the pooled connection must go back to the normal read timeout.
func TestBlockingAllowanceDoesNotLeakIntoLaterCommands(t *testing.T) {
	fc := newFakeCluster(t, 1)
	opts := testOptions(fc.addrs()...)
	opts.ReadTimeout = 300 * time.Millisecond
	opts.KeepAlive = 1
	cluster := mustCluster(t, opts)
	shard := fc.shards[0]

	shard.setOverride(func(cmd string, _ []string) (string, bool) {
		if cmd == "BZPOPMIN" {
			return "*-1\r\n", true
		}

		return "", false
	})

	if _, err := cluster.Do("BZPOPMIN", "k", 30); err != nil {
		t.Fatal(err)
	}

	before := shard.acceptedConns()

	shard.setOverride(func(cmd string, _ []string) (string, bool) {
		if cmd == "GET" {
			time.Sleep(5 * time.Second)

			return "$-1\r\n", true
		}

		return "", false
	})

	start := time.Now()

	if _, err := cluster.Do("GET", "k"); err == nil {
		t.Fatal("expected the GET to time out")
	}

	if d := time.Since(start); d > time.Second {
		t.Fatalf("the 30 s allowance of the earlier blocking command leaked into a plain GET (%v)", d)
	}

	if shard.acceptedConns() != before {
		t.Fatal("the test did not reuse the pooled connection, so it proves nothing")
	}
}

func TestBlockingCommandInBatch(t *testing.T) {
	fc := newFakeCluster(t, 1)
	opts := testOptions(fc.addrs()...)
	opts.ReadTimeout = 300 * time.Millisecond
	cluster := mustCluster(t, opts)

	fc.shards[0].setOverride(replyAfter(700*time.Millisecond, "*-1\r\n"))

	batch := cluster.NewBatch()
	_ = batch.Put("SET", "a", "1")
	_ = batch.Put("BZPOPMIN", "a", 1)

	if _, err := cluster.RunBatch(batch); err != nil {
		t.Fatalf("a blocking command in a batch: %v", err)
	}
}
