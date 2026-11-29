package kv_test

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VirkUsman/raft-kv/kv"
	"github.com/VirkUsman/raft-kv/raft"
	"github.com/VirkUsman/raft-kv/simnet"
)

type kvCluster struct {
	t         testing.TB
	n         int
	snapEvery int
	net       *simnet.Network
	stores    []*raft.MemStorage
	mu        sync.Mutex
	servers   []*kv.Server
	nextCli   int64
}

func newKVCluster(t testing.TB, n, snapEvery int) *kvCluster {
	c := &kvCluster{t: t, n: n, snapEvery: snapEvery, net: simnet.New(7), servers: make([]*kv.Server, n)}
	for i := 0; i < n; i++ {
		c.stores = append(c.stores, raft.NewMemStorage())
		c.start(i)
	}
	t.Cleanup(func() {
		for i := range c.servers {
			c.crash(i)
		}
	})
	return c
}

func (c *kvCluster) start(i int) {
	s := kv.NewServer(raft.Config{ID: i, N: c.n, Seed: 3}, c.net.Endpoint(i), c.stores[i], c.snapEvery)
	c.mu.Lock()
	c.servers[i] = s
	c.mu.Unlock()
	c.net.Register(i, s.Handle)
}

func (c *kvCluster) crash(i int) {
	c.mu.Lock()
	s := c.servers[i]
	c.servers[i] = nil
	c.mu.Unlock()
	if s != nil {
		c.net.Unregister(i)
		s.Kill()
	}
}

func (c *kvCluster) server(i int) *kv.Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.servers[i]
}

func (c *kvCluster) ids() []int {
	ids := make([]int, c.n)
	for i := range ids {
		ids[i] = i
	}
	return ids
}

func (c *kvCluster) client() *kv.Client {
	c.mu.Lock()
	c.nextCli++
	id := c.nextCli
	c.mu.Unlock()
	return kv.NewClient(c.net.Endpoint(1000+int(id)), c.ids(), id)
}

func (c *kvCluster) leader() int {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i := 0; i < c.n; i++ {
			if s := c.server(i); s != nil {
				if _, ok := s.Raft().State(); ok {
					return i
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return -1
}

func ctx(t testing.TB, d time.Duration) context.Context {
	c, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return c
}

func TestPutGetAppendCAS(t *testing.T) {
	c := newKVCluster(t, 3, 0)
	cl := c.client()
	x := ctx(t, 20*time.Second)

	if v, err := cl.Get(x, "missing"); err != nil || v != "" {
		t.Fatalf("get missing = %q, %v", v, err)
	}
	if err := cl.Put(x, "a", "1"); err != nil {
		t.Fatal(err)
	}
	if err := cl.Append(x, "a", "2"); err != nil {
		t.Fatal(err)
	}
	if v, _ := cl.Get(x, "a"); v != "12" {
		t.Fatalf("a = %q, want 12", v)
	}
	if ok, _ := cl.CAS(x, "a", "nope", "z"); ok {
		t.Fatal("CAS with the wrong expectation succeeded")
	}
	if ok, _ := cl.CAS(x, "a", "12", "z"); !ok {
		t.Fatal("CAS with the right expectation failed")
	}
	if v, _ := cl.Get(x, "a"); v != "z" {
		t.Fatalf("a = %q, want z", v)
	}
}

// Replies are lost and requests are retried, yet each append lands once.
func TestRetriesRunOnce(t *testing.T) {
	c := newKVCluster(t, 3, 0)
	c.leader()
	c.net.SetDropRate(0.2)
	c.net.SetDelay(0, 3*time.Millisecond)
	cl := c.client()
	x := ctx(t, 60*time.Second)
	const n = 40
	for i := 0; i < n; i++ {
		if err := cl.Append(x, "log", "x"); err != nil {
			t.Fatal(err)
		}
	}
	c.net.SetDropRate(0)
	v, err := cl.Get(x, "log")
	if err != nil || v != strings.Repeat("x", n) {
		t.Fatalf("log = %d chars (%v), want %d", len(v), err, n)
	}
}

func TestDataSurvivesLeaderCrash(t *testing.T) {
	c := newKVCluster(t, 3, 0)
	cl := c.client()
	x := ctx(t, 30*time.Second)
	for i := 0; i < 10; i++ {
		if err := cl.Put(x, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	c.crash(c.leader())
	for i := 0; i < 10; i++ {
		if v, err := cl.Get(x, fmt.Sprintf("k%d", i)); err != nil || v != fmt.Sprintf("v%d", i) {
			t.Fatalf("k%d = %q, %v", i, v, err)
		}
	}
	if err := cl.Put(x, "after", "crash"); err != nil {
		t.Fatal(err)
	}
}

// A leader cut off from the quorum must not answer reads from its own state.
func TestIsolatedLeaderServesNoStaleRead(t *testing.T) {
	c := newKVCluster(t, 3, 0)
	cl := c.client()
	x := ctx(t, 30*time.Second)
	if err := cl.Put(x, "k", "old"); err != nil {
		t.Fatal(err)
	}
	old := c.leader()
	c.net.Disconnect(old)

	// Majority side moves on.
	if err := cl.Put(x, "k", "new"); err != nil {
		t.Fatal(err)
	}
	// Asking the stranded leader directly must fail, not return "old".
	r, ok := c.net.Endpoint(2000).Call(old, "KV.Execute", &kv.Request{Kind: kv.OpGet, Key: "k", ClientID: 99, Seq: 1})
	if ok && r.(*kv.Response).Err == "" {
		t.Fatalf("isolated leader answered a read with %q", r.(*kv.Response).Value)
	}
	c.net.Heal()
	if v, _ := cl.Get(x, "k"); v != "new" {
		t.Fatalf("k = %q after heal, want new", v)
	}
}

func TestSnapshotsBoundTheLogAndSurviveRestart(t *testing.T) {
	c := newKVCluster(t, 3, 20)
	cl := c.client()
	x := ctx(t, 60*time.Second)
	for i := 0; i < 300; i++ {
		if err := cl.Put(x, fmt.Sprintf("k%d", i%25), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		if size := c.server(i).Raft().LogSize(); size > 60 {
			t.Fatalf("node %d holds %d log entries after 300 writes with snapshots every 20", i, size)
		}
	}
	for i := 0; i < 3; i++ {
		c.crash(i)
	}
	for i := 0; i < 3; i++ {
		c.start(i)
	}
	for k := 0; k < 25; k++ {
		want := fmt.Sprintf("v%d", 275+k)
		if v, err := cl.Get(x, fmt.Sprintf("k%d", k)); err != nil || v != want {
			t.Fatalf("k%d = %q (%v) after restart, want %s", k, v, err, want)
		}
	}
}

func TestLaggingReplicaCatchesUpByInstallSnapshot(t *testing.T) {
	c := newKVCluster(t, 3, 10)
	cl := c.client()
	x := ctx(t, 60*time.Second)
	if err := cl.Put(x, "warm", "up"); err != nil {
		t.Fatal(err)
	}
	lag := (c.leader() + 1) % 3
	c.net.Disconnect(lag)
	for i := 0; i < 100; i++ {
		if err := cl.Put(x, fmt.Sprintf("k%d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	c.net.Connect(lag)
	deadline := time.Now().Add(10 * time.Second)
	for c.server(lag).Size() < 101 {
		if time.Now().After(deadline) {
			t.Fatalf("lagging replica holds %d keys, want 101", c.server(lag).Size())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Several clients hammer three keys with puts and gets while leaders are cut
// off and nodes crash. Every key's history must be linearizable.
func TestLinearizableUnderFaults(t *testing.T) {
	c := newKVCluster(t, 5, 25)
	c.leader()
	const clients, opsEach, keys = 5, 18, 3

	start := time.Now()
	var hmu sync.Mutex
	hist := make([][]regOp, keys)
	var wg sync.WaitGroup
	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			cl := c.client()
			rng := rand.New(rand.NewSource(int64(ci)))
			x := ctx(t, 90*time.Second)
			for i := 0; i < opsEach; i++ {
				k := (ci*opsEach + i) % keys
				key := fmt.Sprintf("key%d", k)
				op := regOp{call: int64(time.Since(start))}
				if rng.Intn(2) == 0 {
					op.put, op.val = true, fmt.Sprintf("c%d-%d", ci, i)
					if err := cl.Put(x, key, op.val); err != nil {
						t.Errorf("put: %v", err)
						return
					}
				} else {
					v, err := cl.Get(x, key)
					if err != nil {
						t.Errorf("get: %v", err)
						return
					}
					op.val = v
				}
				op.ret = int64(time.Since(start))
				hmu.Lock()
				hist[k] = append(hist[k], op)
				hmu.Unlock()
				time.Sleep(time.Duration(rng.Intn(30)) * time.Millisecond)
			}
		}(ci)
	}

	stop := make(chan struct{})
	var fwg sync.WaitGroup
	fwg.Add(1)
	go func() {
		defer fwg.Done()
		rng := rand.New(rand.NewSource(99))
		for {
			select {
			case <-stop:
				return
			case <-time.After(300 * time.Millisecond):
			}
			switch rng.Intn(3) {
			case 0:
				l := c.leader()
				c.net.Disconnect(l)
				time.Sleep(700 * time.Millisecond)
				c.net.Heal()
			case 1:
				i := rng.Intn(5)
				c.crash(i)
				time.Sleep(400 * time.Millisecond)
				c.start(i)
			default:
				c.net.SetDropRate(0.1)
				time.Sleep(400 * time.Millisecond)
				c.net.SetDropRate(0)
			}
		}
	}()

	wg.Wait()
	close(stop)
	fwg.Wait()
	c.net.Heal()

	total := 0
	for k := 0; k < keys; k++ {
		total += len(hist[k])
		if !linearizable(hist[k]) {
			t.Errorf("history of key%d is not linearizable (%d ops)", k, len(hist[k]))
		}
	}
	if total != clients*opsEach {
		t.Fatalf("recorded %d ops, want %d", total, clients*opsEach)
	}
}

// The checker itself must reject a stale read, or the test above proves nothing.
func TestCheckerRejectsStaleRead(t *testing.T) {
	good := []regOp{
		{call: 0, ret: 10, put: true, val: "a"},
		{call: 20, ret: 30, val: "a"},
	}
	if !linearizable(good) {
		t.Fatal("rejected a valid history")
	}
	stale := []regOp{
		{call: 0, ret: 10, put: true, val: "a"},
		{call: 11, ret: 20, put: true, val: "b"},
		{call: 30, ret: 40, val: "a"}, // began after b finished
	}
	if linearizable(stale) {
		t.Fatal("accepted a stale read")
	}
	concurrent := []regOp{
		{call: 0, ret: 50, put: true, val: "a"},
		{call: 10, ret: 20, val: ""}, // may be ordered before the put
		{call: 30, ret: 40, val: "a"},
	}
	if !linearizable(concurrent) {
		t.Fatal("rejected a valid overlapping history")
	}
}
