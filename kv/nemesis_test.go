package kv_test

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/VirkUsman/raft-kv/kv"
	"github.com/VirkUsman/raft-kv/raft"
	"github.com/VirkUsman/raft-kv/simnet"
)

// fileCluster is a KV cluster whose nodes keep their state in FileStorage, so
// a crash closes the file and a restart replays it from disk.
type fileCluster struct {
	t       testing.TB
	n       int
	dirs    []string
	net     *simnet.Network
	mu      sync.Mutex
	servers []*kv.Server
	stores  []*raft.FileStorage
	nextCli int64
}

func newFileCluster(t testing.TB, n, seed int) *fileCluster {
	c := &fileCluster{t: t, n: n, net: simnet.New(int64(seed)), servers: make([]*kv.Server, n), stores: make([]*raft.FileStorage, n)}
	root := t.TempDir()
	for i := 0; i < n; i++ {
		c.dirs = append(c.dirs, filepath.Join(root, fmt.Sprint(i)))
		c.start(i)
	}
	t.Cleanup(func() {
		for i := 0; i < n; i++ {
			c.crash(i)
		}
	})
	return c
}

func (c *fileCluster) start(i int) {
	fs, err := raft.OpenFileStorage(c.dirs[i], false)
	if err != nil {
		c.t.Fatalf("node %d: reopen: %v", i, err)
	}
	s := kv.NewServer(raft.Config{ID: i, N: c.n, Seed: int64(i)}, c.net.Endpoint(i), fs, 15)
	c.mu.Lock()
	c.servers[i], c.stores[i] = s, fs
	c.mu.Unlock()
	c.net.Register(i, s.Handle)
}

func (c *fileCluster) crash(i int) {
	c.mu.Lock()
	s, fs := c.servers[i], c.stores[i]
	c.servers[i], c.stores[i] = nil, nil
	c.mu.Unlock()
	if s == nil {
		return
	}
	c.net.Unregister(i)
	s.Kill()
	// Kill takes the Raft lock, so no write is in progress or can start.
	fs.Close()
}

func (c *fileCluster) alive(i int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.servers[i] != nil
}

func (c *fileCluster) client() *kv.Client {
	c.mu.Lock()
	c.nextCli++
	id := c.nextCli
	c.mu.Unlock()
	ids := make([]int, c.n)
	for i := range ids {
		ids[i] = i
	}
	return kv.NewClient(c.net.Endpoint(1000+int(id)), ids, id)
}

// nemesis applies a random fault schedule drawn from rng until stop closes:
// random two-way partitions (minority and majority sides), crashes and
// restarts of up to two nodes at once, message loss and latency.
func (c *fileCluster) nemesis(rng *rand.Rand, stop <-chan struct{}, log func(string)) {
	for {
		select {
		case <-stop:
			return
		case <-time.After(time.Duration(50+rng.Intn(200)) * time.Millisecond):
		}
		switch rng.Intn(5) {
		case 0, 1:
			perm := rng.Perm(c.n)
			cut := 1 + rng.Intn(c.n-1)
			c.net.Partition(perm[:cut], perm[cut:])
			log(fmt.Sprintf("partition %v | %v", perm[:cut], perm[cut:]))
			time.Sleep(time.Duration(200+rng.Intn(600)) * time.Millisecond)
			c.net.Heal()
		case 2:
			k := 1 + rng.Intn(2)
			down := rng.Perm(c.n)[:k]
			for _, i := range down {
				c.crash(i)
			}
			log(fmt.Sprintf("crash %v", down))
			time.Sleep(time.Duration(100+rng.Intn(500)) * time.Millisecond)
			for _, i := range down {
				c.start(i)
			}
		case 3:
			p := 0.05 + rng.Float64()*0.15
			c.net.SetDropRate(p)
			log(fmt.Sprintf("drop %.2f", p))
			time.Sleep(time.Duration(200+rng.Intn(400)) * time.Millisecond)
			c.net.SetDropRate(0)
		default:
			d := time.Duration(1+rng.Intn(15)) * time.Millisecond
			c.net.SetDelay(0, d)
			log(fmt.Sprintf("delay up to %v", d))
			time.Sleep(time.Duration(200+rng.Intn(400)) * time.Millisecond)
			c.net.SetDelay(0, 0)
		}
	}
}

// TestLinearizableRandomFaults runs a mixed put/get workload against five
// nodes on FileStorage while a seeded nemesis partitions, crashes and slows
// the cluster, then checks every key's history for linearizability. Each seed
// is a different fault schedule.
func TestLinearizableRandomFaults(t *testing.T) {
	seeds := []int{1, 2, 3, 4, 5, 6}
	if testing.Short() {
		seeds = seeds[:2]
	}
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			runRandomFaults(t, seed)
		})
	}
}

func runRandomFaults(t *testing.T, seed int) {
	c := newFileCluster(t, 5, seed)
	const clients, opsEach, keys = 6, 30, 4 // at most 45 ops per key for the checker
	start := time.Now()
	var hmu sync.Mutex
	hist := make([][]regOp, keys)
	var faults []string
	logf := func(s string) { hmu.Lock(); faults = append(faults, s); hmu.Unlock() }

	stop := make(chan struct{})
	var fwg sync.WaitGroup
	fwg.Add(1)
	go func() {
		defer fwg.Done()
		c.nemesis(rand.New(rand.NewSource(int64(seed)*7717)), stop, logf)
	}()

	var wg sync.WaitGroup
	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			cl := c.client()
			rng := rand.New(rand.NewSource(int64(seed*100 + ci)))
			x := ctx(t, 120*time.Second)
			for i := 0; i < opsEach; i++ {
				k := rng.Intn(keys)
				key := fmt.Sprintf("key%d", k)
				op := regOp{call: int64(time.Since(start))}
				if rng.Intn(2) == 0 {
					op.put, op.val = true, fmt.Sprintf("s%d-c%d-%d", seed, ci, i)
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
				time.Sleep(time.Duration(40+rng.Intn(120)) * time.Millisecond)
			}
		}(ci)
	}
	wg.Wait()
	close(stop)
	fwg.Wait()
	c.net.Heal()
	c.net.SetDropRate(0)
	c.net.SetDelay(0, 0)

	total := 0
	for k := 0; k < keys; k++ {
		total += len(hist[k])
		if len(hist[k]) > 64 {
			t.Fatalf("key%d has %d ops, too many for the checker", k, len(hist[k]))
		}
		if !linearizable(hist[k]) {
			t.Errorf("seed %d: history of key%d is not linearizable (%d ops); faults: %v", seed, k, len(hist[k]), faults)
		}
	}
	if total != clients*opsEach {
		t.Fatalf("recorded %d ops, want %d", total, clients*opsEach)
	}

	// Every replica that is up must end with the same map after one more
	// write goes through all of them.
	for i := 0; i < c.n; i++ {
		if !c.alive(i) {
			c.start(i)
		}
	}
	cl := c.client()
	if err := cl.Put(ctx(t, 30*time.Second), "fence", "x"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		sizes := map[int]bool{}
		for i := 0; i < c.n; i++ {
			c.mu.Lock()
			s := c.servers[i]
			c.mu.Unlock()
			sizes[s.Size()] = true
		}
		if len(sizes) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("replicas did not converge: sizes %v", sizes)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Logf("seed %d: %d ops, %d fault windows", seed, total, len(faults))
}
