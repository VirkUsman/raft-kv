package raft_test

import (
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/VirkUsman/raft-kv/raft"
	"github.com/VirkUsman/raft-kv/simnet"
)

// benchCluster is a bare cluster: consumers only count, so the numbers show
// the protocol and not the test harness.
type benchCluster struct {
	net  *simnet.Network
	rfs  []*raft.Raft
	stop chan struct{}

	mu      sync.Mutex
	waiters map[int]chan struct{} // index -> closed when the leader applies it
	leader  int
}

func newBenchCluster(b *testing.B, n int, mkStore func(i int) raft.Storage, oneWay time.Duration) *benchCluster {
	b.Helper()
	c := &benchCluster{net: simnet.New(1), stop: make(chan struct{}), waiters: map[int]chan struct{}{}, leader: -1}
	if oneWay > 0 {
		c.net.SetDelay(oneWay, oneWay)
	}
	for i := 0; i < n; i++ {
		ch := make(chan raft.ApplyMsg, 8192)
		rf := raft.New(raft.Config{ID: i, N: n, Seed: 1}, c.net.Endpoint(i), mkStore(i), ch)
		c.rfs = append(c.rfs, rf)
		c.net.Register(i, rf.Handle)
		go func(i int) {
			for {
				select {
				case <-c.stop:
					return
				case m := <-ch:
					if !m.CommandValid {
						continue
					}
					c.mu.Lock()
					if i == c.leader {
						if w, ok := c.waiters[m.Index]; ok {
							close(w)
							delete(c.waiters, m.Index)
						}
					}
					c.mu.Unlock()
				}
			}
		}(i)
	}
	b.Cleanup(func() {
		close(c.stop)
		for _, rf := range c.rfs {
			rf.Kill()
		}
	})
	c.findLeader(b)
	return c
}

func (c *benchCluster) findLeader(b *testing.B) {
	b.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for i, rf := range c.rfs {
			if _, ok := rf.State(); ok {
				c.mu.Lock()
				c.leader = i
				c.mu.Unlock()
				time.Sleep(100 * time.Millisecond) // let the no-op commit and settle
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	b.Fatal("no leader")
}

// propose submits cmd and blocks until the leader has applied it.
func (c *benchCluster) propose(cmd []byte) bool {
	c.mu.Lock()
	l := c.leader
	idx, _, ok := c.rfs[l].Start(cmd)
	if !ok {
		c.mu.Unlock()
		return false
	}
	w := make(chan struct{})
	c.waiters[idx] = w
	c.mu.Unlock()
	select {
	case <-w:
		return true
	case <-time.After(5 * time.Second):
		return false
	}
}

func memStore(int) raft.Storage { return raft.NewMemStorage() }

func benchLatency(b *testing.B, n int, mk func(int) raft.Storage, oneWay time.Duration) {
	c := newBenchCluster(b, n, mk, oneWay)
	cmd := make([]byte, 128)
	lat := make([]time.Duration, 0, b.N)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		t0 := time.Now()
		if !c.propose(cmd) {
			b.Fatal("proposal did not commit")
		}
		lat = append(lat, time.Since(t0))
	}
	b.StopTimer()
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	b.ReportMetric(float64(lat[len(lat)/2])/1e3, "p50-µs")
	b.ReportMetric(float64(lat[len(lat)*99/100])/1e3, "p99-µs")
}

// One proposal at a time: the time from Start to the leader applying it.
func BenchmarkCommitLatency(b *testing.B) {
	for _, n := range []int{3, 5} {
		for _, net := range []struct {
			name string
			d    time.Duration
		}{{"inproc", 0}, {"500us-link", 500 * time.Microsecond}} {
			b.Run(fmt.Sprintf("%dnodes/%s", n, net.name), func(b *testing.B) {
				benchLatency(b, n, memStore, net.d)
			})
		}
	}
}

// The same on three nodes with the log in a file, with and without fsync.
func BenchmarkCommitLatencyStorage(b *testing.B) {
	file := func(sync bool) func(int) raft.Storage {
		return func(i int) raft.Storage {
			fs, err := raft.OpenFileStorage(b.TempDir(), sync)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { fs.Close() })
			return fs
		}
	}
	b.Run("memory", func(b *testing.B) { benchLatency(b, 3, memStore, 0) })
	b.Run("file-nosync", func(b *testing.B) { benchLatency(b, 3, file(false), 0) })
	b.Run("file-fsync", func(b *testing.B) { benchLatency(b, 3, file(true), 0) })
}

// Many proposers at once, so batching can kick in.
func BenchmarkThroughput(b *testing.B) {
	for _, n := range []int{3, 5} {
		for _, workers := range []int{1, 16, 128} {
			b.Run(fmt.Sprintf("%dnodes/%dclients", n, workers), func(b *testing.B) {
				c := newBenchCluster(b, n, memStore, 0)
				cmd := make([]byte, 128)
				sent0, _ := c.net.Stats()
				var wg sync.WaitGroup
				per := b.N / workers
				if per == 0 {
					per = 1
				}
				b.ResetTimer()
				start := time.Now()
				for w := 0; w < workers; w++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for i := 0; i < per; i++ {
							if !c.propose(cmd) {
								b.Error("proposal did not commit")
								return
							}
						}
					}()
				}
				wg.Wait()
				el := time.Since(start)
				b.StopTimer()
				ops := per * workers
				sent1, _ := c.net.Stats()
				b.ReportMetric(float64(ops)/el.Seconds(), "commits/s")
				b.ReportMetric(float64(sent1-sent0)/float64(ops), "msgs/commit")
			})
		}
	}
}
