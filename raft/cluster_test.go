package raft_test

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VirkUsman/raft-kv/raft"
	"github.com/VirkUsman/raft-kv/simnet"
)

// sm is a toy state machine: the ordered list of commands it has applied.
type sm struct {
	mu        sync.Mutex
	idx       int
	cmds      []string
	has       map[string]bool
	snapsSeen int
}

type snapState struct {
	Index int
	Cmds  []string
}

func newSM() *sm { return &sm{has: map[string]bool{}} }

func (s *sm) encode() []byte {
	b, _ := json.Marshal(snapState{s.idx, s.cmds})
	return b
}

func (s *sm) restore(b []byte) {
	var st snapState
	if err := json.Unmarshal(b, &st); err != nil {
		panic(err)
	}
	s.idx, s.cmds, s.has = st.Index, st.Cmds, map[string]bool{}
	for _, c := range st.Cmds {
		s.has[c] = true
	}
}

type node struct {
	rf    atomic.Pointer[raft.Raft]
	store *raft.MemStorage
	sm    atomic.Pointer[sm]
	stop  atomic.Pointer[chan struct{}]
	alive atomic.Bool
}

type cluster struct {
	t         testing.TB
	n         int
	snapEvery int
	net       *simnet.Network
	nodes     []*node

	mu        sync.Mutex
	committed map[int]string // index -> command, must agree across nodes
	leaders   map[int]int    // term -> leader id seen

	stopSampler chan struct{}
	wg          sync.WaitGroup
}

func newCluster(t testing.TB, n, snapEvery int) *cluster {
	c := &cluster{
		t: t, n: n, snapEvery: snapEvery,
		net:         simnet.New(1),
		committed:   map[int]string{},
		leaders:     map[int]int{},
		stopSampler: make(chan struct{}),
	}
	for i := 0; i < n; i++ {
		c.nodes = append(c.nodes, &node{store: raft.NewMemStorage()})
	}
	for i := 0; i < n; i++ {
		c.start(i)
	}
	c.wg.Add(1)
	go c.sample()
	t.Cleanup(c.shutdown)
	return c
}

func (c *cluster) shutdown() {
	close(c.stopSampler)
	c.wg.Wait()
	for i := range c.nodes {
		c.crash(i)
	}
}

// start launches node i from its store, which is how a restart works.
func (c *cluster) start(i int) {
	nd := c.nodes[i]
	applyCh := make(chan raft.ApplyMsg, 64)
	rf := raft.New(raft.Config{ID: i, N: c.n, Seed: int64(i)}, c.net.Endpoint(i), nd.store, applyCh)
	s, stop := newSM(), make(chan struct{})
	if snap := rf.ReadSnapshot(); len(snap) > 0 {
		s.restore(snap)
	}
	nd.rf.Store(rf)
	nd.sm.Store(s)
	nd.stop.Store(&stop)
	nd.alive.Store(true)
	c.net.Register(i, rf.Handle)
	go c.consume(i, rf, s, stop, applyCh)
}

func (c *cluster) crash(i int) {
	nd := c.nodes[i]
	if !nd.alive.Load() {
		return
	}
	nd.alive.Store(false)
	c.net.Unregister(i)
	nd.rf.Load().Kill()
	close(*nd.stop.Load())
}

func (c *cluster) consume(i int, rf *raft.Raft, s *sm, stop chan struct{}, ch chan raft.ApplyMsg) {
	for {
		select {
		case <-stop:
			return
		case m := <-ch:
			s.mu.Lock()
			if m.SnapshotValid {
				if m.SnapshotIndex <= s.idx {
					c.t.Errorf("node %d: snapshot at %d is behind state machine at %d", i, m.SnapshotIndex, s.idx)
				}
				s.restore(m.Snapshot)
				s.snapsSeen++
				s.mu.Unlock()
				continue
			}
			if m.Index != s.idx+1 {
				c.t.Errorf("node %d: applied index %d after %d", i, m.Index, s.idx)
			}
			s.idx = m.Index
			cmd := string(m.Command)
			if cmd != "" {
				s.cmds = append(s.cmds, cmd)
				s.has[cmd] = true
			}
			var snap []byte
			if c.snapEvery > 0 && m.Index%c.snapEvery == 0 {
				snap = s.encode()
			}
			s.mu.Unlock()

			c.mu.Lock()
			if old, ok := c.committed[m.Index]; ok && old != cmd {
				c.t.Errorf("index %d committed as %q on one node and %q on node %d", m.Index, old, cmd, i)
			}
			c.committed[m.Index] = cmd
			c.mu.Unlock()
			if snap != nil {
				rf.Snapshot(m.Index, snap)
			}
		}
	}
}

// sample polls every node and fails if two leaders ever share a term.
func (c *cluster) sample() {
	defer c.wg.Done()
	for {
		select {
		case <-c.stopSampler:
			return
		case <-time.After(3 * time.Millisecond):
		}
		for i, nd := range c.nodes {
			if !nd.alive.Load() {
				continue
			}
			if term, leader := nd.rf.Load().State(); leader {
				c.mu.Lock()
				if prev, ok := c.leaders[term]; ok && prev != i {
					c.t.Errorf("term %d has two leaders: %d and %d", term, prev, i)
				}
				c.leaders[term] = i
				c.mu.Unlock()
			}
		}
	}
}

func (c *cluster) waitFor(timeout time.Duration, what string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatalf("timed out after %v waiting for %s", timeout, what)
}

// leaderAmong returns the single leader among the given nodes, or -1.
func (c *cluster) leaderAmong(ids []int) int {
	found, term := -1, -1
	for _, i := range ids {
		if !c.nodes[i].alive.Load() {
			continue
		}
		if tm, ok := c.nodes[i].rf.Load().State(); ok {
			if found != -1 {
				if tm > term {
					found, term = i, tm
				}
				continue
			}
			found, term = i, tm
		}
	}
	return found
}

func (c *cluster) all() []int {
	ids := make([]int, c.n)
	for i := range ids {
		ids[i] = i
	}
	return ids
}

// waitLeader waits for a leader whose term has a majority following it.
func (c *cluster) waitLeader(ids []int) int {
	c.t.Helper()
	var l int
	c.waitFor(5*time.Second, "a leader", func() bool {
		l = c.leaderAmong(ids)
		if l < 0 {
			return false
		}
		term, _ := c.nodes[l].rf.Load().State()
		agree := 0
		for _, i := range ids {
			if c.nodes[i].alive.Load() {
				if tm, _ := c.nodes[i].rf.Load().State(); tm == term {
					agree++
				}
			}
		}
		return agree*2 > len(ids)
	})
	return l
}

func (c *cluster) count(cmd string) int {
	n := 0
	for _, nd := range c.nodes {
		if !nd.alive.Load() {
			continue
		}
		nd.sm.Load().mu.Lock()
		if nd.sm.Load().has[cmd] {
			n++
		}
		nd.sm.Load().mu.Unlock()
	}
	return n
}

// submit proposes cmd until at least want live nodes have applied it.
func (c *cluster) submit(cmd string, want int) {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for i, nd := range c.nodes {
			if !nd.alive.Load() {
				continue
			}
			if _, _, ok := nd.rf.Load().Start([]byte(cmd)); !ok {
				continue
			}
			until := time.Now().Add(1500 * time.Millisecond)
			for time.Now().Before(until) {
				if c.count(cmd) >= want {
					return
				}
				time.Sleep(3 * time.Millisecond)
			}
			_ = i
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("command %q never reached %d nodes", cmd, want)
}

// waitConverged waits until every live node applied the same log.
func (c *cluster) waitConverged() {
	c.t.Helper()
	c.waitFor(15*time.Second, "all live nodes to agree", func() bool {
		var ref string
		var refIdx int
		first := true
		for _, nd := range c.nodes {
			if !nd.alive.Load() {
				continue
			}
			nd.sm.Load().mu.Lock()
			s, idx := strings.Join(nd.sm.Load().cmds, ","), nd.sm.Load().idx
			nd.sm.Load().mu.Unlock()
			if first {
				ref, refIdx, first = s, idx, false
			} else if s != ref || idx != refIdx {
				return false
			}
		}
		return true
	})
}

func (c *cluster) has(i int, cmd string) bool {
	s := c.nodes[i].sm.Load()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.has[cmd]
}

func (c *cluster) cmds(i int) []string {
	nd := c.nodes[i]
	nd.sm.Load().mu.Lock()
	defer nd.sm.Load().mu.Unlock()
	return append([]string(nil), nd.sm.Load().cmds...)
}

func cmdName(prefix string, i int) string { return fmt.Sprintf("%s-%d", prefix, i) }

func mustRead(t testing.TB, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustWrite(t testing.TB, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}
