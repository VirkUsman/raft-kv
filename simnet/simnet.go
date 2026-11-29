// Package simnet is an in-process network for tests. Every call goes through
// it, so a test can cut links, split the cluster into partitions, drop
// messages and add latency without touching real sockets.
package simnet

import (
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// Handler serves one incoming call. It returns false when the node is not
// able to answer (for example it has been shut down).
type Handler func(method string, args any) (reply any, ok bool)

// Network connects registered nodes. IDs that are never registered, such as
// clients, can still place calls and are not affected by partitions.
type Network struct {
	mu        sync.Mutex
	handlers  map[int]Handler
	group     map[int]int // partition group per node, absent means "everyone"
	cut       map[int]bool
	dropProb  float64
	minDelay  time.Duration
	maxDelay  time.Duration
	rng       *rand.Rand
	sent      atomic.Int64
	delivered atomic.Int64
}

// New returns a network with a fixed random seed for drops and delays.
func New(seed int64) *Network {
	return &Network{
		handlers: map[int]Handler{},
		group:    map[int]int{},
		cut:      map[int]bool{},
		rng:      rand.New(rand.NewSource(seed)),
	}
}

// Register attaches a handler to a node ID, replacing any earlier one.
func (n *Network) Register(id int, h Handler) {
	n.mu.Lock()
	n.handlers[id] = h
	n.mu.Unlock()
}

// Unregister removes a node. Calls to it fail until it registers again.
func (n *Network) Unregister(id int) {
	n.mu.Lock()
	delete(n.handlers, id)
	n.mu.Unlock()
}

// Disconnect isolates one node from everyone, in both directions.
func (n *Network) Disconnect(id int) {
	n.mu.Lock()
	n.cut[id] = true
	n.mu.Unlock()
}

// Connect undoes Disconnect.
func (n *Network) Connect(id int) {
	n.mu.Lock()
	delete(n.cut, id)
	n.mu.Unlock()
}

// Partition splits the listed nodes into groups. Nodes in different groups
// cannot talk. A node that appears in no group is cut off from all of them.
func (n *Network) Partition(groups ...[]int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = map[int]int{}
	for g, ids := range groups {
		for _, id := range ids {
			n.group[id] = g + 1
		}
	}
	if len(groups) == 0 {
		n.group = map[int]int{}
		return
	}
	// Mark every registered node that was not listed as its own island.
	next := len(groups) + 1
	for id := range n.handlers {
		if _, ok := n.group[id]; !ok {
			n.group[id] = next
			next++
		}
	}
}

// Heal removes all partitions and disconnects.
func (n *Network) Heal() {
	n.mu.Lock()
	n.group = map[int]int{}
	n.cut = map[int]bool{}
	n.mu.Unlock()
}

// SetDropRate sets the chance, from 0 to 1, that any single message (request
// or reply) is lost.
func (n *Network) SetDropRate(p float64) {
	n.mu.Lock()
	n.dropProb = p
	n.mu.Unlock()
}

// SetDelay makes every message take a random time between min and max.
func (n *Network) SetDelay(min, max time.Duration) {
	n.mu.Lock()
	n.minDelay, n.maxDelay = min, max
	n.mu.Unlock()
}

// Stats returns how many messages were sent and how many arrived.
func (n *Network) Stats() (sent, delivered int64) {
	return n.sent.Load(), n.delivered.Load()
}

func (n *Network) linkUp(from, to int) bool {
	if n.cut[from] || n.cut[to] {
		return false
	}
	gf, okf := n.group[from]
	gt, okt := n.group[to]
	if okf && okt {
		return gf == gt
	}
	return true
}

// lose decides the fate of one message and how long it takes.
func (n *Network) lose(from, to int) (lost bool, d time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.linkUp(from, to) {
		return true, 0
	}
	if n.dropProb > 0 && n.rng.Float64() < n.dropProb {
		return true, 0
	}
	if n.maxDelay > 0 {
		d = n.minDelay
		if n.maxDelay > n.minDelay {
			d += time.Duration(n.rng.Int63n(int64(n.maxDelay - n.minDelay)))
		}
	}
	return false, d
}

// Endpoint is one node's view of the network.
type Endpoint struct {
	net  *Network
	from int
}

// Endpoint returns the sender handle for a node or client ID.
func (n *Network) Endpoint(from int) *Endpoint { return &Endpoint{net: n, from: from} }

// Call sends a request and waits for the reply. It reports false when the
// request or the reply was lost, or the target is down. The handler runs on
// the caller's goroutine, so one slow handler only stalls its own call.
func (e *Endpoint) Call(to int, method string, args any) (any, bool) {
	n := e.net
	n.sent.Add(1)
	lost, d := n.lose(e.from, to)
	if lost {
		return nil, false
	}
	if d > 0 {
		time.Sleep(d)
	}
	n.mu.Lock()
	h := n.handlers[to]
	up := n.linkUp(e.from, to) // a partition may have formed in flight
	n.mu.Unlock()
	if h == nil || !up {
		return nil, false
	}
	n.delivered.Add(1)
	reply, ok := h(method, args)
	if !ok {
		return nil, false
	}
	n.sent.Add(1)
	lost, d = n.lose(to, e.from)
	if lost {
		return nil, false
	}
	if d > 0 {
		time.Sleep(d)
	}
	n.mu.Lock()
	up = n.linkUp(to, e.from)
	n.mu.Unlock()
	if !up {
		return nil, false
	}
	n.delivered.Add(1)
	return reply, true
}
