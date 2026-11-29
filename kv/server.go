// Package kv is a replicated key-value store on top of the raft package.
// Every operation, reads included, goes through the log, so a read sees every
// write that finished before it started. Clients tag each request with a
// session ID and sequence number, so a retried write runs once.
package kv

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"strings"
	"sync"
	"time"

	"github.com/VirkUsman/raft-kv/raft"
)

// Kinds of operation.
const (
	OpGet byte = iota + 1
	OpPut
	OpAppend
	OpCAS
)

// Error strings carried in a Response.
const (
	ErrWrongLeader = "wrong leader"
	ErrTimeout     = "timeout"
)

// Request is one client operation.
type Request struct {
	Kind     byte
	Key      string
	Value    string
	Expect   string // CAS only
	ClientID int64
	Seq      int64
}

// Response answers a Request. OK is false for a Get of a missing key and for
// a CAS that did not match; for a failed CAS, Value holds the current value.
type Response struct {
	Err   string
	Value string
	OK    bool
}

type session struct {
	Seq  int64
	Resp Response
}

// waitKey names one client request. A waiter is found by it, so the answer
// reaches the caller whichever index the request ended up at.
type waitKey struct{ clientID, seq int64 }

type waiter struct {
	key      waitKey
	idx      int // index Start returned, 0 until known
	term     int // term Start returned
	deadline time.Time
	ch       chan Response
}

// Server is one replica: a Raft node plus the map it drives.
//
// Two locks, never held together and never held across a call into Raft.
// mu guards the state machine and is taken only by the apply loop and Size.
// wmu guards the waiter tables and is taken briefly by Execute and once per
// apply batch. An earlier version held one lock across rf.Start and took it
// again for every applied entry, so with many clients the apply loop queued
// behind every Start and throughput fell as clients were added.
type Server struct {
	rf        *raft.Raft
	applyCh   chan raft.ApplyMsg
	snapEvery int
	timeout   time.Duration
	done      chan struct{}
	killOnce  sync.Once

	mu       sync.Mutex
	data     map[string]string
	sessions map[int64]session
	lastIdx  int
	lastSnap int

	wmu     sync.Mutex
	waiters map[waitKey]*waiter
	byIdx   map[int]*waiter
	killed  bool
}

// NewServer starts a replica. snapEvery is how many applied entries pass
// between snapshots; 0 turns snapshots off.
func NewServer(cfg raft.Config, tr raft.Transport, store raft.Storage, snapEvery int) *Server {
	applyCh := make(chan raft.ApplyMsg, 128)
	s := &Server{
		applyCh:   applyCh,
		snapEvery: snapEvery,
		timeout:   1500 * time.Millisecond,
		done:      make(chan struct{}),
		data:      map[string]string{},
		sessions:  map[int64]session{},
		waiters:   map[waitKey]*waiter{},
		byIdx:     map[int]*waiter{},
	}
	s.rf = raft.New(cfg, tr, store, applyCh)
	if snap := s.rf.ReadSnapshot(); len(snap) > 0 {
		s.restore(snap)
	}
	go s.applyLoop()
	go s.watchdog()
	return s
}

// Raft exposes the consensus module, for tests and metrics.
func (s *Server) Raft() *raft.Raft { return s.rf }

// Kill stops the replica. Its storage is left alone.
func (s *Server) Kill() {
	s.rf.Kill()
	s.killOnce.Do(func() { close(s.done) })
}

// Handle serves incoming RPCs for both layers, in simnet.Handler shape.
func (s *Server) Handle(method string, args any) (any, bool) {
	if strings.HasPrefix(method, "KV.") {
		if req, ok := args.(*Request); ok && method == "KV.Execute" {
			return s.Execute(req), true
		}
		return nil, false
	}
	return s.rf.Handle(method, args)
}

// answer hands r to w and forgets w. wmu is held.
func (s *Server) answer(w *waiter, r Response) {
	if s.waiters[w.key] == w {
		delete(s.waiters, w.key)
	}
	if w.idx != 0 && s.byIdx[w.idx] == w {
		delete(s.byIdx, w.idx)
	}
	w.ch <- r
}

// Execute runs one request through the log and waits for it to be applied.
// The caller waits on its own channel only. Leadership loss, timeouts and
// shutdown are noticed by the watchdog, which answers the waiter; an earlier
// version had every request select on a shared shutdown channel plus its own
// timer and ticker, and the runtime lock on that shared channel was the top
// contention point with 32 clients.
func (s *Server) Execute(req *Request) *Response {
	cmd := encodeRequest(req)
	w := &waiter{key: waitKey{req.ClientID, req.Seq}, ch: make(chan Response, 1), deadline: time.Now().Add(s.timeout)}
	// Register before Start, so the apply loop cannot finish the entry
	// before anyone is listening.
	s.wmu.Lock()
	if s.killed {
		s.wmu.Unlock()
		return &Response{Err: ErrWrongLeader}
	}
	if old := s.waiters[w.key]; old != nil {
		s.answer(old, Response{Err: ErrWrongLeader}) // superseded by this retry
	}
	s.waiters[w.key] = w
	s.wmu.Unlock()

	idx, term, ok := s.rf.Start(cmd)
	if !ok {
		s.dropWaiter(w)
		return &Response{Err: ErrWrongLeader}
	}
	s.wmu.Lock()
	if s.waiters[w.key] == w { // not answered yet
		w.idx, w.term = idx, term
		if old := s.byIdx[idx]; old != nil {
			// A second Start returned the same index, so the first entry
			// there was cut from the log by a new leader.
			s.answer(old, Response{Err: ErrWrongLeader})
		}
		s.byIdx[idx] = w
	}
	s.wmu.Unlock()

	r := <-w.ch
	return &r
}

// watchdog fails waiters whose leader lost its term, waiters past their
// deadline, and every waiter once the server is killed.
func (s *Server) watchdog() {
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-s.done:
			s.wmu.Lock()
			s.killed = true
			for _, w := range s.waiters {
				s.answer(w, Response{Err: ErrWrongLeader})
			}
			for _, w := range s.byIdx {
				s.answer(w, Response{Err: ErrWrongLeader})
			}
			s.wmu.Unlock()
			return
		case now := <-tick.C:
			term, leader := s.rf.State()
			s.wmu.Lock()
			for _, w := range s.waiters {
				switch {
				case w.idx != 0 && (!leader || term != w.term):
					s.answer(w, Response{Err: ErrWrongLeader})
				case now.After(w.deadline):
					s.answer(w, Response{Err: ErrTimeout})
				}
			}
			s.wmu.Unlock()
		}
	}
}

func (s *Server) dropWaiter(w *waiter) {
	s.wmu.Lock()
	if s.waiters[w.key] == w {
		delete(s.waiters, w.key)
	}
	if w.idx != 0 && s.byIdx[w.idx] == w {
		delete(s.byIdx, w.idx)
	}
	s.wmu.Unlock()
}

// applied is the outcome of one log entry, handed to waiters after the state
// machine lock is released.
type applied struct {
	idx      int
	key      waitKey
	resp     Response
	snapshot bool // idx is a snapshot's last index
	noop     bool
}

const maxApplyBatch = 256

func (s *Server) applyLoop() {
	batch := make([]raft.ApplyMsg, 0, maxApplyBatch)
	out := make([]applied, 0, maxApplyBatch)
	for {
		select {
		case <-s.done:
			return
		case m := <-s.applyCh:
			batch = append(batch[:0], m)
		drain:
			for len(batch) < maxApplyBatch {
				select {
				case m := <-s.applyCh:
					batch = append(batch, m)
				default:
					break drain
				}
			}
			out = s.applyBatch(batch, out[:0])
		}
	}
}

// applyBatch runs a run of apply messages under one hold of mu, then answers
// the waiters under one hold of wmu.
func (s *Server) applyBatch(batch []raft.ApplyMsg, out []applied) []applied {
	type snapAt struct {
		idx  int
		data []byte
	}
	var snaps []snapAt
	s.mu.Lock()
	for _, m := range batch {
		if m.SnapshotValid {
			s.restore(m.Snapshot)
			s.lastIdx, s.lastSnap = m.SnapshotIndex, m.SnapshotIndex
			out = append(out, applied{idx: m.SnapshotIndex, snapshot: true})
			continue
		}
		if m.Index <= s.lastIdx {
			continue
		}
		s.lastIdx = m.Index
		if len(m.Command) > 0 {
			req := decodeRequest(m.Command)
			out = append(out, applied{idx: m.Index, key: waitKey{req.ClientID, req.Seq}, resp: s.apply(req)})
		} else {
			out = append(out, applied{idx: m.Index, noop: true})
		}
		if s.snapEvery > 0 && s.lastIdx-s.lastSnap >= s.snapEvery {
			snaps = append(snaps, snapAt{s.lastIdx, s.encodeState()})
			s.lastSnap = s.lastIdx
		}
	}
	s.mu.Unlock()

	s.wmu.Lock()
	for _, a := range out {
		switch {
		case a.snapshot:
			// Entries inside the snapshot were never seen one by one.
			for idx, w := range s.byIdx {
				if idx <= a.idx {
					s.answer(w, Response{Err: ErrWrongLeader})
				}
			}
		case a.noop:
			if w := s.byIdx[a.idx]; w != nil {
				s.answer(w, Response{Err: ErrWrongLeader})
			}
		default:
			if w := s.byIdx[a.idx]; w != nil && w.key != a.key {
				s.answer(w, Response{Err: ErrWrongLeader}) // another leader's entry took this slot
			}
			if w := s.waiters[a.key]; w != nil {
				s.answer(w, a.resp)
			}
		}
	}
	s.wmu.Unlock()

	// Only the newest snapshot of the batch matters.
	if n := len(snaps); n > 0 {
		s.rf.Snapshot(snaps[n-1].idx, snaps[n-1].data)
	}
	return out
}

// apply runs one committed request. mu is held.
func (s *Server) apply(r *Request) Response {
	if r.Kind == OpGet {
		v, ok := s.data[r.Key]
		return Response{Value: v, OK: ok}
	}
	if sess, seen := s.sessions[r.ClientID]; seen && r.Seq <= sess.Seq {
		if r.Seq == sess.Seq {
			return sess.Resp
		}
		return Response{OK: true} // an old duplicate nobody is waiting for
	}
	var resp Response
	switch r.Kind {
	case OpPut:
		s.data[r.Key] = r.Value
		resp.OK = true
	case OpAppend:
		s.data[r.Key] += r.Value
		resp.OK = true
	case OpCAS:
		cur := s.data[r.Key]
		if cur == r.Expect {
			s.data[r.Key] = r.Value
			resp.OK = true
		} else {
			resp.Value = cur
		}
	}
	s.sessions[r.ClientID] = session{Seq: r.Seq, Resp: resp}
	return resp
}

type state struct {
	Data     map[string]string
	Sessions map[int64]session
}

func (s *Server) encodeState() []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(state{s.data, s.sessions}); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (s *Server) restore(b []byte) {
	var st state
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&st); err != nil {
		panic(err)
	}
	if st.Data == nil {
		st.Data = map[string]string{}
	}
	if st.Sessions == nil {
		st.Sessions = map[int64]session{}
	}
	s.data, s.sessions = st.Data, st.Sessions
}

// Size returns how many keys the replica holds.
func (s *Server) Size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.data)
}

// ---- wire format for log entries ----

func appendStr(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func encodeRequest(r *Request) []byte {
	b := make([]byte, 0, 32+len(r.Key)+len(r.Value)+len(r.Expect))
	b = append(b, r.Kind)
	b = binary.AppendVarint(b, r.ClientID)
	b = binary.AppendVarint(b, r.Seq)
	b = appendStr(b, r.Key)
	b = appendStr(b, r.Value)
	return appendStr(b, r.Expect)
}

func decodeRequest(b []byte) *Request {
	r := &Request{Kind: b[0]}
	b = b[1:]
	var n int
	r.ClientID, n = binary.Varint(b)
	b = b[n:]
	r.Seq, n = binary.Varint(b)
	b = b[n:]
	str := func() string {
		l, n := binary.Uvarint(b)
		s := string(b[n : n+int(l)])
		b = b[n+int(l):]
		return s
	}
	r.Key, r.Value, r.Expect = str(), str(), str()
	return r
}
