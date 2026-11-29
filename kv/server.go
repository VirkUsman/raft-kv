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

type waiter struct {
	clientID, seq int64
	ch            chan Response
}

// Server is one replica: a Raft node plus the map it drives.
type Server struct {
	rf        *raft.Raft
	applyCh   chan raft.ApplyMsg
	snapEvery int
	timeout   time.Duration
	done      chan struct{}

	mu       sync.Mutex
	data     map[string]string
	sessions map[int64]session
	waiters  map[int]*waiter
	lastIdx  int
	lastSnap int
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
		waiters:   map[int]*waiter{},
	}
	s.rf = raft.New(cfg, tr, store, applyCh)
	if snap := s.rf.ReadSnapshot(); len(snap) > 0 {
		s.restore(snap)
	}
	go s.applyLoop()
	return s
}

// Raft exposes the consensus module, for tests and metrics.
func (s *Server) Raft() *raft.Raft { return s.rf }

// Kill stops the replica. Its storage is left alone.
func (s *Server) Kill() {
	s.rf.Kill()
	s.mu.Lock()
	select {
	case <-s.done:
	default:
		close(s.done)
	}
	s.mu.Unlock()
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

// Execute runs one request through the log and waits for it to be applied.
func (s *Server) Execute(req *Request) *Response {
	cmd := encodeRequest(req)
	// Hold mu across Start so the apply loop cannot finish this index
	// before the waiter exists.
	s.mu.Lock()
	idx, term, ok := s.rf.Start(cmd)
	if !ok {
		s.mu.Unlock()
		return &Response{Err: ErrWrongLeader}
	}
	if old := s.waiters[idx]; old != nil {
		old.ch <- Response{Err: ErrWrongLeader}
	}
	w := &waiter{clientID: req.ClientID, seq: req.Seq, ch: make(chan Response, 1)}
	s.waiters[idx] = w
	s.mu.Unlock()

	timeout := time.NewTimer(s.timeout)
	defer timeout.Stop()
	poll := time.NewTicker(20 * time.Millisecond)
	defer poll.Stop()
	for {
		select {
		case r := <-w.ch:
			return &r
		case <-poll.C:
			if t, leader := s.rf.State(); !leader || t != term {
				s.dropWaiter(idx, w)
				return &Response{Err: ErrWrongLeader}
			}
		case <-timeout.C:
			s.dropWaiter(idx, w)
			return &Response{Err: ErrTimeout}
		case <-s.done:
			return &Response{Err: ErrWrongLeader}
		}
	}
}

func (s *Server) dropWaiter(idx int, w *waiter) {
	s.mu.Lock()
	if s.waiters[idx] == w {
		delete(s.waiters, idx)
	}
	s.mu.Unlock()
}

func (s *Server) applyLoop() {
	for {
		select {
		case <-s.done:
			return
		case m := <-s.applyCh:
			if m.SnapshotValid {
				s.mu.Lock()
				s.restore(m.Snapshot)
				s.lastIdx, s.lastSnap = m.SnapshotIndex, m.SnapshotIndex
				// Entries inside the snapshot were never seen one by one.
				for idx, w := range s.waiters {
					if idx <= m.SnapshotIndex {
						w.ch <- Response{Err: ErrWrongLeader}
						delete(s.waiters, idx)
					}
				}
				s.mu.Unlock()
				continue
			}
			s.applyEntry(m)
		}
	}
}

func (s *Server) applyEntry(m raft.ApplyMsg) {
	s.mu.Lock()
	if m.Index <= s.lastIdx {
		s.mu.Unlock()
		return
	}
	s.lastIdx = m.Index
	if len(m.Command) > 0 {
		req := decodeRequest(m.Command)
		resp := s.apply(req)
		if w := s.waiters[m.Index]; w != nil {
			delete(s.waiters, m.Index)
			if w.clientID == req.ClientID && w.seq == req.Seq {
				w.ch <- resp
			} else {
				w.ch <- Response{Err: ErrWrongLeader} // another leader's entry took this slot
			}
		}
	} else if w := s.waiters[m.Index]; w != nil {
		delete(s.waiters, m.Index)
		w.ch <- Response{Err: ErrWrongLeader}
	}
	var snap []byte
	if s.snapEvery > 0 && s.lastIdx-s.lastSnap >= s.snapEvery {
		snap = s.encodeState()
		s.lastSnap = s.lastIdx
	}
	s.mu.Unlock()
	if snap != nil {
		s.rf.Snapshot(m.Index, snap)
	}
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
