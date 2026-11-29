package raft_test

import (
	"sync"
	"testing"
	"time"

	"github.com/VirkUsman/raft-kv/raft"
)

// scriptedPeers stands in for the two other nodes of a three-node cluster.
// It grants every vote for a newer term, keeps a log length per peer, and
// drops any AppendEntries that would take a peer past allowUpTo.
type scriptedPeers struct {
	mu        sync.Mutex
	term      map[int]int
	last      map[int]int
	allowUpTo int
}

func (s *scriptedPeers) Call(to int, method string, args any) (any, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch a := args.(type) {
	case *raft.RequestVoteArgs:
		if a.Term <= s.term[to] {
			return &raft.RequestVoteReply{Term: s.term[to]}, true
		}
		s.term[to] = a.Term
		return &raft.RequestVoteReply{Term: a.Term, Granted: true}, true
	case *raft.AppendEntriesArgs:
		if a.Term < s.term[to] {
			return &raft.AppendEntriesReply{Term: s.term[to]}, true
		}
		s.term[to] = a.Term
		if a.PrevLogIndex > s.last[to] {
			return &raft.AppendEntriesReply{Term: a.Term, ConflictIndex: s.last[to] + 1, ConflictTerm: -1}, true
		}
		end := a.PrevLogIndex + len(a.Entries)
		if end > s.allowUpTo {
			return nil, false
		}
		if end > s.last[to] {
			s.last[to] = end
		}
		return &raft.AppendEntriesReply{Term: a.Term, Success: true}, true
	}
	return nil, false
}

func (s *scriptedPeers) allow(n int) {
	s.mu.Lock()
	s.allowUpTo = n
	s.mu.Unlock()
}

// TestFigure8OldTermEntryNotCommittedByCount is the situation in Figure 8 of
// the Raft paper. The node restarts in term 3 holding an entry from term 2
// that no majority has. It wins term 4 and copies that entry to one peer, so
// two of three nodes now hold it. Counting replicas is not enough to commit
// an entry from an earlier term: a later leader without it could still win
// and overwrite it. Only once the term 4 no-op reaches a majority may index 2
// commit, and then it commits along with it.
func TestFigure8OldTermEntryNotCommittedByCount(t *testing.T) {
	store := raft.NewMemStorage()
	store.SaveHardState(3, -1)
	store.Append(1, []raft.Entry{
		{Index: 1, Term: 1, Command: []byte("a")},
		{Index: 2, Term: 2, Command: []byte("b")},
	})
	peers := &scriptedPeers{term: map[int]int{}, last: map[int]int{1: 1, 2: 1}, allowUpTo: 2}
	applyCh := make(chan raft.ApplyMsg, 16)
	rf := raft.New(raft.Config{
		ID: 0, N: 3, MaxEntriesPerRPC: 1,
		HeartbeatInterval:  5 * time.Millisecond,
		ElectionTimeoutMin: 20 * time.Millisecond, ElectionTimeoutMax: 30 * time.Millisecond,
	}, peers, store, applyCh)
	defer rf.Kill()

	deadline := time.Now().Add(2 * time.Second)
	for {
		if term, leader := rf.State(); leader && term == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("node never became leader of term 4")
		}
		time.Sleep(time.Millisecond)
	}
	// Wait until both peers hold index 2, the term 2 entry.
	for {
		peers.mu.Lock()
		done := peers.last[1] >= 2 && peers.last[2] >= 2
		peers.mu.Unlock()
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("index 2 never reached the peers")
		}
		time.Sleep(time.Millisecond)
	}
	// Many heartbeats later index 2 is on all three nodes and still must not
	// be committed.
	time.Sleep(150 * time.Millisecond)
	if ci := rf.CommitIndex(); ci != 0 {
		t.Fatalf("commitIndex = %d with only a term 2 entry replicated; a term 4 leader must not commit it by counting", ci)
	}
	select {
	case m := <-applyCh:
		t.Fatalf("applied %+v before any term 4 entry was replicated", m)
	default:
	}

	peers.allow(3)
	for want := 1; want <= 3; want++ {
		select {
		case m := <-applyCh:
			if !m.CommandValid || m.Index != want {
				t.Fatalf("apply %d: got %+v", want, m)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("index %d never applied after the no-op was allowed through", want)
		}
	}
}
