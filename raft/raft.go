package raft

import (
	"math/rand"
	"sync"
	"time"
)

// Raft is one node. All state is guarded by mu. Network calls and sends to
// the apply channel happen with mu released.
type Raft struct {
	mu        sync.Mutex
	applyCond *sync.Cond

	cfg     Config
	id      int
	tr      Transport
	store   Storage
	applyCh chan<- ApplyMsg
	rng     *rand.Rand

	state       Role
	currentTerm int
	votedFor    int
	leaderID    int

	// log[0] is a placeholder carrying the snapshot's last index and term.
	log      []Entry
	snapshot []byte

	commitIndex int
	lastApplied int

	nextIndex  []int
	matchIndex []int
	inflight   []bool // a replicator goroutine owns this peer
	pending    []bool // more work arrived while it was busy

	electionDeadline time.Time
	lastBroadcast    time.Time
	pendingSnap      *ApplyMsg

	dead bool
	done chan struct{}
}

// New starts a node from whatever store holds, so passing the store of a
// crashed node restarts it. Committed entries come out on applyCh in order.
// If store holds a snapshot it is not re-sent: read it with ReadSnapshot.
func New(cfg Config, tr Transport, store Storage, applyCh chan<- ApplyMsg) *Raft {
	cfg.setDefaults()
	p := store.Load()
	rf := &Raft{
		cfg: cfg, id: cfg.ID, tr: tr, store: store, applyCh: applyCh,
		rng:         rand.New(rand.NewSource(cfg.Seed + int64(cfg.ID)*7919 + time.Now().UnixNano())),
		currentTerm: p.Term,
		votedFor:    p.VotedFor,
		leaderID:    -1,
		snapshot:    p.Snapshot,
		commitIndex: p.SnapIndex,
		lastApplied: p.SnapIndex,
		nextIndex:   make([]int, cfg.N),
		matchIndex:  make([]int, cfg.N),
		inflight:    make([]bool, cfg.N),
		pending:     make([]bool, cfg.N),
		done:        make(chan struct{}),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.log = append([]Entry{{Index: p.SnapIndex, Term: p.SnapTerm}}, p.Log...)
	rf.resetElectionTimer()
	go rf.ticker()
	go rf.applier()
	return rf
}

// Kill stops the node's goroutines. Its storage stays intact.
func (rf *Raft) Kill() {
	rf.mu.Lock()
	if !rf.dead {
		rf.dead = true
		close(rf.done)
		rf.applyCond.Broadcast()
	}
	rf.mu.Unlock()
}

// State reports the node's term and whether it believes it is the leader.
func (rf *Raft) State() (term int, leader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader && !rf.dead
}

// Role returns the node's current role.
func (rf *Raft) Role() Role {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.state
}

// LogSize is the number of entries held after the snapshot.
func (rf *Raft) LogSize() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return len(rf.log) - 1
}

// CommitIndex returns the highest index known committed.
func (rf *Raft) CommitIndex() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.commitIndex
}

// ReadSnapshot returns the latest snapshot this node holds, or nil.
func (rf *Raft) ReadSnapshot() []byte {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.snapshot
}

// Start proposes a command. It returns at once; the command is committed
// only if the node is still leader when a majority has it. A false third
// value means this node is not the leader.
func (rf *Raft) Start(cmd []byte) (index, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead || rf.state != Leader {
		return 0, 0, false
	}
	index = rf.appendLocal(cmd)
	rf.advanceCommit() // a one-node cluster commits on its own
	rf.broadcast()
	return index, rf.currentTerm, true
}

// Snapshot tells the node the state machine has captured everything up to
// index in data, so the log before it can be dropped.
func (rf *Raft) Snapshot(index int, data []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	base := rf.log[0].Index
	if rf.dead || index <= base || index > rf.commitIndex {
		return
	}
	term := rf.log[index-base].Term
	tail := append([]Entry(nil), rf.log[index-base+1:]...)
	rf.store.SaveSnapshot(index, term, data, tail)
	rf.log = append([]Entry{{Index: index, Term: term}}, tail...)
	rf.snapshot = data
}

// ---- log helpers (mu held) ----

func (rf *Raft) lastIndex() int { return rf.log[0].Index + len(rf.log) - 1 }
func (rf *Raft) lastTerm() int  { return rf.log[len(rf.log)-1].Term }

// termAt requires snapshotIndex <= i <= lastIndex.
func (rf *Raft) termAt(i int) int { return rf.log[i-rf.log[0].Index].Term }

func (rf *Raft) appendLocal(cmd []byte) int {
	e := Entry{Index: rf.lastIndex() + 1, Term: rf.currentTerm, Command: cmd}
	rf.log = append(rf.log, e)
	rf.store.Append(e.Index, []Entry{e})
	rf.matchIndex[rf.id] = e.Index
	rf.nextIndex[rf.id] = e.Index + 1
	return e.Index
}

func (rf *Raft) persistHard() { rf.store.SaveHardState(rf.currentTerm, rf.votedFor) }

func (rf *Raft) resetElectionTimer() {
	span := int64(rf.cfg.ElectionTimeoutMax - rf.cfg.ElectionTimeoutMin)
	d := rf.cfg.ElectionTimeoutMin
	if span > 0 {
		d += time.Duration(rf.rng.Int63n(span))
	}
	rf.electionDeadline = time.Now().Add(d)
}

// becomeFollower adopts a term at least as new as the current one.
func (rf *Raft) becomeFollower(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.persistHard()
	}
	rf.state = Follower
}

// ---- timers ----

func (rf *Raft) ticker() {
	tick := rf.cfg.HeartbeatInterval / 4
	if tick > 10*time.Millisecond {
		tick = 10 * time.Millisecond
	}
	for {
		select {
		case <-rf.done:
			return
		case <-time.After(tick):
		}
		rf.mu.Lock()
		now := time.Now()
		if rf.dead {
			rf.mu.Unlock()
			return
		}
		if rf.state == Leader {
			if now.Sub(rf.lastBroadcast) >= rf.cfg.HeartbeatInterval {
				rf.broadcast()
			}
		} else if now.After(rf.electionDeadline) {
			rf.startElection()
		}
		rf.mu.Unlock()
	}
}

// ---- election ----

func (rf *Raft) startElection() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.id
	rf.leaderID = -1
	rf.persistHard()
	rf.resetElectionTimer()
	term := rf.currentTerm
	args := &RequestVoteArgs{
		Term: term, CandidateID: rf.id,
		LastLogIndex: rf.lastIndex(), LastLogTerm: rf.lastTerm(),
	}
	votes := 1
	if votes*2 > rf.cfg.N {
		rf.becomeLeader()
		return
	}
	for p := 0; p < rf.cfg.N; p++ {
		if p == rf.id {
			continue
		}
		go func(p int) {
			r, ok := rf.tr.Call(p, "Raft.RequestVote", args)
			if !ok {
				return
			}
			rep := r.(*RequestVoteReply)
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.dead || rf.state != Candidate || rf.currentTerm != term {
				return
			}
			if rep.Term > rf.currentTerm {
				rf.becomeFollower(rep.Term)
				rf.resetElectionTimer()
				return
			}
			if rep.Granted {
				votes++
				if votes*2 > rf.cfg.N {
					rf.becomeLeader()
				}
			}
		}(p)
	}
}

func (rf *Raft) becomeLeader() {
	rf.state = Leader
	rf.leaderID = rf.id
	for i := range rf.nextIndex {
		rf.nextIndex[i] = rf.lastIndex() + 1
		rf.matchIndex[i] = 0
	}
	// A leader may only count replicas for entries of its own term, so it
	// appends one right away. Committing it commits everything before it.
	rf.appendLocal(nil)
	rf.advanceCommit()
	rf.broadcast()
}

// ---- replication ----

// broadcast wakes a replicator for every peer.
func (rf *Raft) broadcast() {
	rf.lastBroadcast = time.Now()
	for p := 0; p < rf.cfg.N; p++ {
		if p == rf.id {
			continue
		}
		if rf.inflight[p] {
			rf.pending[p] = true
			continue
		}
		rf.inflight[p] = true
		go rf.replicate(p)
	}
}

// replicate drives one follower until it is caught up and nothing new has
// arrived. At most one runs per peer, which keeps batches large under load.
func (rf *Raft) replicate(p int) {
	rf.mu.Lock()
	for {
		if rf.dead || rf.state != Leader {
			rf.inflight[p] = false
			rf.mu.Unlock()
			return
		}
		rf.pending[p] = false
		term := rf.currentTerm
		base := rf.log[0].Index
		next := rf.nextIndex[p]

		if next <= base {
			args := &InstallSnapshotArgs{
				Term: term, LeaderID: rf.id,
				LastIncludedIndex: base, LastIncludedTerm: rf.log[0].Term,
				Data: rf.snapshot,
			}
			rf.mu.Unlock()
			r, ok := rf.tr.Call(p, "Raft.InstallSnapshot", args)
			rf.mu.Lock()
			if !ok || rf.dead || rf.state != Leader || rf.currentTerm != term {
				rf.inflight[p] = false
				rf.mu.Unlock()
				return
			}
			rep := r.(*InstallSnapshotReply)
			if rep.Term > rf.currentTerm {
				rf.becomeFollower(rep.Term)
				rf.resetElectionTimer()
				continue
			}
			if args.LastIncludedIndex > rf.matchIndex[p] {
				rf.matchIndex[p] = args.LastIncludedIndex
			}
			rf.nextIndex[p] = rf.matchIndex[p] + 1
			continue
		}

		prev := next - 1
		last := rf.lastIndex()
		end := last
		if end-prev > rf.cfg.MaxEntriesPerRPC {
			end = prev + rf.cfg.MaxEntriesPerRPC
		}
		var entries []Entry
		if end > prev {
			entries = append(entries, rf.log[prev+1-base:end+1-base]...)
		}
		args := &AppendEntriesArgs{
			Term: term, LeaderID: rf.id,
			PrevLogIndex: prev, PrevLogTerm: rf.termAt(prev),
			Entries: entries, LeaderCommit: rf.commitIndex,
		}
		rf.mu.Unlock()
		r, ok := rf.tr.Call(p, "Raft.AppendEntries", args)
		rf.mu.Lock()
		if !ok || rf.dead || rf.state != Leader || rf.currentTerm != term {
			rf.inflight[p] = false
			rf.mu.Unlock()
			return
		}
		rep := r.(*AppendEntriesReply)
		if rep.Term > rf.currentTerm {
			rf.becomeFollower(rep.Term)
			rf.resetElectionTimer()
			continue
		}
		if rep.Success {
			if m := prev + len(entries); m > rf.matchIndex[p] {
				rf.matchIndex[p] = m
			}
			rf.nextIndex[p] = rf.matchIndex[p] + 1
			rf.advanceCommit()
			if !rf.pending[p] && rf.nextIndex[p] > rf.lastIndex() {
				rf.inflight[p] = false
				rf.mu.Unlock()
				return
			}
			continue
		}
		// Rejected: jump back past the whole conflicting term when we can.
		ni := rep.ConflictIndex
		if rep.ConflictTerm >= 0 {
			for i := rf.lastIndex(); i > base; i-- {
				if rf.termAt(i) == rep.ConflictTerm {
					ni = i + 1
					break
				}
			}
		}
		if ni < 1 {
			ni = 1
		}
		if ni > prev {
			ni = prev
		}
		rf.nextIndex[p] = ni
	}
}

// advanceCommit moves commitIndex to the highest index of the current term
// that a majority holds.
func (rf *Raft) advanceCommit() {
	for n := rf.lastIndex(); n > rf.commitIndex; n-- {
		if rf.termAt(n) != rf.currentTerm {
			break
		}
		count := 0
		for p := 0; p < rf.cfg.N; p++ {
			if rf.matchIndex[p] >= n {
				count++
			}
		}
		if count*2 > rf.cfg.N {
			rf.commitIndex = n
			rf.applyCond.Broadcast()
			break
		}
	}
}

// ---- applier ----

func (rf *Raft) deliver(m ApplyMsg) bool {
	select {
	case rf.applyCh <- m:
		return true
	case <-rf.done:
		return false
	}
}

func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for {
		for !rf.dead && rf.pendingSnap == nil && rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}
		if rf.dead {
			return
		}
		if m := rf.pendingSnap; m != nil {
			rf.pendingSnap = nil
			rf.lastApplied = m.SnapshotIndex
			rf.mu.Unlock()
			ok := rf.deliver(*m)
			rf.mu.Lock()
			if !ok {
				return
			}
			continue
		}
		base := rf.log[0].Index
		lo, hi := rf.lastApplied+1, rf.commitIndex
		if lo <= base {
			lo = base + 1
		}
		msgs := make([]ApplyMsg, 0, hi-lo+1)
		for i := lo; i <= hi; i++ {
			e := rf.log[i-base]
			msgs = append(msgs, ApplyMsg{CommandValid: true, Command: e.Command, Index: e.Index, Term: e.Term})
		}
		rf.mu.Unlock()
		for _, m := range msgs {
			if !rf.deliver(m) {
				rf.mu.Lock()
				return
			}
		}
		rf.mu.Lock()
		if rf.lastApplied < hi {
			rf.lastApplied = hi
		}
	}
}

// ---- RPC handlers ----

// Handle serves an incoming RPC. It has the shape simnet.Handler expects.
func (rf *Raft) Handle(method string, args any) (any, bool) {
	switch method {
	case "Raft.RequestVote":
		return rf.requestVote(args.(*RequestVoteArgs))
	case "Raft.AppendEntries":
		return rf.appendEntries(args.(*AppendEntriesArgs))
	case "Raft.InstallSnapshot":
		return rf.installSnapshot(args.(*InstallSnapshotArgs))
	}
	return nil, false
}

func (rf *Raft) requestVote(a *RequestVoteArgs) (any, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead {
		return nil, false
	}
	if a.Term < rf.currentTerm {
		return &RequestVoteReply{Term: rf.currentTerm}, true
	}
	if a.Term > rf.currentTerm {
		rf.becomeFollower(a.Term)
	}
	upToDate := a.LastLogTerm > rf.lastTerm() ||
		(a.LastLogTerm == rf.lastTerm() && a.LastLogIndex >= rf.lastIndex())
	granted := false
	if upToDate && (rf.votedFor == -1 || rf.votedFor == a.CandidateID) {
		rf.votedFor = a.CandidateID
		rf.persistHard()
		rf.resetElectionTimer()
		granted = true
	}
	return &RequestVoteReply{Term: rf.currentTerm, Granted: granted}, true
}

func (rf *Raft) appendEntries(a *AppendEntriesArgs) (any, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead {
		return nil, false
	}
	if a.Term < rf.currentTerm {
		return &AppendEntriesReply{Term: rf.currentTerm}, true
	}
	rf.becomeFollower(a.Term)
	rf.leaderID = a.LeaderID
	rf.resetElectionTimer()

	base := rf.log[0].Index
	prev, prevTerm, entries := a.PrevLogIndex, a.PrevLogTerm, a.Entries
	if prev < base {
		// The leader is behind our snapshot. Everything up to base is
		// committed, so skip the part of the batch we already cover.
		skip := base - prev
		if skip >= len(entries) {
			entries = nil
		} else {
			entries = entries[skip:]
		}
		prev, prevTerm = base, rf.log[0].Term
	}
	if prev > rf.lastIndex() {
		return &AppendEntriesReply{Term: rf.currentTerm, ConflictIndex: rf.lastIndex() + 1, ConflictTerm: -1}, true
	}
	if rf.termAt(prev) != prevTerm {
		ct := rf.termAt(prev)
		ci := prev
		for ci-1 > base && rf.termAt(ci-1) == ct {
			ci--
		}
		return &AppendEntriesReply{Term: rf.currentTerm, ConflictIndex: ci, ConflictTerm: ct}, true
	}

	for i, e := range entries {
		if e.Index <= rf.lastIndex() {
			if rf.termAt(e.Index) == e.Term {
				continue
			}
			// Conflict: this entry and everything after it is replaced.
			rf.log = append(rf.log[:e.Index-base], entries[i:]...)
			rf.store.Append(e.Index, entries[i:])
			break
		}
		rf.log = append(rf.log, entries[i:]...)
		rf.store.Append(e.Index, entries[i:])
		break
	}

	if a.LeaderCommit > rf.commitIndex {
		c := a.LeaderCommit
		if lastNew := prev + len(entries); c > lastNew {
			c = lastNew
		}
		if c > rf.commitIndex {
			rf.commitIndex = c
			rf.applyCond.Broadcast()
		}
	}
	return &AppendEntriesReply{Term: rf.currentTerm, Success: true}, true
}

func (rf *Raft) installSnapshot(a *InstallSnapshotArgs) (any, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead {
		return nil, false
	}
	if a.Term < rf.currentTerm {
		return &InstallSnapshotReply{Term: rf.currentTerm}, true
	}
	rf.becomeFollower(a.Term)
	rf.leaderID = a.LeaderID
	rf.resetElectionTimer()

	idx := a.LastIncludedIndex
	if idx <= rf.commitIndex {
		return &InstallSnapshotReply{Term: rf.currentTerm}, true
	}
	base := rf.log[0].Index
	var tail []Entry
	if idx <= rf.lastIndex() && rf.termAt(idx) == a.LastIncludedTerm {
		tail = append(tail, rf.log[idx-base+1:]...)
	}
	rf.store.SaveSnapshot(idx, a.LastIncludedTerm, a.Data, tail)
	rf.log = append([]Entry{{Index: idx, Term: a.LastIncludedTerm}}, tail...)
	rf.snapshot = a.Data
	rf.commitIndex = idx
	rf.pendingSnap = &ApplyMsg{
		SnapshotValid: true, Snapshot: a.Data,
		SnapshotIndex: idx, SnapshotTerm: a.LastIncludedTerm,
	}
	rf.applyCond.Broadcast()
	return &InstallSnapshotReply{Term: rf.currentTerm}, true
}
