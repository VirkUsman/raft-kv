// Package raft is a single-group Raft consensus module: leader election, log
// replication, persistence, and snapshots with log compaction. It does not
// implement membership change.
package raft

import "time"

// Entry is one slot of the replicated log. A nil Command is the no-op a new
// leader appends to learn which earlier entries are committed.
type Entry struct {
	Index   int
	Term    int
	Command []byte
}

// ApplyMsg is what the module hands to the state machine, in log order.
// Exactly one of CommandValid and SnapshotValid is set.
type ApplyMsg struct {
	CommandValid bool
	Command      []byte
	Index        int
	Term         int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex int
	SnapshotTerm  int
}

// Transport sends one request to a peer and waits for its reply. ok is false
// when the message was lost or the peer is unreachable.
type Transport interface {
	Call(to int, method string, args any) (reply any, ok bool)
}

// Role of a node in the current term.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "follower"
}

// Config sets node identity and timing. Zero values get defaults.
type Config struct {
	ID   int // this node, 0..N-1
	N    int // cluster size
	Seed int64
	// HeartbeatInterval is how often a leader contacts each follower.
	HeartbeatInterval time.Duration
	// The election timeout is drawn uniformly from [Min, Max).
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	// MaxEntriesPerRPC caps one AppendEntries batch.
	MaxEntriesPerRPC int
}

func (c *Config) setDefaults() {
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 40 * time.Millisecond
	}
	if c.ElectionTimeoutMin == 0 {
		c.ElectionTimeoutMin = 250 * time.Millisecond
	}
	if c.ElectionTimeoutMax == 0 {
		c.ElectionTimeoutMax = 500 * time.Millisecond
	}
	if c.MaxEntriesPerRPC == 0 {
		c.MaxEntriesPerRPC = 256
	}
}

// RPC payloads.

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term    int
	Granted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []Entry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
	// On failure, where the leader should retry from. ConflictTerm is -1
	// when the follower's log is simply too short.
	ConflictIndex int
	ConflictTerm  int
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}
