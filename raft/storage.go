package raft

import "sync"

// Persisted is everything a node must keep across a crash.
type Persisted struct {
	Term      int
	VotedFor  int // -1 when the node has not voted in Term
	SnapIndex int
	SnapTerm  int
	Snapshot  []byte
	Log       []Entry // entries after SnapIndex
}

// Storage is the durable side of a node. Methods must be durable when they
// return, because Raft answers RPCs right after calling them. They panic or
// stop the process on failure rather than return errors: a node that cannot
// write its vote must not keep voting.
type Storage interface {
	Load() Persisted
	SaveHardState(term, votedFor int)
	// Append drops every stored entry with Index >= from, then adds entries.
	Append(from int, entries []Entry)
	// SaveSnapshot replaces the snapshot and keeps only tail as the log.
	SaveSnapshot(index, term int, data []byte, tail []Entry)
}

// MemStorage keeps everything in memory. A test keeps the value around when
// it "crashes" a node and hands it to the restarted one.
type MemStorage struct {
	mu sync.Mutex
	p  Persisted
}

// NewMemStorage returns an empty store.
func NewMemStorage() *MemStorage { return &MemStorage{p: Persisted{VotedFor: -1}} }

func (m *MemStorage) Load() Persisted {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.p
	p.Log = append([]Entry(nil), m.p.Log...)
	return p
}

func (m *MemStorage) SaveHardState(term, votedFor int) {
	m.mu.Lock()
	m.p.Term, m.p.VotedFor = term, votedFor
	m.mu.Unlock()
}

func (m *MemStorage) Append(from int, entries []Entry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	i := from - (m.p.SnapIndex + 1)
	if i < 0 || i > len(m.p.Log) {
		panic("raft: MemStorage.Append out of range")
	}
	m.p.Log = append(m.p.Log[:i], entries...)
}

func (m *MemStorage) SaveSnapshot(index, term int, data []byte, tail []Entry) {
	m.mu.Lock()
	m.p.SnapIndex, m.p.SnapTerm, m.p.Snapshot = index, term, data
	m.p.Log = append([]Entry(nil), tail...)
	m.mu.Unlock()
}
