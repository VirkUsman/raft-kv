package raft

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// FileStorage keeps state in one append-only log file. Every record is
// length-prefixed, and a torn record at the end is dropped on load, so a
// crash in the middle of a write loses at most that one write. Taking a
// snapshot rewrites the file through a temp file and a rename.
type FileStorage struct {
	dir  string
	f    *os.File
	sync bool
	p    Persisted // mirror of what is on disk, used for compaction
}

const (
	recHard     = 1
	recAppend   = 2
	recSnapshot = 3
)

// OpenFileStorage opens or creates the store in dir. With sync set, every
// write is flushed to disk before it returns.
func OpenFileStorage(dir string, sync bool) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	fs := &FileStorage{dir: dir, sync: sync, p: Persisted{VotedFor: -1}}
	path := filepath.Join(dir, "raft.wal")
	good, err := fs.replay(path)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := f.Truncate(good); err != nil {
		return nil, err
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		return nil, err
	}
	fs.f = f
	return fs, nil
}

// Close closes the file.
func (fs *FileStorage) Close() error { return fs.f.Close() }

func putInt(b []byte, v int) []byte { return binary.AppendVarint(b, int64(v)) }

func putEntries(b []byte, es []Entry) []byte {
	b = putInt(b, len(es))
	for _, e := range es {
		b = putInt(b, e.Index)
		b = putInt(b, e.Term)
		if e.Command == nil {
			b = putInt(b, -1)
			continue
		}
		b = putInt(b, len(e.Command))
		b = append(b, e.Command...)
	}
	return b
}

type reader struct {
	b   []byte
	err error
}

func (r *reader) int() int {
	v, n := binary.Varint(r.b)
	if n <= 0 {
		r.err = io.ErrUnexpectedEOF
		return 0
	}
	r.b = r.b[n:]
	return int(v)
}

func (r *reader) bytes(n int) []byte {
	if n < 0 || n > len(r.b) {
		r.err = io.ErrUnexpectedEOF
		return nil
	}
	out := append([]byte(nil), r.b[:n]...)
	r.b = r.b[n:]
	return out
}

func (r *reader) entries() []Entry {
	n := r.int()
	if r.err != nil || n < 0 || n > len(r.b) {
		r.err = io.ErrUnexpectedEOF
		return nil
	}
	out := make([]Entry, 0, n)
	for i := 0; i < n && r.err == nil; i++ {
		e := Entry{Index: r.int(), Term: r.int()}
		if l := r.int(); l >= 0 {
			e.Command = r.bytes(l)
			if e.Command == nil {
				e.Command = []byte{}
			}
		}
		out = append(out, e)
	}
	return out
}

func (fs *FileStorage) apply(typ byte, payload []byte) error {
	r := &reader{b: payload}
	switch typ {
	case recHard:
		t, v := r.int(), r.int()
		if r.err == nil {
			fs.p.Term, fs.p.VotedFor = t, v
		}
	case recAppend:
		from := r.int()
		es := r.entries()
		i := from - (fs.p.SnapIndex + 1)
		if r.err == nil && i >= 0 && i <= len(fs.p.Log) {
			fs.p.Log = append(fs.p.Log[:i], es...)
		} else if r.err == nil {
			return fmt.Errorf("append out of range")
		}
	case recSnapshot:
		idx, term, dl := r.int(), r.int(), r.int()
		data := r.bytes(dl)
		tail := r.entries()
		if r.err == nil {
			fs.p.SnapIndex, fs.p.SnapTerm, fs.p.Snapshot, fs.p.Log = idx, term, data, tail
		}
	default:
		return fmt.Errorf("unknown record %d", typ)
	}
	return r.err
}

// replay reads path into fs.p and returns the length of the valid prefix.
func (fs *FileStorage) replay(path string) (int64, error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()
	br := bufio.NewReader(f)
	var good int64
	for {
		typ, err := br.ReadByte()
		if err != nil {
			return good, nil
		}
		n, err := binary.ReadUvarint(br)
		if err != nil || n > 1<<30 {
			return good, nil
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(br, payload); err != nil {
			return good, nil // torn tail
		}
		if err := fs.apply(typ, payload); err != nil {
			return good, nil
		}
		good += 1 + int64(uvarintLen(n)) + int64(n)
	}
}

func uvarintLen(v uint64) int {
	var tmp [binary.MaxVarintLen64]byte
	return binary.PutUvarint(tmp[:], v)
}

func frame(typ byte, payload []byte) []byte {
	out := []byte{typ}
	out = binary.AppendUvarint(out, uint64(len(payload)))
	return append(out, payload...)
}

func (fs *FileStorage) write(rec []byte) {
	if _, err := fs.f.Write(rec); err != nil {
		panic(fmt.Sprintf("raft: wal write: %v", err))
	}
	if fs.sync {
		if err := fs.f.Sync(); err != nil {
			panic(fmt.Sprintf("raft: wal sync: %v", err))
		}
	}
}

func (fs *FileStorage) Load() Persisted {
	p := fs.p
	p.Log = append([]Entry(nil), fs.p.Log...)
	return p
}

func (fs *FileStorage) SaveHardState(term, votedFor int) {
	fs.p.Term, fs.p.VotedFor = term, votedFor
	fs.write(frame(recHard, putInt(putInt(nil, term), votedFor)))
}

func (fs *FileStorage) Append(from int, entries []Entry) {
	i := from - (fs.p.SnapIndex + 1)
	if i < 0 || i > len(fs.p.Log) {
		panic("raft: FileStorage.Append out of range")
	}
	fs.p.Log = append(fs.p.Log[:i], entries...)
	fs.write(frame(recAppend, putEntries(putInt(nil, from), entries)))
}

func (fs *FileStorage) SaveSnapshot(index, term int, data []byte, tail []Entry) {
	fs.p.SnapIndex, fs.p.SnapTerm, fs.p.Snapshot = index, term, data
	fs.p.Log = append([]Entry(nil), tail...)

	// Rewrite the whole file: hard state, then the snapshot with its tail.
	tmp := filepath.Join(fs.dir, "raft.wal.tmp")
	f, err := os.Create(tmp)
	if err != nil {
		panic(fmt.Sprintf("raft: wal compact: %v", err))
	}
	snap := putInt(putInt(putInt(nil, index), term), len(data))
	snap = append(snap, data...)
	snap = putEntries(snap, tail)
	buf := append(frame(recHard, putInt(putInt(nil, fs.p.Term), fs.p.VotedFor)), frame(recSnapshot, snap)...)
	if _, err := f.Write(buf); err != nil {
		panic(fmt.Sprintf("raft: wal compact: %v", err))
	}
	if fs.sync {
		if err := f.Sync(); err != nil {
			panic(fmt.Sprintf("raft: wal compact: %v", err))
		}
	}
	f.Close()
	path := filepath.Join(fs.dir, "raft.wal")
	if err := os.Rename(tmp, path); err != nil {
		panic(fmt.Sprintf("raft: wal compact: %v", err))
	}
	fs.f.Close()
	nf, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		panic(fmt.Sprintf("raft: wal reopen: %v", err))
	}
	fs.f = nf
}
