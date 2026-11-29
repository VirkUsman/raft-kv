package raft_test

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/VirkUsman/raft-kv/raft"
)

func writeThree(t *testing.T, dir string) []byte {
	t.Helper()
	fs, err := raft.OpenFileStorage(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	fs.SaveHardState(2, 0)
	fs.Append(1, []raft.Entry{{Index: 1, Term: 2, Command: []byte("first-command")}})
	fs.Append(2, []raft.Entry{{Index: 2, Term: 2, Command: []byte("second-command")}})
	fs.Close()
	return mustRead(t, filepath.Join(dir, "raft.wal"))
}

// A flipped byte inside a record that has more records after it is not a
// torn write. Before checksums the file loaded with the wrong command in it.
func TestFileStorageRejectsCorruptMiddleRecord(t *testing.T) {
	dir := t.TempDir()
	b := writeThree(t, dir)
	i := indexOf(b, "first-command")
	b[i+3] ^= 0x20
	mustWrite(t, filepath.Join(dir, "raft.wal"), b)

	fs, err := raft.OpenFileStorage(dir, false)
	if err == nil {
		p := fs.Load()
		fs.Close()
		t.Fatalf("corrupt middle record accepted, log = %q", p.Log[0].Command)
	}
	if !errors.Is(err, raft.ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

// A last record whose length is intact but whose bytes are not (a sector that
// never reached the disk) is a torn tail and is dropped.
func TestFileStorageDropsGarbledLastRecord(t *testing.T) {
	dir := t.TempDir()
	b := writeThree(t, dir)
	i := indexOf(b, "second-command")
	for j := i; j < i+6; j++ {
		b[j] = 0
	}
	mustWrite(t, filepath.Join(dir, "raft.wal"), b)

	fs, err := raft.OpenFileStorage(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	p := fs.Load()
	if len(p.Log) != 1 || string(p.Log[0].Command) != "first-command" {
		t.Fatalf("garbled tail not dropped: %+v", p.Log)
	}
}

// A huge length in the last header must not be trusted for an allocation.
// Before the fix a 512 MiB length was allocated and then found short.
func TestFileStorageHugeLengthIsATornTail(t *testing.T) {
	dir := t.TempDir()
	b := writeThree(t, dir)
	b = append(b, 2, 0x80, 0x80, 0x80, 0x80, 0x02) // type, uvarint 512 MiB
	mustWrite(t, filepath.Join(dir, "raft.wal"), b)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fs, err := raft.OpenFileStorage(dir, false)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if d := after.TotalAlloc - before.TotalAlloc; d > 16<<20 {
		t.Fatalf("opening allocated %d bytes for a 512 MiB length field", d)
	}
	defer fs.Close()
	if n := len(fs.Load().Log); n != 2 {
		t.Fatalf("log has %d entries, want 2", n)
	}
	st, _ := os.Stat(filepath.Join(dir, "raft.wal"))
	if st.Size() >= int64(len(b)) {
		t.Fatalf("bogus header not truncated: size %d", st.Size())
	}
}

func indexOf(b []byte, s string) int {
	for i := 0; i+len(s) <= len(b); i++ {
		if string(b[i:i+len(s)]) == s {
			return i
		}
	}
	panic("not found: " + s)
}
