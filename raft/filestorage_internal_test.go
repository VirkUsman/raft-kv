package raft

import "testing"

// With sync on, the rename that installs a compacted file must be followed by
// a sync of the directory, or a power cut can bring back the old file while
// appends made after the rename are gone.
func TestSnapshotRenameSyncsDirectory(t *testing.T) {
	dir := t.TempDir()
	var calls []string
	orig := syncDir
	syncDir = func(d string) error { calls = append(calls, d); return orig(d) }
	defer func() { syncDir = orig }()

	fs, err := OpenFileStorage(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	if len(calls) != 1 {
		t.Fatalf("creating the file synced the directory %d times, want 1", len(calls))
	}
	fs.Append(1, []Entry{{Index: 1, Term: 1, Command: []byte("x")}})
	fs.SaveSnapshot(1, 1, []byte("s"), nil)
	if len(calls) != 2 || calls[1] != dir {
		t.Fatalf("directory syncs = %v, want one more after the rename", calls)
	}
}
