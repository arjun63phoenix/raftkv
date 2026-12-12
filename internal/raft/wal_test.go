package raft

import (
	"os"
	"path/filepath"
	"testing"
)

// A crash mid-write leaves a partial last line; it must be dropped and later
// writes must land cleanly after the last complete record.
func TestWALTornTail(t *testing.T) {
	dir := t.TempDir()
	w, _, _, _, err := openWAL(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	w.write(rec{T: "m", Term: 3, Vote: "a"}, rec{T: "e", I: 1, Term: 3, Cmd: []byte(`1`)})
	w.f.Write([]byte(`{"t":"e","i":2,"te`)) // torn
	w.f.Close()

	w, term, vote, lg, err := openWAL(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	if term != 3 || vote != "a" || len(lg) != 1 {
		t.Fatalf("replay: term=%d vote=%q len=%d", term, vote, len(lg))
	}
	w.write(rec{T: "e", I: 2, Term: 3, Cmd: []byte(`2`)})
	w.f.Close()
	w, _, _, lg, err = openWAL(dir, false)
	if err != nil || len(lg) != 2 {
		t.Fatalf("after append: len=%d err=%v", len(lg), err)
	}
	w.f.Close() // Windows cannot delete the temp dir while the file is open
	os.Remove(filepath.Join(dir, "raft.wal"))
}
