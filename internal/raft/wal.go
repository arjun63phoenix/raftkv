package raft

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
)

// rec is one line of the write-ahead log. "m" records persist (term, vote);
// "e" records persist the log entry at index I. Writing an "e" record for an
// index that already exists implicitly truncates the log from that index on.
type rec struct {
	T    string          `json:"t"`
	I    uint64          `json:"i,omitempty"`
	Term uint64          `json:"term,omitempty"`
	Vote string          `json:"vote,omitempty"`
	Cmd  json.RawMessage `json:"cmd,omitempty"`
}

type wal struct {
	f     *os.File
	fsync bool
}

// openWAL replays dir/raft.wal. A torn final line (crash mid-write) is dropped.
func openWAL(dir string, fsync bool) (*wal, uint64, string, []Entry, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, 0, "", nil, err
	}
	path := filepath.Join(dir, "raft.wal")
	data, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return nil, 0, "", nil, err
	}
	var (
		term uint64
		vote string
		lg   []Entry
		off  int
	)
	for off < len(data) {
		nl := bytes.IndexByte(data[off:], '\n')
		if nl < 0 {
			break
		}
		var r rec
		if json.Unmarshal(data[off:off+nl], &r) != nil {
			break
		}
		switch r.T {
		case "m":
			term, vote = r.Term, r.Vote
		case "e":
			if r.I < 1 || r.I-1 > uint64(len(lg)) {
				return nil, 0, "", nil, errors.New("wal: corrupt entry index")
			}
			lg = append(lg[:r.I-1], Entry{Term: r.Term, Cmd: r.Cmd})
		}
		off += nl + 1
	}
	if off < len(data) {
		// Torn tail from a crash mid-write: keep only the valid prefix. WriteFile
		// truncates portably (File.Truncate is rejected on some Windows setups).
		if err := os.WriteFile(path, data[:off], 0o644); err != nil {
			return nil, 0, "", nil, err
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644) // not O_APPEND, see above
	if err != nil {
		return nil, 0, "", nil, err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil { // single writer: seek-to-end == append
		return nil, 0, "", nil, err
	}
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
	return &wal{f: f, fsync: fsync}, term, vote, lg, nil
}

// write appends records and (optionally) fsyncs once for the whole batch.
func (w *wal) write(recs ...rec) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, r := range recs {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	if _, err := w.f.Write(buf.Bytes()); err != nil {
		return err
	}
	if w.fsync {
		return w.f.Sync()
	}
	return nil
}
