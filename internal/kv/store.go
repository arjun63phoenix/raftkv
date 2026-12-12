// Package kv is the replicated state machine (an in-memory map) and its HTTP API.
package kv

import (
	"encoding/json"
	"sync"
)

// Cmd is the replicated command. (CID, Seq) gives exactly-once semantics:
// a client retrying after a timeout reuses the same pair and is deduplicated.
type Cmd struct {
	Op  string `json:"op"` // get | put | delete
	Key string `json:"key"`
	Val string `json:"val,omitempty"`
	CID string `json:"cid"`
	Seq uint64 `json:"seq"`
}

type Result struct {
	Found bool
	Val   string
}

type session struct {
	seq uint64
	res Result
}

type Store struct {
	mu   sync.RWMutex
	data map[string]string
	sess map[string]session
}

func NewStore() *Store {
	return &Store{data: map[string]string{}, sess: map[string]session{}}
}

// Apply executes a committed command. It must be deterministic.
func (s *Store) Apply(b []byte) any {
	var c Cmd
	if json.Unmarshal(b, &c) != nil {
		return Result{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if ss, ok := s.sess[c.CID]; ok && c.Seq <= ss.seq {
		if c.Seq == ss.seq {
			return ss.res // duplicate of the latest request: replay its result
		}
		return Result{} // older duplicate; the client has long moved on
	}
	var r Result
	switch c.Op {
	case "put":
		s.data[c.Key] = c.Val
	case "delete":
		delete(s.data, c.Key)
	case "get":
		r.Val, r.Found = s.data[c.Key]
	}
	s.sess[c.CID] = session{c.Seq, r}
	return r
}

// Local reads without consensus. Only used by the deliberately buggy -stale-reads mode.
func (s *Store) Local(key string) Result {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return Result{Found: ok, Val: v}
}
