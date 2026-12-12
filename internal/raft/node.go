// Package raft is a compact implementation of the Raft consensus algorithm
// (leader election, log replication, persistence) with an HTTP+JSON transport.
// Not implemented: snapshots/compaction and membership changes.
package raft

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math/rand"
	"net/http"
	"sync"
	"time"
)

const (
	heartbeat      = 50 * time.Millisecond
	electionMin    = 300 * time.Millisecond
	electionSpread = 300 * time.Millisecond
	rpcTimeout     = 700 * time.Millisecond
	maxBatch       = 256
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string { return [...]string{"follower", "candidate", "leader"}[r] }

// Entry is one replicated log record. A nil Cmd is the leader's no-op.
type Entry struct {
	Term uint64          `json:"term"`
	Cmd  json.RawMessage `json:"cmd,omitempty"`
}

type (
	VoteReq struct {
		Term, LastIndex, LastTerm uint64
		Candidate                 string
	}
	VoteResp struct {
		Term    uint64
		Granted bool
	}
	AppendReq struct {
		Term, PrevIndex, PrevTerm, Commit uint64
		Leader                            string
		Entries                           []Entry
	}
	AppendResp struct {
		Term, ConflictIndex uint64
		Success             bool
	}
	// Status is a point-in-time view of a node, served at /status.
	Status struct {
		ID, Role, Leader                 string
		Term, Commit, Applied, LastIndex uint64
		Lag                              map[string]uint64 `json:",omitempty"`
	}
)

// NotLeaderError means the command was definitely NOT appended.
type NotLeaderError struct{ Leader string }

func (e *NotLeaderError) Error() string { return "not leader" }

var (
	// ErrTimeout and ErrLost mean the outcome is unknown: the entry may still commit.
	ErrTimeout = errors.New("timed out: outcome unknown")
	ErrLost    = errors.New("leadership lost: outcome unknown")
)

type Config struct {
	ID    string
	Peers map[string]string // other nodes: id -> raft address
	Dir   string
	Fsync bool
	Apply func(cmd []byte) any
}

type waiter struct {
	term uint64
	ch   chan result
}

type result struct {
	v   any
	err error
}

type Node struct {
	cfg    Config
	client *http.Client
	w      *wal
	kick   chan struct{}
	stop   chan struct{}

	mu       sync.Mutex
	stopped  bool
	role     Role
	term     uint64
	votedFor string
	log      []Entry // log[0] is a sentinel; index i lives at log[i]
	commit   uint64
	applied  uint64
	leader   string
	deadline time.Time
	lastBeat time.Time
	next     map[string]uint64
	match    map[string]uint64
	busy     map[string]bool
	waiters  map[uint64]*waiter
}

func New(cfg Config) (*Node, error) {
	w, term, vote, lg, err := openWAL(cfg.Dir, cfg.Fsync)
	if err != nil {
		return nil, err
	}
	n := &Node{
		cfg: cfg, w: w, term: term, votedFor: vote,
		log:  append([]Entry{{}}, lg...),
		next: map[string]uint64{}, match: map[string]uint64{}, busy: map[string]bool{},
		waiters: map[uint64]*waiter{},
		kick:    make(chan struct{}, 1), stop: make(chan struct{}),
		client: &http.Client{Timeout: rpcTimeout, Transport: &http.Transport{
			MaxIdleConnsPerHost: 2, IdleConnTimeout: 30 * time.Second}},
	}
	n.resetDeadline()
	return n, nil
}

func (n *Node) Start() { go n.ticker(); go n.applier() }

// Stop halts the node like a crash: persisted state stays on disk.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	close(n.stop)
	n.w.f.Close()
	n.mu.Unlock()
	n.client.CloseIdleConnections()
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := Status{ID: n.cfg.ID, Role: n.role.String(), Leader: n.leader, Term: n.term,
		Commit: n.commit, Applied: n.applied, LastIndex: n.lastIndex()}
	if n.role == Leader {
		s.Lag = map[string]uint64{}
		for id, m := range n.match {
			s.Lag[id] = n.lastIndex() - m
		}
	}
	return s
}

// Propose appends cmd (valid JSON) and waits for it to be applied. It returns
// *NotLeaderError if this node is not leader (nothing was appended).
func (n *Node) Propose(cmd []byte, timeout time.Duration) (any, error) {
	n.mu.Lock()
	if n.stopped || n.role != Leader {
		l := n.leader
		n.mu.Unlock()
		return nil, &NotLeaderError{Leader: l}
	}
	n.log = append(n.log, Entry{Term: n.term, Cmd: cmd})
	idx := n.lastIndex()
	n.must(n.w.write(rec{T: "e", I: idx, Term: n.term, Cmd: cmd}))
	w := &waiter{term: n.term, ch: make(chan result, 1)}
	n.waiters[idx] = w
	n.advanceCommit()
	n.broadcast()
	n.mu.Unlock()

	select {
	case r := <-w.ch:
		return r.v, r.err
	case <-time.After(timeout):
		n.mu.Lock()
		if n.waiters[idx] == w {
			delete(n.waiters, idx)
		}
		n.mu.Unlock()
		return nil, ErrTimeout
	}
}

// Handler serves the Raft RPCs; mount it on the node's raft address.
func (n *Node) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("/raft/vote", rpc(n.onVote))
	m.HandleFunc("/raft/append", rpc(n.onAppend))
	return m
}

func rpc[Q, R any](f func(Q) (R, bool)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var q Q
		if json.NewDecoder(r.Body).Decode(&q) != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		resp, ok := f(q)
		if !ok {
			http.Error(w, "stopped", http.StatusServiceUnavailable)
			return
		}
		json.NewEncoder(w).Encode(resp)
	}
}

// ---- internals; everything below runs with n.mu held unless noted ----

func (n *Node) must(err error) {
	if err != nil {
		panic("raft: wal write failed: " + err.Error()) // crash-stop: never ack unpersisted state
	}
}

func (n *Node) lastIndex() uint64 { return uint64(len(n.log) - 1) }

func (n *Node) resetDeadline() {
	n.deadline = time.Now().Add(electionMin + time.Duration(rand.Int63n(int64(electionSpread))))
}

func (n *Node) persistMeta() { n.must(n.w.write(rec{T: "m", Term: n.term, Vote: n.votedFor})) }

func (n *Node) kickApplier() {
	select {
	case n.kick <- struct{}{}:
	default:
	}
}

func (n *Node) stepDown(term uint64) {
	if term > n.term {
		n.term, n.votedFor = term, ""
		n.persistMeta()
	}
	n.role, n.leader = Follower, ""
	n.resetDeadline()
}

func (n *Node) failWaiters(from uint64) {
	for i, w := range n.waiters {
		if i >= from {
			w.ch <- result{err: ErrLost}
			delete(n.waiters, i)
		}
	}
}

func (n *Node) ticker() {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
			n.tick()
		}
	}
}

func (n *Node) tick() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	now := time.Now()
	if n.role == Leader {
		if now.Sub(n.lastBeat) >= heartbeat {
			n.lastBeat = now
			n.broadcast()
		}
	} else if now.After(n.deadline) {
		n.startElection()
	}
}

func (n *Node) startElection() {
	n.role, n.leader = Candidate, ""
	n.term++
	n.votedFor = n.cfg.ID
	n.persistMeta()
	n.resetDeadline()
	term, li := n.term, n.lastIndex()
	req := VoteReq{Term: term, Candidate: n.cfg.ID, LastIndex: li, LastTerm: n.log[li].Term}
	votes := 1
	if len(n.cfg.Peers) == 0 {
		n.becomeLeader()
		return
	}
	for _, addr := range n.cfg.Peers {
		go func(addr string) {
			var resp VoteResp
			if !n.call(addr, "/raft/vote", req, &resp) {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.stopped {
				return
			}
			if resp.Term > n.term {
				n.stepDown(resp.Term)
				return
			}
			if n.role != Candidate || n.term != term || !resp.Granted {
				return
			}
			if votes++; votes*2 > len(n.cfg.Peers)+1 {
				n.becomeLeader()
			}
		}(addr)
	}
}

func (n *Node) becomeLeader() {
	n.role, n.leader = Leader, n.cfg.ID
	for id := range n.cfg.Peers {
		n.next[id], n.match[id], n.busy[id] = n.lastIndex()+1, 0, false
	}
	// A no-op in the new term lets the leader commit entries from earlier terms.
	n.log = append(n.log, Entry{Term: n.term})
	n.must(n.w.write(rec{T: "e", I: n.lastIndex(), Term: n.term}))
	n.advanceCommit()
	n.lastBeat = time.Now()
	n.broadcast()
}

func (n *Node) broadcast() {
	for id := range n.cfg.Peers {
		n.replicate(id)
	}
}

func (n *Node) replicate(id string) {
	if n.busy[id] {
		return
	}
	n.busy[id] = true
	ni := n.next[id]
	req := AppendReq{Term: n.term, Leader: n.cfg.ID, PrevIndex: ni - 1,
		PrevTerm: n.log[ni-1].Term, Commit: n.commit,
		Entries: append([]Entry(nil), n.log[ni:min(uint64(len(n.log)), ni+maxBatch)]...)}
	go func() {
		var resp AppendResp
		ok := n.call(n.cfg.Peers[id], "/raft/append", req, &resp)
		n.mu.Lock()
		defer n.mu.Unlock()
		n.busy[id] = false
		if n.stopped || !ok {
			return
		}
		if resp.Term > n.term {
			n.stepDown(resp.Term)
			return
		}
		if n.role != Leader || n.term != req.Term {
			return
		}
		if resp.Success {
			n.match[id] = max(n.match[id], req.PrevIndex+uint64(len(req.Entries)))
			n.next[id] = max(n.next[id], n.match[id]+1)
			n.advanceCommit()
		} else {
			n.next[id] = max(1, min(resp.ConflictIndex, n.next[id]-1))
		}
		if n.next[id] <= n.lastIndex() {
			n.replicate(id)
		}
	}()
}

// advanceCommit commits the highest current-term index stored on a majority.
func (n *Node) advanceCommit() {
	for i := n.lastIndex(); i > n.commit && n.log[i].Term == n.term; i-- {
		c := 1
		for _, m := range n.match {
			if m >= i {
				c++
			}
		}
		if c*2 > len(n.cfg.Peers)+1 {
			n.commit = i
			n.kickApplier()
			return
		}
	}
}

func (n *Node) onVote(q VoteReq) (VoteResp, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return VoteResp{}, false
	}
	if q.Term > n.term {
		n.stepDown(q.Term)
	}
	granted := false
	if q.Term == n.term && (n.votedFor == "" || n.votedFor == q.Candidate) {
		li := n.lastIndex()
		if lt := n.log[li].Term; q.LastTerm > lt || (q.LastTerm == lt && q.LastIndex >= li) {
			n.votedFor, granted = q.Candidate, true
			n.persistMeta() // persist the vote before replying
			n.resetDeadline()
		}
	}
	return VoteResp{Term: n.term, Granted: granted}, true
}

func (n *Node) onAppend(q AppendReq) (AppendResp, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return AppendResp{}, false
	}
	if q.Term < n.term {
		return AppendResp{Term: n.term}, true
	}
	if q.Term > n.term {
		n.stepDown(q.Term)
	}
	n.role, n.leader = Follower, q.Leader
	n.resetDeadline()

	if q.PrevIndex > n.lastIndex() {
		return AppendResp{Term: n.term, ConflictIndex: n.lastIndex() + 1}, true
	}
	if t := n.log[q.PrevIndex].Term; t != q.PrevTerm {
		ci := q.PrevIndex
		for ci > 1 && n.log[ci-1].Term == t {
			ci--
		}
		return AppendResp{Term: n.term, ConflictIndex: ci}, true
	}
	var recs []rec
	for i, e := range q.Entries {
		idx := q.PrevIndex + 1 + uint64(i)
		if idx <= n.lastIndex() {
			if n.log[idx].Term == e.Term {
				continue
			}
			n.failWaiters(idx)
			n.log = n.log[:idx]
		}
		n.log = append(n.log, e)
		recs = append(recs, rec{T: "e", I: idx, Term: e.Term, Cmd: e.Cmd})
	}
	if len(recs) > 0 {
		n.must(n.w.write(recs...))
	}
	if nc := min(q.Commit, q.PrevIndex+uint64(len(q.Entries))); nc > n.commit {
		n.commit = nc
		n.kickApplier()
	}
	return AppendResp{Term: n.term, Success: true}, true
}

// applier feeds committed entries to the state machine, in order.
func (n *Node) applier() {
	for {
		select {
		case <-n.stop:
			return
		case <-n.kick:
		}
		for {
			n.mu.Lock()
			if n.stopped || n.applied >= n.commit {
				n.mu.Unlock()
				break
			}
			n.applied++
			idx, e := n.applied, n.log[n.applied]
			n.mu.Unlock()

			var res any
			if len(e.Cmd) > 0 && string(e.Cmd) != "null" {
				res = n.cfg.Apply(e.Cmd)
			}
			n.mu.Lock()
			if w, ok := n.waiters[idx]; ok {
				delete(n.waiters, idx)
				if w.term == e.Term {
					w.ch <- result{v: res}
				} else {
					w.ch <- result{err: ErrLost}
				}
			}
			n.mu.Unlock()
		}
	}
}

// call performs one RPC. It must NOT be called with n.mu held for long, but the
// goroutines that use it never hold the lock while it runs.
func (n *Node) call(addr, path string, req, resp any) bool {
	b, _ := json.Marshal(req)
	r, err := n.client.Post("http://"+addr+path, "application/json", bytes.NewReader(b))
	if err != nil {
		return false
	}
	defer r.Body.Close()
	if r.StatusCode != http.StatusOK {
		io.Copy(io.Discard, r.Body)
		return false
	}
	return json.NewDecoder(r.Body).Decode(resp) == nil
}
