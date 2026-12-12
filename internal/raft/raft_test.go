package raft

import (
	"encoding/json"
	"net"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"
)

type tnode struct {
	id, addr, dir string
	n             *Node
	srv           *http.Server
	mu            sync.Mutex
	got           []int
	up            bool
}

func (t *tnode) applied() []int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]int(nil), t.got...)
}

func (t *tnode) start(tb testing.TB, peers map[string]string) {
	tb.Helper()
	t.mu.Lock()
	t.got = nil
	t.mu.Unlock()
	n, err := New(Config{ID: t.id, Peers: peers, Dir: t.dir, Apply: func(b []byte) any {
		var v int
		json.Unmarshal(b, &v)
		t.mu.Lock()
		t.got = append(t.got, v)
		t.mu.Unlock()
		return v
	}})
	if err != nil {
		tb.Fatal(err)
	}
	ln, err := net.Listen("tcp", t.addr)
	if err != nil {
		tb.Fatal(err)
	}
	t.n, t.srv, t.up = n, &http.Server{Handler: n.Handler()}, true
	go t.srv.Serve(ln)
	n.Start()
}

func (t *tnode) stop() { t.n.Stop(); t.srv.Close(); t.up = false }

func newCluster(tb testing.TB, size int) ([]*tnode, func(*tnode) map[string]string) {
	var ns []*tnode
	for i := 0; i < size; i++ {
		ln, _ := net.Listen("tcp", "127.0.0.1:0")
		addr := ln.Addr().String()
		ln.Close()
		ns = append(ns, &tnode{id: string(rune('a' + i)), addr: addr, dir: tb.TempDir()})
	}
	peersOf := func(me *tnode) map[string]string {
		m := map[string]string{}
		for _, o := range ns {
			if o != me {
				m[o.id] = o.addr
			}
		}
		return m
	}
	for _, t := range ns {
		t.start(tb, peersOf(t))
	}
	tb.Cleanup(func() {
		for _, t := range ns {
			if t.up {
				t.stop()
			}
		}
	})
	return ns, peersOf
}

func waitFor(tb testing.TB, what string, cond func() bool) {
	tb.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if cond() {
			return
		}
	}
	tb.Fatalf("timed out waiting for %s", what)
}

func propose(tb testing.TB, ns []*tnode, v int) {
	tb.Helper()
	b, _ := json.Marshal(v)
	waitFor(tb, "propose", func() bool {
		for _, t := range ns {
			if t.up {
				if _, err := t.n.Propose(b, 2*time.Second); err == nil {
					return true
				}
			}
		}
		return false
	})
}

func seq(from, to int) []int {
	var s []int
	for i := from; i <= to; i++ {
		s = append(s, i)
	}
	return s
}

func TestSingleNodeCommits(t *testing.T) {
	ns, _ := newCluster(t, 1)
	propose(t, ns, 1)
	waitFor(t, "apply", func() bool { return reflect.DeepEqual(ns[0].applied(), []int{1}) })
}

func TestReplicationFailoverAndRestart(t *testing.T) {
	ns, peersOf := newCluster(t, 3)
	for i := 1; i <= 10; i++ {
		propose(t, ns, i)
	}
	for _, n := range ns {
		n := n
		waitFor(t, "initial replication", func() bool { return reflect.DeepEqual(n.applied(), seq(1, 10)) })
	}

	var old *tnode
	waitFor(t, "leader", func() bool {
		for _, n := range ns {
			if n.n.Status().Role == "leader" {
				old = n
				return true
			}
		}
		return false
	})
	old.stop()
	var rest []*tnode
	for _, n := range ns {
		if n != old {
			rest = append(rest, n)
		}
	}
	for i := 11; i <= 20; i++ {
		propose(t, rest, i)
	}
	for _, n := range rest {
		n := n
		waitFor(t, "post-failover replication", func() bool { return reflect.DeepEqual(n.applied(), seq(1, 20)) })
	}

	// The crashed leader restarts from its WAL and catches up without losing or reordering anything.
	old.start(t, peersOf(old))
	waitFor(t, "restarted node catch-up", func() bool { return reflect.DeepEqual(old.applied(), seq(1, 20)) })
}
