package kv

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/arjun63phoenix/raftkv/internal/raft"
)

func cmd(op, key, val, cid string, seq uint64) []byte {
	b, _ := json.Marshal(Cmd{Op: op, Key: key, Val: val, CID: cid, Seq: seq})
	return b
}

func TestDedupe(t *testing.T) {
	s := NewStore()
	s.Apply(cmd("put", "k", "v1", "c", 1))
	s.Apply(cmd("put", "k", "v2", "c", 2))
	s.Apply(cmd("put", "k", "v1", "c", 1)) // late duplicate of an old request must not roll back
	if r := s.Apply(cmd("get", "k", "", "d", 1)).(Result); r.Val != "v2" {
		t.Fatalf("got %q, want v2", r.Val)
	}
	r1 := s.Apply(cmd("get", "k", "", "c", 3)).(Result)
	s.Apply(cmd("put", "k", "x", "d", 2))
	if r2 := s.Apply(cmd("get", "k", "", "c", 3)).(Result); r2 != r1 {
		t.Fatalf("retry of seq 3 returned %v, want original %v", r2, r1)
	}
}

func TestServerRoundTrip(t *testing.T) {
	st := NewStore()
	n, err := raft.New(raft.Config{ID: "n", Dir: t.TempDir(), Apply: st.Apply})
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	defer n.Stop()
	ts := httptest.NewServer((&Server{Node: n, Store: st}).Handler())
	defer ts.Close()

	do := func(method, key, body string) (int, string) {
		req, _ := http.NewRequest(method, ts.URL+"/kv/"+key, strings.NewReader(body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, strings.TrimSpace(string(b))
	}
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if code, _ := do("GET", "warmup", ""); code != 503 {
			break
		} else if time.Now().After(end) {
			t.Fatal("no leader")
		}
	}
	if c, _ := do("PUT", "a", "1"); c != 204 {
		t.Fatalf("put: %d", c)
	}
	if c, b := do("GET", "a", ""); c != 200 || b != "1" {
		t.Fatalf("get: %d %q", c, b)
	}
	if c, _ := do("DELETE", "a", ""); c != 204 {
		t.Fatalf("delete: %d", c)
	}
	if c, _ := do("GET", "a", ""); c != 404 {
		t.Fatalf("get after delete: %d", c)
	}
}
