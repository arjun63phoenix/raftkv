package kv

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/arjun63phoenix/raftkv/internal/raft"
)

// Server exposes GET/PUT/DELETE /kv/{key} and GET /status.
// Every operation, reads included, is committed through the Raft log, which
// makes reads linearizable at the cost of one round of replication.
type Server struct {
	Node       *raft.Node
	Store      *Store
	StaleReads bool // intentional bug for demonstrating the checker
}

func (s *Server) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(s.Node.Status())
	})
	m.HandleFunc("/kv/", s.kv)
	return m
}

func (s *Server) kv(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	op := map[string]string{http.MethodGet: "get", http.MethodPut: "put", http.MethodDelete: "delete"}[r.Method]
	if key == "" || op == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	var val string
	if op == "put" {
		b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		val = string(b)
	}
	if op == "get" && s.StaleReads {
		reply(w, op, s.Store.Local(key))
		return
	}
	cid := r.Header.Get("X-Client-Id")
	seq, _ := strconv.ParseUint(r.Header.Get("X-Seq"), 10, 64)
	if cid == "" || seq == 0 {
		var b [8]byte
		rand.Read(b[:])
		cid, seq = hex.EncodeToString(b[:]), 1
	}
	cmd, _ := json.Marshal(Cmd{Op: op, Key: key, Val: val, CID: cid, Seq: seq})
	v, err := s.Node.Propose(cmd, 1500*time.Millisecond)
	var nl *raft.NotLeaderError
	switch {
	case errors.As(err, &nl):
		w.Header().Set("X-Leader", nl.Leader)
		http.Error(w, "not leader", http.StatusServiceUnavailable)
	case err != nil:
		http.Error(w, err.Error(), http.StatusGatewayTimeout)
	default:
		reply(w, op, v.(Result))
	}
}

func reply(w http.ResponseWriter, op string, res Result) {
	switch {
	case op != "get":
		w.WriteHeader(http.StatusNoContent)
	case !res.Found:
		http.Error(w, "not found", http.StatusNotFound)
	default:
		io.WriteString(w, res.Val)
	}
}
