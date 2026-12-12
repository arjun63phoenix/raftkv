package chaos

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/arjun63phoenix/raftkv/internal/checker"
)

const opDeadline = 6 * time.Second // after this the client gives up: outcome indeterminate

type client struct {
	id    int
	c     *Cluster
	hc    *http.Client
	rng   *rand.Rand
	seq   uint64
	t0    time.Time
	nonce int64 // makes client ids unique per run so server-side sessions never collide
}

func (cl *client) now() int64 { return time.Since(cl.t0).Nanoseconds() }

// do runs one operation, retrying across nodes (with the same client id and
// sequence number, so the server deduplicates) until it succeeds or gives up.
func (cl *client) do(kind, key, val string) checker.Op {
	cl.seq++
	op := checker.Op{Client: cl.id, Kind: kind, Key: key, Val: val, Call: cl.now()}
	method := map[string]string{"get": "GET", "put": "PUT", "delete": "DELETE"}[kind]
	target := cl.rng.Intn(cl.c.N)
	for end := time.Now().Add(opDeadline); time.Now().Before(end); {
		req, _ := http.NewRequest(method, "http://"+cl.c.HTTP(target)+"/kv/"+key, strings.NewReader(val))
		req.Header.Set("X-Client-Id", fmt.Sprintf("r%d-c%d", cl.nonce, cl.id))
		req.Header.Set("X-Seq", strconv.FormatUint(cl.seq, 10))
		resp, err := cl.hc.Do(req)
		if err == nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			resp.Body.Close()
			switch resp.StatusCode {
			case 200, 204, 404:
				op.Ret = cl.now()
				if kind == "get" {
					op.Found, op.Val = resp.StatusCode == 200, string(body)
				}
				return op
			case 503:
				if l, e := strconv.Atoi(strings.TrimPrefix(resp.Header.Get("X-Leader"), "n")); e == nil && l >= 0 && l < cl.c.N && l != target {
					target = l
					continue
				}
			}
		}
		target = (target + 1) % cl.c.N
		time.Sleep(30 * time.Millisecond)
	}
	op.Info = true
	return op
}

// RunWorkload runs `clients` concurrent clients over `keys` keys until ctx ends
// and returns the complete operation history. Put values are globally unique.
func RunWorkload(ctx context.Context, c *Cluster, clients, keys int, seed int64, t0 time.Time) []checker.Op {
	var (
		mu  sync.Mutex
		all []checker.Op
		wg  sync.WaitGroup
	)
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cl := newClient(i, c, seed, t0)
			var mine []checker.Op
			for ctx.Err() == nil {
				key, r := fmt.Sprintf("k%d", cl.rng.Intn(keys)), cl.rng.Intn(100)
				switch {
				case r < 45:
					mine = append(mine, cl.do("get", key, ""))
				case r < 92:
					mine = append(mine, cl.do("put", key, fmt.Sprintf("c%d-%d", i, cl.seq+1)))
				default:
					mine = append(mine, cl.do("delete", key, ""))
				}
			}
			mu.Lock()
			all = append(all, mine...)
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	return all
}

func newClient(id int, c *Cluster, seed int64, t0 time.Time) *client {
	return &client{id: id, c: c, t0: t0, nonce: seed, rng: rand.New(rand.NewSource(seed + int64(id))),
		hc: &http.Client{Timeout: 1800 * time.Millisecond}}
}

// FinalReads reads every key once after the cluster has healed.
func FinalReads(c *Cluster, keys int, clientID int, seed int64, t0 time.Time) []checker.Op {
	cl := newClient(clientID, c, seed, t0)
	var ops []checker.Op
	for k := 0; k < keys; k++ {
		ops = append(ops, cl.do("get", fmt.Sprintf("k%d", k), ""))
	}
	return ops
}
