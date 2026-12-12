// chaos is a Jepsen-style test harness: it starts a cluster of kvnode processes,
// hammers it with concurrent clients while killing nodes and breaking the
// network, then checks that the recorded history is linearizable.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"time"

	"github.com/arjun63phoenix/raftkv/internal/chaos"
	"github.com/arjun63phoenix/raftkv/internal/checker"
)

func main() { os.Exit(run()) }

func run() int {
	bin := flag.String("bin", "bin/kvnode", "path to the kvnode binary")
	nodes := flag.Int("nodes", 3, "cluster size")
	clients := flag.Int("clients", 8, "concurrent clients")
	keys := flag.Int("keys", 8, "number of distinct keys")
	dur := flag.Duration("duration", 30*time.Second, "how long to generate load")
	faults := flag.String("faults", "kill,partition,delay", "comma list of: kill,partition,delay (empty = none)")
	seed := flag.Int64("seed", time.Now().UnixNano()%1_000_000, "random seed (printed so failures can be replayed)")
	base := flag.Int("base-port", 20000, "first port used by the cluster")
	hist := flag.String("history", "history.json", "where to write the operation history")
	stale := flag.Bool("stale-reads", false, "start nodes with the intentional stale-read bug")
	check := flag.String("check", "", "only check this history file, don't run a cluster")
	flag.Parse()

	if *check != "" {
		var ops []checker.Op
		b, err := os.ReadFile(*check)
		if err == nil {
			err = json.Unmarshal(b, &ops)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		return report(ops)
	}

	dir, err := os.MkdirTemp("", "raftkv-chaos-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	defer os.RemoveAll(dir)
	c := &chaos.Cluster{N: *nodes, Bin: *bin, Dir: dir, Base: *base, Stale: *stale}
	if err := c.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "start cluster:", err)
		return 2
	}
	defer c.Stop()
	t0 := time.Now()
	logf := func(f string, a ...any) { fmt.Printf("[%6.1fs] %s\n", time.Since(t0).Seconds(), fmt.Sprintf(f, a...)) }

	if _, ok := c.WaitLeader(15 * time.Second); !ok {
		fmt.Fprintln(os.Stderr, "no leader elected; is bin/kvnode built? (make build)")
		return 2
	}
	var kinds []string
	for _, k := range strings.Split(*faults, ",") {
		if k = strings.TrimSpace(k); k != "" {
			kinds = append(kinds, k)
		}
	}
	logf("cluster up: %d nodes, %d clients, %d keys, faults=%v, seed=%d, stale-reads=%v", *nodes, *clients, *keys, kinds, *seed, *stale)

	ctx, cancel := context.WithTimeout(context.Background(), *dur)
	defer cancel()
	go func() { // live dashboard
		for t := time.NewTicker(2 * time.Second); ; {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				logf("%s", c.Line())
			}
		}
	}()
	counts := make(chan map[string]int, 1)
	go func() { counts <- chaos.Nemesis(ctx, c, kinds, rand.New(rand.NewSource(*seed)), logf) }()
	ops := chaos.RunWorkload(ctx, c, *clients, *keys, *seed, t0)
	faultCounts := <-counts // nemesis has healed the cluster by now

	if _, ok := c.WaitLeader(20 * time.Second); !ok {
		fmt.Fprintln(os.Stderr, "FAIL (liveness): cluster did not recover a leader after faults healed")
		return 1
	}
	ops = append(ops, chaos.FinalReads(c, *keys, *clients, *seed, t0)...)
	logf("final: %s", c.Line())

	if b, err := json.MarshalIndent(ops, "", " "); err == nil {
		os.WriteFile(*hist, b, 0o644)
	}
	fmt.Printf("faults injected: %v\n", faultCounts)
	return report(ops)
}

func report(ops []checker.Op) int {
	var info int
	for _, o := range ops {
		if o.Info {
			info++
		}
	}
	start := time.Now()
	ok, key := checker.Check(ops)
	fmt.Printf("operations: %d (%d indeterminate); checked in %v\n", len(ops), info, time.Since(start).Round(time.Millisecond))
	if !ok {
		fmt.Printf("RESULT: NOT LINEARIZABLE (violation on key %q; history saved)\n", key)
		return 1
	}
	fmt.Println("RESULT: LINEARIZABLE")
	return 0
}
