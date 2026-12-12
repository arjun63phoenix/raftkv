![ci](https://github.com/arjun63phoenix/raftkv/actions/workflows/ci.yml/badge.svg)
# raftkv — a Raft key-value store with a Jepsen-style chaos tester

A small replicated key-value database written from scratch in Go, **plus a harness that tries to break it**: it
SIGKILLs nodes, partitions and delays the network, and then *proves* from the recorded history that no acknowledged
write was lost or reordered (linearizability).

* **Zero dependencies.** Raft, the write-ahead log, the fault-injecting network proxy and the linearizability checker are all
  standard-library Go (~1.7k lines, ~0.3k of tests).
* **Runs on a laptop.** 3–5 nodes are plain local processes; a 30 s chaos run uses a few tens of MB of RAM.

```
$ make chaos
[   2.5s] FAULT kill n2 (SIGKILL)
[   3.7s] HEAL  restart n2
[   5.3s] FAULT partition [1] | rest
[  10.0s] FAULT delay 113ms per hop on all links
...
faults injected: map[delay:2 kill:3 partition:2]
operations: 30943 (0 indeterminate); checked in 72ms
RESULT: LINEARIZABLE
```

## Architecture

```mermaid
flowchart LR
  subgraph H[chaos harness - one process]
    W[8 concurrent clients<br/>record every op + timestamps]
    N[nemesis<br/>kill / partition / delay]
    C[WGL linearizability checker]
  end
  W -- HTTP GET/PUT/DELETE --> A & B & D
  subgraph Cluster[kvnode processes]
    A[n0] 
    B[n1]
    D[n2]
  end
  A <-. Raft RPC via per-link TCP proxy .-> B
  B <-. proxy .-> D
  A <-. proxy .-> D
  N -- SIGKILL --> Cluster
  N -- block / delay --> P[(proxy links)]
  W --> C
```

Each node (`cmd/kvnode`) layers three pieces:

| Layer | Package | What it does |
|---|---|---|
| HTTP API | `internal/kv` | `GET/PUT/DELETE /kv/{key}`, `/status`. Non-leaders answer `503` + `X-Leader` so clients redirect. |
| State machine | `internal/kv` | In-memory map. Commands carry `(clientID, seq)` so retried requests are applied **exactly once**. |
| Consensus | `internal/raft` | Leader election, log replication, commit rules, crash-safe WAL (JSON lines, `fsync` before every ack). |

**Reads go through the log.** Every operation, `GET` included, is committed by a majority before it is answered. That is
what makes reads linearizable; the cost is one replication round per read (a ReadIndex/lease optimisation is future work).

### How the chaos tester works

1. **Cluster:** starts N real `kvnode` processes. Node→node Raft traffic flows through a TCP proxy *per directed link*
   (`internal/chaos/proxy.go`), so a partition is just "block these links" and a slow network is "sleep in the proxy".
2. **Nemesis:** one fault at a time, chosen at random from a seeded RNG (half of the kills/partitions target the current leader):
   `kill` (SIGKILL, restart later), `partition` (isolate leader or a random minority), `delay` (50–250 ms per hop).
3. **Workload:** concurrent clients do `get`/`put`/`delete` on a small hot key set (so operations genuinely overlap). Every `put` writes a
   globally unique value. Clients retry across nodes with the *same* sequence number; if they give up the op is recorded as *indeterminate*.
4. **Checker:** (`internal/checker`) partitions the history per key and runs the Wing & Gong / Lowe search with memoization:
   is there a total order of operations that respects real-time order and the register semantics? Indeterminate writes may or may not have taken effect.
5. **Verdict:** exit code 0 = linearizable, 1 = violation (history written to `history.json`, replay with `chaos -check history.json`).

Runs print the seed, so a failure can be replayed with the same fault schedule.

## Quick start

```bash
make test          # unit + integration tests with the race detector
make demo          # 3 nodes, write, kill the leader, read from the new leader
make chaos         # 30 s of faults on 3 nodes, then verify
./bin/chaos -nodes 5 -clients 12 -duration 60s -faults kill,partition -seed 7
make chaos-bug     # start nodes with a deliberate stale-read bug: the checker MUST report a violation
```

Manual use:

```bash
./bin/kvnode -id n0 -http :8000 -raft :7000 -peers n1=127.0.0.1:7001,n2=127.0.0.1:7002 -data /tmp/n0
curl -X PUT -d hello localhost:8000/kv/greeting     # 204, or 503 + X-Leader if n0 is not the leader
curl localhost:8000/kv/greeting                     # hello
curl localhost:8000/status                          # role, term, commit index, per-follower replication lag
```

## Results

| Run | Faults injected | Ops | Verdict |
|---|---|---|---|
| 3 nodes, 30 s, seed 1 | 3 kills, 2 partitions, 2 delays | 30,943 | linearizable |
| 5 nodes, 25 s, seed 2 | 2 kills, 2 partitions, 1 delay | 23,697 | linearizable |
| 3 nodes, 25 s, seed 3 | 1 kill, 5 delays | 24,470 | linearizable |
| 5 nodes, 12 clients, 25 s, seed 4 | 1 kill, 2 partitions, 3 delays | 23,922 | linearizable |
| 3 nodes, **stale-read bug on** | none needed | 32,389 | **violation caught** |

(Measured on a cloud container with `fsync` on; throughput on your machine will differ.)

## Bugs found

A chaos tester is only credible if it can fail. Two real findings from building this:

* **Intentional bug (`-stale-reads`)**: serving `GET` from local state skips consensus, so a follower returns old data after a write was
  acknowledged. The checker flags it within seconds, and `make chaos-bug` / CI assert that it does.
* **Harness bug that looked like a database bug**: an early version exited via `os.Exit`, skipping cleanup and leaking `kvnode`
  processes. The next run's nodes could not bind their ports, so clients silently talked to the *previous* cluster, whose dedupe table
  still held the old run's `(client, seq)` pairs, and the checker (correctly!) reported reads returning "not found" after acknowledged writes.
  Fixes: clean shutdown, a port-in-use pre-check, and per-run client IDs. Lesson: a violation is only as trustworthy as the test rig.

## Design decisions and known limits

* **Safety first:** the WAL is fsynced before any vote or append is acknowledged; a failed write panics the node (crash-stop) rather than ack unpersisted state.
* **Not implemented:** log compaction/snapshots (the log grows forever), membership changes, PreVote/CheckQuorum (an isolated leader keeps
  believing it leads, clients time out and fail over), ReadIndex/lease reads, TLS.
* **Clock skew** is not injected: this Raft only uses local monotonic timers, so wall-clock skew cannot affect it.
* **What a pass means:** the checker gives a sound verdict for the *recorded* history; it is evidence, not a proof of correctness for all executions. More
  runs, more seeds and longer durations increase confidence.

## Layout

```
cmd/kvnode      node binary            cmd/chaos       harness CLI
internal/raft   consensus + WAL        internal/kv     state machine + HTTP API
internal/checker  linearizability      internal/chaos  cluster, proxy, nemesis, workload
```

## Resume bullet

> Built a Raft-replicated key-value store in Go from scratch (leader election, log replication, fsynced WAL, exactly-once client semantics) and a Jepsen-style chaos harness
> (SIGKILLs, network partitions, latency injection via per-link TCP proxies) that verified linearizability of 30k+ operations per run with a custom Wing–Gong checker;
> the checker also detects a seeded stale-read bug.
