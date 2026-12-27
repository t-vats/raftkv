# raftkv

A **fault-tolerant, strongly consistent key-value store** in Go, built on a
**Raft consensus implementation written from scratch** — no consensus
libraries, standard library only (zero third-party dependencies).

Kill the leader with `kill -9`, partition the network, restart the whole
cluster: committed data survives, and every acknowledged operation takes
effect exactly once.

```
$ curl -L -X PUT -d 'hello' localhost:8001/v1/kv/greeting      # follower → 307 → leader
$ kill -9 <leader>                                              # …cluster elects a new leader within about a second
$ curl -L localhost:8002/v1/kv/greeting
hello
```

## Features

| Area | What's implemented |
|---|---|
| **Consensus** | Leader election, log replication, commit rules incl. the §5.4.2 current-term restriction and leader no-op |
| **Pre-vote** | Partitioned nodes can't inflate terms and depose a healthy leader on rejoin (thesis §9.6) |
| **Durability** | Write-ahead log: length-prefixed, CRC32-checked records, fsync before every reply, torn-write recovery |
| **Log compaction** | Snapshots + `InstallSnapshot` for lagging/new followers; crash-safe snapshot/WAL rotation |
| **Performance** | Group commit (one fsync + one replication round per batch), one batching replicator per follower (no goroutine pile-up), conflict-term fast backtracking |
| **KV service** | `GET/PUT/DELETE`, `CAS`, `append`; linearizable reads via the log; opt-in stale local reads |
| **Exactly-once** | Client sessions (`client-id`, `seq`) deduplicated *inside the state machine*, persisted in snapshots |
| **Ops** | HTTP API with leader redirects, `/v1/status`, Prometheus-style `/metrics`, graceful shutdown, structured logs |
| **Client** | Go client library: leader discovery, redirects, retry with backoff, idempotent retries |

## Architecture

```mermaid
flowchart LR
  C[Client / curl] -->|HTTP| API
  subgraph Node["raftkvd (one of N replicas)"]
    API[HTTP API<br/>307 → leader] --> KV[kv.Server<br/>state machine + sessions]
    KV -- Propose --> R[raft.Node]
    R -- committed entries / snapshots --> KV
    R --> WAL[(WAL + snapshot<br/>fsync'd)]
  end
  R <-->|AppendEntries · RequestVote ·<br/>InstallSnapshot, net/rpc over TCP| P[(peer nodes)]
```

```
raft/   consensus library      node.go (core) · wal.go · storage.go · tcp.go · memnet.go (fault-injecting test network)
kv/     replicated service     server.go (state machine) · http.go · client/
cmd/    raftkvd (node) · raftkv-bench (load generator)
```

The `raft` package is a reusable library: it knows nothing about key-value
stores. It talks to the application through a `Propose()` call and an ordered
`ApplyMsg` channel, to the network through a `Transport` interface and to disk
through a `Storage` interface — which is what makes it testable with an
in-memory network that can drop, delay and partition traffic.

## Quick start

```bash
make demo          # builds, starts 3 real nodes, kill -9's the leader, verifies recovery
make test          # unit + integration tests
make race          # same, under the race detector
```

Run a cluster by hand:

```bash
CLUSTER='n1=127.0.0.1:7001@127.0.0.1:8001,n2=127.0.0.1:7002@127.0.0.1:8002,n3=127.0.0.1:7003@127.0.0.1:8003'
go run ./cmd/raftkvd -id n1 -cluster "$CLUSTER" &
go run ./cmd/raftkvd -id n2 -cluster "$CLUSTER" &
go run ./cmd/raftkvd -id n3 -cluster "$CLUSTER" &
```

(`-cluster` is `id=raftAddr@httpAddr,…` and lists *every* member.)

### API

```bash
curl -L -X PUT   -d 'v'  localhost:8001/v1/kv/k           # write
curl -L                  localhost:8001/v1/kv/k           # linearizable read
curl                     localhost:8001/v1/kv/k?stale=true # local read, may lag
curl -L -X PUT   -d 'new' 'localhost:8001/v1/kv/k?expect=v'  # CAS → 204, or 409 + current value
curl -L -X PUT   -d 'x'  'localhost:8001/v1/kv/k?absent=1'   # put-if-absent
curl -L -X PUT   -d 'x'  'localhost:8001/v1/kv/log?append=1' # atomic append
curl -L -X DELETE        localhost:8001/v1/kv/k
curl localhost:8001/v1/status     # role, term, leader, commit index
curl localhost:8001/metrics
```

### Go client

```go
c := client.New("127.0.0.1:8001", "127.0.0.1:8002", "127.0.0.1:8003")
c.Put("k", "v")
v, _ := c.Get("k")
err := c.CompareAndSwap("k", "v", "v2") // *client.ConflictError carries the current value
```

## How correctness is tested

Distributed systems are only as good as their failure testing. All of this
runs under `go test -race`:

* **Raft safety checker** — every node's applied log is cross-checked on every
  apply; any two nodes disagreeing on the command at an index fails the test.
  Also asserts at most one leader per term.
* **Failure scenarios** — leader crash & re-election, minority partition cannot
  commit, a *deposed leader's uncommitted entries are overwritten* on heal,
  full-cluster power-cycle (durability), lagging follower caught up via
  `InstallSnapshot`, pre-vote prevents disruptive rejoin, 10 % message loss +
  random latency + node churn with concurrent proposers.
* **WAL tests** — round trip, truncation, snapshot compaction, and a
  **torn-write** test that chops bytes off the log tail and verifies recovery.
* **Linearizability** — concurrent clients record a real-time history across a
  leader partition; a Wing–Gong checker (itself tested against a stale-read
  history it must reject) verifies the history is linearizable.
* **Exactly-once** — duplicate (client, seq) requests are executed once; a
  4-client CAS counter through **two leader crashes** ends with a value equal
  to the number of acknowledged increments (no lost or doubled updates).
* **End-to-end** — `scripts/demo.sh` runs real processes over real TCP with
  on-disk WALs and `kill -9`s the leader (also run in CI).

## Performance

Measured with `raftkv-bench` on an Apple M5 laptop, 3 nodes on localhost,
128 B values, durable fsync on every commit, 64 concurrent clients:

| Workload | Throughput | p50 | p99 |
|---|---|---|---|
| 50 % read / 50 % write | ~800 ops/s | 63 ms | 205 ms |
| 100 % write | ~660 ops/s | 78 ms | 253 ms |
| 1 client, 100 % write | 87 ops/s | 12 ms | 21 ms |

Group commit was the single biggest win: before batching, every proposal paid
its own fsync under the node lock (~160 ops/s, p50 390 ms). macOS `fsync` is a
full-device flush and is much slower than on Linux/NVMe, so treat these as a
conservative laptop baseline; reproduce with `raftkv-bench -h`.

## Design decisions & trade-offs

* **Reads go through the log** (simple, linearizable). `?stale=true` offers fast
  local reads. *ReadIndex / leader leases* would remove the log write for
  reads — a natural next step.
* **Exactly-once via sessions in the state machine**, not at the HTTP layer, so
  dedup state is replicated, survives leader change, and is included in
  snapshots. Assumes one outstanding request per client ID (the Go client
  enforces this).
* **Pre-vote + a "recently heard from leader" check** make elections stable
  under asymmetric partitions.
* **Fail-stop on storage errors**: if an fsync fails, the node panics rather
  than risk violating Raft's durability assumptions.
* **Snapshots are sent whole** (no chunking) and WAL records are JSON — chosen
  for debuggability over throughput.

## Limitations / roadmap

* Static membership (no joint-consensus reconfiguration yet).
* No ReadIndex / lease reads; no snapshot chunking; no TLS between nodes.
* WAL uses JSON encoding; a binary format would cut CPU and disk use.
* Dockerfile / compose file are provided but were not exercised in the
  development environment.

## Using this as your own project

The module path is a placeholder. After cloning:

```bash
OLD=github.com/YOUR_GITHUB_USERNAME/raftkv; NEW=github.com/<you>/raftkv
grep -rl "$OLD" . | xargs sed -i.bak "s#$OLD#$NEW#g" && find . -name '*.bak' -delete
```

## References

* Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014)
* Ongaro, *Consensus: Bridging Theory and Practice* (PhD thesis, 2014) — pre-vote, snapshots
* Wing & Gong, *Testing and Verifying Concurrent Objects* (1993) — linearizability checking

## License

MIT
