# raft-kv

A single-group Raft consensus module in Go, and a replicated key-value store on top of it. Nodes run in one process and talk over a simulated network that can cut links, split the cluster, drop messages and add delay, so every failure case is a unit test.

```
client ──► kv.Server.Execute ──► raft.Start ──► log ──► replicate to followers
              ▲                                              │
              └────────── result ◄── apply loop ◄── commit ◄─┘
```

## What is in it

| Package | What it does |
|---|---|
| `raft` | Leader election, log replication, commit index, persistence of term, vote and log, snapshots with log compaction, `InstallSnapshot` for followers that fall behind the compacted log |
| `raft` (storage) | `Storage` interface, an in-memory implementation, and a file-backed write-ahead log with optional fsync that drops a torn last record on restart |
| `simnet` | In-process network: per-link cuts, partitions into groups, random drops, random delay, message counters |
| `kv` | Replicated map with `Get`, `Put`, `Append` and `CAS`; client sessions so retried writes run once; automatic snapshots; a client that finds the leader by trying servers |

## How it works

**Election.** Followers wait a random 250 to 500 ms for a heartbeat. On timeout a node bumps its term, votes for itself and asks the others. A vote is granted only to a candidate whose log is at least as up to date. The term and vote are written to storage before the reply goes out, so a restarted node cannot vote twice in a term. A new leader appends a no-op in its own term; committing it commits everything before it.

**Replication.** Each follower has one replicator goroutine at a time. Proposals that arrive while an `AppendEntries` is in flight are batched into the next one. A rejected request carries the first index of the conflicting term, so the leader backs up one term per round trip rather than one entry. Commit advances only for entries of the leader's own term that a majority holds.

**Snapshots.** The state machine calls `Snapshot(index, data)`. The node drops the log up to `index` and stores the snapshot and the remaining tail in one storage call. When the leader needs an entry it no longer has, it sends the whole snapshot in one `InstallSnapshot` call. The follower keeps its own tail if it agrees with the snapshot's last entry, and discards its log otherwise.

**KV layer.** Every operation, reads included, is a log entry. The server registers a waiter for the index it got back from `Start` and answers when the apply loop reaches that index with the same client and sequence number. If a different command sits at that index, a new leader overwrote it, and the client is told to retry elsewhere. A leader cut off from a quorum cannot commit, so it cannot answer a read, and there are no stale reads. Writes carry `(clientID, seq)`; the server keeps the last result per client and replays it for a duplicate, so a write whose reply was lost runs once.

**Network.** `simnet.Call` checks the link when a message is sent and again when it arrives, so a partition that forms in flight still cuts the message. A handler runs on the caller's goroutine. Clients are not part of any partition group and can reach every node.

## Trade-offs and what is not implemented

- **No membership change.** The cluster size is fixed at start. Joint consensus and single-server changes are not built.
- **Reads go through the log.** Simple and linearizable, but every read costs a replicated entry. Leader leases and ReadIndex are not implemented.
- **No PreVote.** A node that was partitioned away keeps raising its term and forces a leader change when it returns. The cluster recovers; it is a hiccup that PreVote would avoid.
- **Whole-snapshot transfer.** `InstallSnapshot` sends the snapshot in one message with no chunking.
- **Session table is never pruned.** One entry per client ID stays in the state machine and in every snapshot.
- **Storage errors stop the process.** `FileStorage` panics on a failed write, on the view that a node which cannot persist its vote must not keep voting. It has no checksums, so a flipped bit in the middle of the file is not detected; only a torn tail is.
- **The log is not trimmed in the file between snapshots.** The WAL is rewritten only when a snapshot is taken.
- **The network is simulated.** There are no sockets and no serialisation of RPCs; messages are Go values. Latency numbers below show protocol cost, not wire cost.
- **Tests use real time.** Election timeouts are 250 to 500 ms, so the suite takes about 30 seconds and relies on a machine that is not starved.

## Run it

```
go vet ./...
go test -race -count=3 ./...                  # everything, three times
go test -race -count=12 -run 'Partition|Reelection|Churn|SnapshotInstall' ./raft/
make bench
```

Needs Go 1.27 or newer.

### What the tests check

| Test | Checks |
|---|---|
| `TestInitialElection` | One leader, and it stays leader with no failures |
| `TestOneLeaderPerTermUnderChurn` | Six rounds of killing the leader with 5% drops and delay; a sampler fails the run if two nodes ever lead the same term |
| `TestBasicReplication`, `TestConcurrentProposals` | Entries reach every node in the same order, including 200 proposals from four goroutines |
| `TestLeaderCrashAndReelection` | Crash the leader, a new one is elected, commits continue, the old leader restarts from its store and catches up |
| `TestRestartAllNodes`, `TestRestartFromSnapshot` | Every node crashes and restarts; committed entries survive, with and without snapshots |
| `TestMinorityPartitionCannotCommit` | Leader plus one follower cut off from three: the stranded proposal never commits, the majority elects a new leader and commits |
| `TestPartitionHealConverges` | After the heal, the old leader's uncommitted entries are overwritten and all five nodes hold the same log |
| `TestSnapshotInstallForLaggingFollower` | A follower offline for 80 commits catches up through `InstallSnapshot`, with the leader's log compacted |
| `TestUnreliableNetwork` | 15% drops plus delay, 40 commits, then convergence |
| `TestChaos` | Six seconds of random crashes, partitions and isolations under constant proposals; no index may ever commit two different commands |
| `TestFileStorage*` | Round trip, snapshot compaction on disk, torn tail dropped |
| `kv` tests | Put, Get, Append, CAS; 20% message loss with 40 appends that must land exactly 40 times; leader crash; an isolated leader refusing a read; snapshots bounding the log and surviving a restart; a lagging replica catching up |
| `TestLinearizableUnderFaults` | Five clients, 90 operations on three keys while leaders are cut off, nodes crash and messages drop. Each key's history goes through a Wing and Gong style checker (`kv/linear_test.go`). `TestCheckerRejectsStaleRead` proves the checker fails a stale read |

Result on the machine below: `go vet ./...` clean and `go test -race -count=3 ./...` passed (27 tests, 81 runs). The timing-sensitive partition, re-election, churn and snapshot tests also passed 12 repeats in a row under `-race` (60 runs).

## Measured results

Machine: Apple M1 Max, 10 cores, macOS, Go 1.27.1. In-process nodes, 128-byte commands, no race detector. Commands are in the `Makefile`.

**Commit latency**, one proposal at a time, from `Start` to the leader applying it (`go test -run xxx -bench CommitLatency -benchtime=3000x ./raft/`):

| Cluster | Link | p50 | p99 |
|---|---|---|---|
| 3 nodes | none (in-process) | 2.5 µs | 21.5 µs |
| 5 nodes | none (in-process) | 5.8 µs | 41.4 µs |
| 3 nodes | 0.5 ms each way | 1.23 ms | 1.30 ms |
| 5 nodes | 0.5 ms each way | 1.21 ms | 1.51 ms |

With a link delay the commit costs one round trip plus Go timer granularity, about 1.2 ms for a 1 ms round trip.

**Storage cost**, three nodes, no link delay:

| Storage | p50 | p99 |
|---|---|---|
| memory | 2.3 µs | 40.8 µs |
| file, no fsync | 16.7 µs | 66.8 µs |
| file, fsync on every write | 13.3 ms | 23.2 ms |

The fsync row is Go's `File.Sync` on macOS, which asks the drive to flush its cache, so it is far slower than a typical Linux server disk.

**Throughput** (`-bench Throughput -benchtime=20000x`), in-memory storage, no link delay:

| Cluster | Concurrent clients | Commits/s | Messages per commit |
|---|---|---|---|
| 3 nodes | 1 | 234,799 | 3.08 |
| 3 nodes | 16 | 290,867 | 1.36 |
| 3 nodes | 128 | 291,664 | 1.25 |
| 5 nodes | 1 | 120,718 | 6.66 |
| 5 nodes | 16 | 228,149 | 2.56 |
| 5 nodes | 128 | 249,212 | 2.33 |

Messages count every request and every reply on the simulated network. The drop from about 3 to about 1.25 per commit on three nodes is batching: proposals that arrive during an in-flight `AppendEntries` ride in the next one.

**End to end through the KV client** (`-bench Put -benchtime=20000x ./kv/`), three nodes, snapshots every 1000 entries: 228,592 puts/s with one client and 145,581 puts/s with 32 clients. The 32-client run is slower than the single client; I did not chase down why. The likely suspects are the waiter map and per-request timers, but that is a guess, not a measurement.

These are single runs on one laptop with the network cost removed, so read them as the cost of the protocol code, not as what a cluster over real links would do.
