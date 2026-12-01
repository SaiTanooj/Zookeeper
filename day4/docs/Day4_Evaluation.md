# ZooKeeper-Style Coordination Service in Python

## Day 4: Fault Injection, Consistency Checking and Evaluation

Distributed Systems, Monsoon 2026 · Project 34

**Day 4 scope:** fault injection, a consistency checker, tests for every promised guarantee, latency and failover measurements for 3 and 5 servers, Docker files, and the scripted demo of the three failure scenarios

---

[TOC]

---

# Chapter 1: Summary

## 1.1 What the project delivers

| Promised in the write-up | Where | Status |
|---|---|---|
| 3 to 5 server ensemble, survives f failures out of 2f+1 | Days 1-2 (FLE + ZAB) | Done |
| create, delete, exists, getData, setData, getChildren, sync | Days 1-3 | Done |
| Version checks; persistent, ephemeral, sequential nodes | Days 1-2 | Done |
| One-time watches on getData, exists, getChildren | Day 3 | Done |
| Leader turns requests into idempotent txns | Day 2 | Done |
| Sessions, heartbeats, replicated session expiry | Days 2-3 | Done |
| Client failover without going back in time | Day 3 | Done |
| Lock and leader-election recipes (no herd effect) | Day 3 | Done |
| Stretch: configuration and group-membership recipes | Day 3 | Done |
| Stretch: snapshots for state transfer | Days 2-3 (SNAP + DIFF) | Done |
| Fault-injection harness, zxid-sequence checker | Day 4 | Done |
| Latency (p50/p95/p99) for 3 and 5 servers | Day 4 | Done, Chapter 6 |
| Failover time over 20 runs | Day 4 | Done, Chapter 7 |
| Demo: server failure, session expiry, reconnection | Day 4 | Done, Chapter 8 (scripted, and live in several terminals) |
| Which client is on which server | Day 4 | Done: client list in the status table (Chapter 8.5) |
| Docker / Docker Compose | Day 4 | Files written; Docker was not installed on our test machine |

**One design change from the write-up.** The write-up planned Raft and Go. We built the service in Python (asyncio + gRPC) and replicated it with ZooKeeper's own protocols: Fast Leader Election and ZAB. Every guarantee in the write-up still holds, with ZAB's zxid in place of the Raft log index.

## 1.2 Headline numbers (one Windows laptop, 12 logical CPUs, all servers on the same machine)

| | 3 servers | 5 servers |
|---|---|---|
| getData p50 / p99 | 1.9 / 3.7 ms | 1.8 / 3.8 ms |
| setData p50 / p99 | 8.1 / 16.9 ms | 8.8 / 18.4 ms |
| sync + getData p50 / p99 | 8.9 / 20.6 ms | 10.3 / 18.1 ms |
| New leader after killing the leader (median / worst of 20) | 274 / 305 ms | 290 / 338 ms |
| First successful write after the kill (median / worst of 20) | 273 / 308 ms | 287 / 342 ms |
| Tests | 94 passing | |

---

# Chapter 2: Fault Injection

## 2.1 What can be broken

Every server has a `FaultInjector` (`zk/server/faults.py`):

| Fault | Effect |
|---|---|
| `blocked = {peers}` | Nothing passes between this server and those peers. A partition `{1} \| {2,3}` blocks 2 and 3 on S1, and 1 on S2 and S3 |
| `delay_ms` (+ `delay_peers`) | Messages this server sends to those peers arrive later, but in the same order |
| `drop_rate` | That fraction of election notifications is lost |

## 2.2 How a partition looks to the protocols

* **Election notifications** to or from a blocked peer are dropped.
* **A ZAB stream** stops delivering anything, in both directions, from the first blocked message onward. ZAB assumes FIFO channels like TCP, so a stream that skipped some messages and then carried on would be a broken channel that real networks don't produce. A cut stream instead goes silent until its timeout closes it, just like a TCP connection over a dead link.
* **Forwarded writes** to a blocked leader fail with CONNECTION_LOSS.

The leader now also drops any follower that has been silent longer than `sync_limit` (`init_limit` while it is still syncing), the way ZooKeeper does.

## 2.3 Using it

* **In tests:** `partition(servers, [1], [2, 3])`, `heal(servers)`, or `server.faults.configure(...)`.
* **With real processes:** the Admin RPC on the client port, through `python -m zk.tools.faults partition 1 2,3`, `isolate 2`, `delay 3 300 --to 1`, `drop 0.4`, `heal`. The status table shows the active faults in a `faults` column.

---

# Chapter 3: The Consistency Checker

## 3.1 A hash chain over the history

Every server keeps a running digest of every txn it applies:

```
digest(0) = ""
digest(n) = sha256( digest(n-1) | json(txn n) )      (first 32 hex chars)
```

The digest at zxid Z depends on every txn up to Z and on their order. So two servers with the same digest at Z have applied exactly the same history up to Z. Each server keeps its recent `(zxid, digest)` pairs, and snapshots carry the digest so that it survives restarts and SNAP syncs. A DIFF-synced follower computes the chain itself, and it matches because it applies the same txns.

## 3.2 What the checker verifies

`python -m zk.tools.check` (and `check_consistency()` in the tests) fetches every server's history through the Admin RPC and reports a problem if:

1. two servers have different digests at a zxid they both applied (they applied different histories), or
2. two servers at the same last zxid have different digests, or different **tree digests** (a hash of every node's path, data and full stat, plus the session table), or
3. a server's zxids are not strictly increasing.

A server that is behind is fine. It only has to agree with the others on everything it has. This is the "checker that confirms every server applied the same sequence of zxids" promised in the write-up.

---

# Chapter 4: The Guarantees and Their Tests

| Guarantee (from the write-up) | How it is achieved | Tests |
|---|---|---|
| **Linearizable writes**: one total order, applied identically everywhere | Every write goes through the leader and gets a zxid; ZAB commits in zxid order | `test_linearizable_writes_one_order_everywhere` (5 servers, 50 concurrent sequential creates: numbers 0-49 with no gap or duplicate, identical digests); `test_random_failures_keep_every_server_consistent` |
| **FIFO client order** | One request at a time per client, increasing xid | `test_fifo_order_holds_across_a_leader_crash`; `test_requests_run_in_the_order_they_were_made` |
| **Read freshness**: a reply reflects every write up to the server's applied zxid; every reply carries that zxid | Reads come from the applied tree; `zxid` field in every reply | `test_read_reply_reflects_everything_up_to_its_zxid` |
| **sync** | No-op txn through ZAB; reply after it is applied | `test_sync_sees_writes_committed_through_another_server`; `test_sync_then_read_sees_every_earlier_write` |
| **No going back in time** | Attach/Connect carry `last_zxid`; a server behind waits, then refuses | `test_no_going_back_in_time_with_a_lagging_server` (a really lagging server, delayed 350 ms); `test_server_behind_the_client_refuses_it` |
| **Watch ordering** | `watch_seq` in every reply; the client handles those events first | `test_watch_fires_before_the_client_sees_newer_state`; `test_own_write_fires_own_watch_before_returning` |

## 4.1 Tests under injected failures

| Test | Fault | Checked |
|---|---|---|
| `test_partitioned_leader_is_replaced_and_rejoins` | Leader cut off | Majority elects a new leader, writes continue, old leader rejoins and catches up, checker passes |
| `test_minority_write_is_discarded_once_the_majority_moved_on` | Leader cut off, client writes to it | Write fails for the client and never appears anywhere |
| `test_unacknowledged_write_may_survive_but_servers_always_agree` | Same, healed before the majority elects | The write is on every server or on none, and the checker passes (see 4.2) |
| `test_partitioned_follower_catches_up_after_heal` | Follower cut off | It catches up by DIFF |
| `test_slow_follower_lags_but_stays_consistent` | 300 ms delay to one follower | It lags, then converges |
| `test_election_survives_lost_notifications` | 40% of votes lost, 5 servers | A leader is still elected |
| `test_random_failures_keep_every_server_consistent` | Leader crash + restart, 2-of-5 partition, follower crash + restart, under load from 3 writers | Every acknowledged write is on all 5 servers, and the checker passes |

## 4.2 An interesting case: an unacknowledged write that survives

The old leader logs a write, gets cut off, and cannot commit it, so the client is told CONNECTION_LOSS. If the network heals *before* the other servers elect a new leader, the old leader still has the newest log. It can win the election and then commits the write. ZooKeeper allows exactly this: CONNECTION_LOSS means "the outcome is unknown", not "it failed". What must never happen is servers disagreeing, and the test checks that the write ends up on all servers or on none. If the majority has already elected a leader of a newer epoch, the old write is always discarded: the old leader rejoins as a follower and gets a SNAP that replaces its log.

## 4.3 Test count

| Day | New tests | Total |
|---|---|---|
| 1 | Data tree, election, client | 32 |
| 2 | Replication, storage, processor | 56 |
| 3 | Watches, sessions, recipes | 82 |
| 4 | Faults (8), guarantees (4) | **94** |

The full suite takes about 75-90 s: `python -m pytest`.

---

# Chapter 5: Measurement Setup

* One Windows 11 laptop, Intel 12 logical CPUs, an SSD, Python 3.14. **All servers and the client run on the same machine**, so the network round trip is under 0.1 ms and the numbers mostly show CPU and disk costs.
* Real processes: each server is its own `python -m zk.server` process, started by the tool on free ports with its own data folder under `runs/`.
* Default timing: PING every 100 ms, `sync_limit` 500 ms, FLE `finalize_wait` 200 ms.
* Every write is fsync'ed to the transaction log before it is ACKed: on the leader, and on each follower.

---

# Chapter 6: Operation Latency

`python -m zk.tools.bench --servers N --ops 1000`: one client, connected to a **follower** (the common case), sends 1000 requests of each kind one after another, after 20 warm-up requests.

## 6.1 Results (milliseconds)

| Operation | 3 servers p50 | p95 | p99 | 5 servers p50 | p95 | p99 |
|---|---|---|---|---|---|---|
| create | 3.4 | 11.1 | 13.8 | 7.4 | 10.8 | 14.2 |
| setData | 8.1 | 12.6 | 16.9 | 8.8 | 11.6 | 18.4 |
| getData | 1.9 | 2.7 | 3.7 | 1.8 | 2.7 | 3.8 |
| sync + getData | 8.9 | 14.0 | 20.6 | 10.3 | 13.4 | 18.1 |

Write throughput, 8 clients writing at once for 5 s: **418 writes/s** with 3 servers, **150 writes/s** with 5.

Raw data: `results/bench_3.json`, `results/bench_5.json`.

## 6.2 What the numbers say

* **Reads are about 4 times faster than writes**, as the write-up expected: a read is answered from the follower's own memory (one gRPC round trip), while a write goes follower → leader → PROPOSAL to every follower → fsync on a majority → COMMIT → applied back on our follower.
* **sync + getData costs about as much as a write**, because sync is a no-op write through ZAB. That is the price of a read that can never be stale. Plain reads are the fast path.
* **Writes are dominated by fsync.** Each server fsyncs every txn to its log (a few ms on Windows), and the leader needs its own fsync plus a majority of follower fsyncs. With 3 servers the create median (3.4 ms) came out lower than setData (8.1 ms). We did not investigate why; the p95 and p99 of the two are close, and with 5 servers the medians are close too.
* **5 servers vs 3:** latency hardly changes, because a majority (3 of 5) answers about as fast as 2 of 3. Throughput drops, though: with every server on one laptop, 5 processes compete for the same CPU and disk, and the leader sends twice as many PROPOSALs and COMMITs. On separate machines the difference would be much smaller.
* **One Python process per server** is the bottleneck for throughput. No batching (one fsync per txn) and JSON txn encoding keep the code simple and readable, at the cost of speed.

---

# Chapter 7: Failover Time

`python -m zk.tools.failover --servers N --runs 20`. Each run waits for a stable cluster, warms up a client connected to the *other* servers, **hard-kills the leader process**, and measures (a) the time until a new leader is established, meaning it is serving with a majority, according to the servers' status, and (b) the time until the client's next write succeeds. Then it restarts the killed server, waits for it to rejoin, and starts the next run.

## 7.1 Results (milliseconds, 20 runs each)

| | 3 servers median | p95 | worst | 5 servers median | p95 | worst |
|---|---|---|---|---|---|---|
| (a) New leader established | 274 | 299 | 305 | 290 | 336 | 338 |
| (b) First successful write | 273 | 306 | 308 | 287 | 337 | 342 |

All 40 runs succeeded. Raw data, per run: `results/failover_3.json`, `results/failover_5.json`.

## 7.2 Where the ~280 ms goes

| Step | Time |
|---|---|
| Followers notice the leader is gone | ~0-10 ms: the killed process's TCP connections reset, so the ZAB stream fails at once (if the machine itself died, detection would take up to `sync_limit` = 500 ms) |
| Fast Leader Election: exchange votes, then wait `finalize_wait` for a better vote | ~200-230 ms (`finalize_wait` = 200 ms is most of it) |
| ZAB discovery + sync (DIFF of 0 txns) + establish | ~10-30 ms |
| Client: reconnect + retry the write | ~5-20 ms (a few ms after (a); in a few runs (b) is even slightly *below* (a), because (a) is found by polling every server's status, which itself takes a few ms) |

Both results are **well under a second**, as the write-up expected. The biggest single cost is FLE's `finalize_wait`. Lowering it would speed up failover, at the risk of more split votes on a slow network.

---

# Chapter 8: The Three Demonstrations

`python -m zk.tools.demo` runs all three scenarios on real processes and narrates them. Below is the output of a real run (shortened; the times are from that run).

## 8.1 Server failure

```
[  0.84s] KILLING the leader S3 (hard kill)
[  1.10s] new leader S2 elected after 259 ms
[  1.62s] a write succeeds on the new leader (4 ms)
[  1.62s] all committed data is still there: 11 znodes under /demo1
[  1.63s] restarting S3: it recovers from its disk and syncs with S2
[  2.71s] KILLING the follower S1
[  3.73s] writes still work with 2 of 3 servers (a majority)
[  4.85s] S1 restarted and back in sync
```

## 8.2 Session expiry, with the lock and leader-election recipes

```
[  4.93s] A holds the lock and leads (timeout 2000 ms)
[  5.45s] B waits: lock holder = A, leader = A
[  5.45s] A FREEZES now (no heartbeats, like a long GC pause)
[  6.95s] B GOT THE LOCK   (the timeout counts from A's last heartbeat)
[  6.95s] B IS THE LEADER now: leader = B
[  6.96s] A's session and ephemeral nodes are gone on every server: True
[  6.96s] A wakes up -> A's client reports: EXPIRED
[  6.96s]   A: I LOST THE LOCK / I AM NO LONGER THE LEADER
[  7.27s]   A gets SessionExpiredError
```

## 8.3 Reconnection

```
[  7.32s] client: session 0x3e64... on S3, owns /demo3/eph, watches /demo3/config
[  7.32s] KILLING S3, the client's server
[  7.33s]   client reports: SUSPENDED, then RECONNECTED (another server)
[  7.33s] client moved after 10 ms, same session: True
[  7.33s] ephemeral node survived: True
[  7.35s]   WATCH FIRED: NODE_DATA_CHANGED /demo3/config
```

## 8.4 Afterwards

```
CONSISTENT: 3 servers agree (120 zxid comparisons)
```

The same scenarios can be shown by hand: run the servers in separate terminals, the `contender` tool for the lock and the election, `cli shell` with `pause`, and the status table. See the README.

## 8.5 Live run in separate terminals, with the client list

We also ran all three scenarios as separate processes, each in its own terminal: three servers, the status table, five lock contenders, and a script that typed the commands and crashed servers (`Stop-Process -Force` on the server's process). The contenders were placed **2 / 2 / 1** with `--server` (A, B on S1; C, D on S2; E on S3), and the scheduled commands (`--do`) froze A at the right moment.

The status table now ends with the clients attached to each server. Each server reports them from its open watch streams (`ClientInfo` in `StatusResponse`):

```
connected clients: 4
  server  session             name            address           attached  timeout  ephemerals  watches
  S1      0x1bda6489bf0639b0  lock B          127.0.0.1:62477   85.5s     3000     1           0
  S1      0x3401b3431652a4fd  lock D          127.0.0.1:62487   85.4s     3000     1           1
  S1      0x0b4ba9d0f9afd00e  lock C          127.0.0.1:62488   85.4s     3000     1           1
  S2      0x282be625e636ef3b  lock E          127.0.0.1:62479   85.5s     3000     1           1
```

What the run showed (client sessions by their last four hex digits):

| Time | Event | Clients afterwards |
|---|---|---|
| start | S3 leads | A `0670`, B `39b0` on S1 · C `d00e`, D `a4fd` on S2 · E `ef3b` on S3 |
| +20 s | **S1 (2 clients, a follower) crashed** | A and B on S3 with the **same sessions**; C, D, E did not move. All 5 lock nodes kept; A still holds the lock |
| +27 s | S1 restarted | S1 has 0 clients: nobody moves back |
| +38 s | **Leader S3 crashed**, S2 elected (epoch 2) | All 5 clients reconnected (followers drop clients while there is no leader), same sessions |
| +51 s | Follower S3 crashed, then restarted | Writes continued with 2 of 3; `check`: CONSISTENT |
| +68 s | **A frozen**; its session expired 3 s later (+71 s) | 4 sessions; A's lock node gone on every server; B got the lock, A got SessionExpiredError |

Two details are worth noting. When a follower dies, only its own clients move. When the leader dies, every client moves, because the remaining servers stop serving until the new leader is established. And each client picks its next server at random, independently, so two clients of the same dead server can end up on the same survivor (here both went to S3).

---

# Chapter 9: Docker

| File | Purpose |
|---|---|
| `Dockerfile` | `python:3.12-slim` + grpcio + protobuf + `zk/` |
| `docker-compose.yml` | 3 servers `zk1`-`zk3`, a data volume each, client ports 2181-2183 published |
| `docker-compose.5.yml` | 5 servers, ports 2181-2185 |
| `cluster.docker.json`, `cluster5.docker.json` | Same ports, host names `zkN` |

Inside Docker the servers listen on `0.0.0.0` (new `--bind` option) and find each other by service name. The tools on the host keep using `cluster.json`, because the published ports are the same. Crash a server with `docker compose kill zk1` and bring it back with `docker compose start zk1`.

*Docker was not installed on the machine used for the measurements, so the compose files have not been run there. The servers inside use exactly the same code and command line as the tested local processes.*

---

# Chapter 10: Problems We Hit and How We Fixed Them

**1. Windows "Access is denied" when saving files.** During the 5-server failover runs, one server crashed on `os.replace(epoch.json.tmp, epoch.json)`: another program (an antivirus scanner or the search indexer) had the file open for a moment. **Fix:** `zk/common/fsutil.atomic_replace` retries for up to 1 s. It is used for the epoch file, snapshots and log rewrites, and the fix is also in Day 3. The failover tool now also reports runs where a server crashed instead of waiting forever.

**2. Delays longer than `sync_limit` look like a dead leader.** An 800 ms delay meant the first PING after the delay started arrived 800 ms late, so the follower decided the leader was gone. That is correct behaviour; the lagging-server test now uses 350 ms.

**3. A test that was wrong about ZAB.** We first asserted that a write to a cut-off leader "never commits". It sometimes did, which is legal (Chapter 4.2). The test is now two tests that state the real rule.

**4. Stale streams.** Dropping individual messages from a ZAB stream would break its FIFO assumption. A partition therefore cuts the whole stream until its timeout (Chapter 2.2).

**5. A CLI client pinned to one server could not fail over.** `cli --server X` gave the client a list containing only X, so when X died during a manual demo the client kept retrying it until its session expired. **Fix:** the client takes a `shuffle` flag. `--server X` now passes X first and the rest of the cluster after it, in that order, so the client starts on X and still fails over; `--only` keeps the old one-server behaviour. The same fix is in Day 3.

**6. Not knowing which client is where.** The status table only counted clients per server, so a live demo could not show *which* clients moved. **Addition:** clients send an optional name in `AttachRequest`, and every server reports its attached clients (`ClientInfo`: session, name, address, time attached, timeout, ephemeral nodes, watches) in its status. The status tool prints them under the server table.

---

# Chapter 11: Limits

| Limit | Comment |
|---|---|
| All measurements on one machine | Network latency is not part of the numbers; CPU and disk contention is |
| One fsync per txn, JSON encoding, one Python process per server | Simple and readable; batching would raise throughput a lot |
| Clients cut off from their server are not simulated separately | It looks the same as the server dying (tested by killing servers) |
| No TRUNC (a follower with extra txns gets a full SNAP) | Correct, only more data on the wire |
| Out of scope (as in the write-up) | ACLs, multi-op transactions, observers, quotas, dynamic reconfiguration |

---

# Appendix A: Commands

| What | Command (from `day4/`) |
|---|---|
| All tests | `python -m pytest -v` |
| Demo | `python -m zk.tools.demo` |
| Latency, 3 / 5 servers | `python -m zk.tools.bench --servers 3` / `--servers 5` |
| Failover, 20 runs | `python -m zk.tools.failover --servers 3 --runs 20` |
| Consistency check | `python -m zk.tools.check` |
| Faults | `python -m zk.tools.faults isolate 1` · `heal` |
| Status, with the client list | `python -m zk.tools.status --watch` (`--no-clients` to hide it) |
| Client on a chosen server | `python -m zk.tools.cli --server 127.0.0.1:2182 shell` (fails over; `--only` does not) |
| Contender on a chosen server, scripted | `python -m zk.tools.contender --name A --server 127.0.0.1:2181 --do "p@60 r@69"` |
| 5 servers | add `--config cluster5.json` to every command |
