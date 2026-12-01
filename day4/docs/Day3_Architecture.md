# ZooKeeper-Style Coordination Service in Python

## Day 3: Session Expiry, Watches, Sync, Failover and Recipes

Distributed Systems, Monsoon 2026 · Project 34

**Day 3 scope:** replicated session expiry, one-time watches with watch ordering, `sync`, client failover without going back in time, DIFF sync, and the lock, leader-election, group-membership and configuration recipes

---

[TOC]

---

# Chapter 1: What Day 3 Adds

## 1.1 What was missing after Day 2

After Day 2 every write was replicated and survived crashes, but a client that simply went silent kept its session (and its ephemeral nodes) forever, clients could not be notified of changes, a client was stuck on one server, and there were no recipes. Those are exactly the pieces the project's demonstrations need.

## 1.2 What works now

| Feature | Day 2 | Day 3 |
|---|---|---|
| Silent client | Session lives forever | Expired by the leader after its timeout |
| Ephemeral nodes | Removed on explicit close | Also removed on expiry, on every server at the same zxid |
| Leader crash | Sessions kept | Sessions kept, and their clocks restart (full timeout to reconnect) |
| Watches | None | One-time watches on getData, exists, getChildren |
| Watch ordering | - | Event always handled before any newer state is seen |
| Reading fresh data | Not possible | `sync()` then read |
| Server dies | Client fails | Client moves to another server, same session and watches |
| Going back in time | Possible after a move | Impossible: a server behind the client refuses it |
| Lagging follower rejoins | Always full snapshot | DIFF (only missing txns) when possible |
| ctime / mtime | Each server's own clock | Leader's clock, identical everywhere |
| Recipes | None | Lock, LeaderElection, GroupMembership, SharedConfig |

## 1.3 The plan, and where we are

| Day | Theme | Status |
|---|---|---|
| 1 | Data tree, leader election, client | Done |
| 2 | ZAB replication, storage, sessions | Done |
| **3** | **Session expiry, watches, sync, client failover, recipes** | **Done (this document)** |
| 4 | Fault injection, consistency checker, benchmarks, Docker, demo | Next |

## 1.4 Where the code is

Day 3 lives in `day3/`, a copy of Day 2 that was then extended. Run every Day 3 command from inside `day3/`.

---

# Chapter 2: Key Ideas in Plain Words

**Session timeout.** The longest a client may stay silent. The client asks for one, and the leader clamps it to `[min_session_timeout_ms, max_session_timeout_ms]` (200 ms to 60 s by default).

**Touch.** Any request from a client, including a heartbeat, "touches" its session on the server it is connected to.

**Expiry.** Only the leader decides that a session is dead. It does so by proposing a `close_session` txn, so the decision is part of the replicated history. Every server deletes the ephemeral nodes at the same point.

**Watch.** A one-time trigger a client leaves on a node when it reads it. The server that holds the watch notifies the client once, then forgets it.

**Attach stream.** A server-streaming RPC that a client keeps open on its server. Watch events come down this stream. Opening it is also how a client moves its session to a new server.

**watch_seq.** The number of watch events a server has pushed to a session so far. It is in every response.

**last_zxid.** The newest zxid a client has seen in any reply or event. A server that has not applied that zxid yet must not serve the client.

---

# Chapter 3: Architecture

## 3.1 One server

```
 clients                                                   other servers
    |  unary calls (reads, writes, sync, ping)                    |
    |  Attach stream  <---- watch events                          |
    v                                                             v
+------------------------- ZKServer (one asyncio loop) -------------------------+
|  ClientService ----reads----> DataTree        PeerService <---- ZAB stream     |
|      |   watch=True --------> WatchManager <-- fired by ZKDatabase._apply      |
|      |   writes/sync -------> submit_write --> Leader.propose / forward_write |
|      v                                                                        |
|  SessionTracker (touches) --- follower: drained into PING replies ----------> |
|                           --- leader: expires silent sessions (close_session)  |
+--------------------------------------------------------------------------------+
```

## 3.2 New and changed files

| File | What changed |
|---|---|
| `zk/proto/zk.proto` | `Attach` stream, `WatchEvent`, `Sync`, `watch` flag, `watch_seq`, `last_zxid`, `DIFF` |
| `zk/proto/gen.py` | **New.** Pure-Python replacement for `protoc` (blocked on our lab machines) |
| `zk/common/events.py` | **New.** `EventType`, `WatchEvent`, `KeeperState` |
| `zk/server/watch_manager.py` | **New.** Per-server watches, connections, `restore` after a move |
| `zk/server/session_tracker.py` | Touch reports, `expired()`, `reset_all()` |
| `zk/server/zab_leader.py` | Session expiry loop, DIFF sync, touch reports in PING |
| `zk/server/zab_follower.py` | DIFF handling, touch reports in PING replies |
| `zk/server/database.py` | Fires watches, `sync` txn, recent `history` for DIFF |
| `zk/server/client_service.py` | `Attach`, `Sync`, watch registration, session check, `watch_seq` |
| `zk/server/server.py` | `serving` property: closes client streams when it stops serving |
| `zk/server/processor.py`, `txn.py`, `datatree.py` | Leader time stamps, timeout clamping, `sync` |
| `zk/client/client.py` | Rewritten: Attach stream, watches, failover, listeners, `pause()` |
| `zk/recipes/*` | **New.** Lock, LeaderElection, GroupMembership, SharedConfig, watchers |
| `zk/tools/contender.py` | **New.** Interactive lock / election demo |
| `zk/tools/cli.py`, `status.py` | `--watch`, `sync`, `pause`; watch and client columns |

---

# Chapter 4: Session Expiry

## 4.1 Who knows that a client is alive?

A client talks to one server, often a follower, but only the leader may expire sessions. So followers report touches to the leader. The ZAB stream already carries a PING from the leader every 100 ms, and the follower already answers each one. Day 3 puts the list of sessions touched since the previous answer into the PING reply's payload:

```
client --Ping/any request--> follower: tracker.touch(sid)
leader --PING-->              follower
leader <--PING [sid1, sid2]-- follower   (tracker.drain_touched())
leader: tracker.touch_many([sid1, sid2])
```

## 4.2 Expiring

Every PING round (100 ms) the leader checks every session it knows, including sessions whose creation is still in flight (the shadow state of the request processor). If a session has been silent longer than its timeout, the leader proposes `close_session`. When that txn is applied on a server, the server deletes the session's ephemeral nodes, fires the matching watches, and tells the client through its Attach stream: `SESSION_EXPIRED`.

## 4.3 Leader changes

A new leader does not know when sessions were last touched, so it restarts every session's clock when it is established. A client therefore always gets a full timeout to find a new server after a leader crash. This is what ZooKeeper does too, and it is why a session survives a leader crash.

## 4.4 Requests from a dead session

Every request names its session, and the server checks that the session still exists. If it doesn't, the reply is `SESSION_EXPIRED`, and the client switches to the `EXPIRED` state for good.

---

# Chapter 5: Watches

## 5.1 Registering

`get_data(path, watch=fn)`, `exists(path, watch=fn)` and `get_children(path, watch=fn)` send the read with `watch=True`. The server answers from its tree and, in the same step with no `await` in between, records the watch. `get_data` and `get_children` on a missing node leave no watch. `exists` on a missing node does, and it fires when the node is created.

## 5.2 What fires

| Txn applied | Data watches (getData, exists) | Child watches (getChildren) |
|---|---|---|
| create `/a/b` | `/a/b`: NODE_CREATED | `/a`: NODE_CHILDREN_CHANGED |
| delete `/a/b` | `/a/b`: NODE_DELETED | `/a/b`: NODE_DELETED, `/a`: NODE_CHILDREN_CHANGED |
| set_data `/a/b` | `/a/b`: NODE_DATA_CHANGED | - |
| close_session | as delete, for each ephemeral node | as delete |

Watches fire inside `ZKDatabase._apply`, so they fire at exactly the same point in the history on every server.

## 5.3 Watch ordering

The guarantee is that a client sees the watch event before it can see any state that came after the change. Real ZooKeeper gets this for free from a single TCP connection. With gRPC, the Attach stream and each reply travel on different HTTP/2 streams, so the reply could overtake the event. The fix:

```
server: each pushed event gets seq = 1, 2, 3, ...
server: every reply carries watch_seq = events pushed to this session so far
client: before returning a reply, wait until events handled >= watch_seq
```

So by the time any reply reaches the application, every event the server had already produced has been delivered. The client also registers the callback before it sends the read, so an event that overtakes the reply is never lost.

## 5.4 Moving watches to a new server

When a client attaches to a new server, it sends the watches it still holds (data, exist and child lists) together with its `last_zxid`. The new server checks each one against its tree:

| Watch | Node now | Result |
|---|---|---|
| data | missing | fire NODE_DELETED |
| data | `mzxid > last_zxid` | fire NODE_DATA_CHANGED |
| exist | exists | fire NODE_CREATED |
| child | missing | fire NODE_DELETED |
| child | `pzxid > last_zxid` | fire NODE_CHILDREN_CHANGED |
| anything else | unchanged | register again |

When a follower installs a snapshot, the same comparison runs between the old tree and the new one, so watches are never silently lost during a resync.

---

# Chapter 6: sync and Read Freshness

Reads are served by the connected server, so they can be slightly stale. Every reply carries the server's applied zxid. `sync()` sends a no-op `sync` txn through ZAB. The server replies only once it has applied that txn, and because ZAB delivers txns in order, it has then applied every write committed before the sync. A read issued after `sync()` returns is therefore up to date. This follows the design in the project write-up: "sync is a no-op entry in the log".

---

# Chapter 7: Client Failover and "No Going Back in Time"

## 7.1 The client's states

```
           connect()
  None ---------------> CONNECTED <------------------+
                           |                         |  attached to another server
       server died /       |                         |  (listeners hear RECONNECTED)
       stopped serving     v                         |
                       SUSPENDED --------------------+
                           |
       cluster says        v
       session is gone   EXPIRED            close() -> CLOSED
```

## 7.2 Moving

When the Attach stream breaks, or a call fails at the network level, the client goes to SUSPENDED and tries the other servers (the failed one last) until one accepts its Attach. A server stops serving whenever it loses its leader, and it then closes every client's stream. That way clients leave a minority server instead of waiting on it.

**Which server.** The client is given the whole server list. By default (`shuffle=True`) it tries the servers in random order, both for the first connection and when it moves, so the clients of a dead server spread over the survivors instead of all landing on one. With `shuffle=False` it tries them in the given order. The CLI uses that for `--server X`: the list is X followed by the rest of the cluster, so the client starts on X and still fails over. `--only` passes X alone, which turns failover off. Nothing moves clients back when a server returns; like ZooKeeper, a client stays where it is until its server fails.

## 7.3 What is retried

| Call | On connection loss |
|---|---|
| Reads, `sync`, `Ping` | Retried on the new server (safe) |
| Writes | `ConnectionLossError`: the outcome is unknown |
| Any call that gets `NOT_READY` | Retried: nothing was changed |

A write whose reply was lost may or may not have happened. The recipes show how to recover (Chapter 9).

## 7.4 Never going back

Every Attach and every Connect carries the client's `last_zxid`. A server whose applied zxid is lower first waits up to 2 seconds to catch up. If it is still behind after that, it refuses with NOT_READY and the client tries another server. Since every reply and every event raises `last_zxid`, a client can never see an older state than one it has already seen.

---

# Chapter 8: DIFF Synchronization

On Day 2 a follower always got a full snapshot. Now every server keeps its recent committed txns in memory (`history`, 1000 by default), along with `history_start`, the zxid just before the oldest one kept. When a follower reports its newest zxid Z in FOLLOWERINFO:

* If Z is the leader's newest zxid, `history_start`, or any zxid in `history`, the leader sends `DIFF`, then the txns after Z as PROPOSALs, then one COMMIT.
* Otherwise the leader sends a SNAP. This covers a follower that is too far behind, and a follower that holds txns the leader never committed: the snapshot replaces its log.

A DIFF is safe because a zxid always names the same txn. Only one leader ever proposes in a given epoch, and it does so in order. So if the leader has Z, the follower's whole history is a prefix of the leader's.

---

# Chapter 9: Recipes

## 9.1 Lock and leader election: a fair queue

```
/locks/db/lock-3f2a...-0000000004   <- lowest number: holds the lock
/locks/db/lock-91bc...-0000000005   watches ...0004 only
/locks/db/lock-07de...-0000000007   watches ...0005 only
```

1. Create an EPHEMERAL + SEQUENTIAL child whose name contains a random id.
2. Read the children and sort them by sequence number. If ours is first, we hold the lock (or lead).
3. Otherwise call `exists(predecessor, watch=...)`. If it is already gone, go back to step 2. Otherwise wait for the watch.

Only the next contender wakes up when the holder leaves, so there is no herd effect. The tests check that each waiter holds exactly one watch. If the create's reply is lost (connection loss), the random id lets the contender find its own node instead of creating a second one.

If the holder's session expires, its node disappears everywhere and the next contender takes over. The old holder's client reports EXPIRED, so `Lock.is_held` and `LeaderElection.is_leader` become False and the `on_lost` callback runs.

## 9.2 Group membership and configuration

* `GroupMembership`: each member is an ephemeral child. `watch()` keeps a child watch armed and calls back with the member list after every change.
* `SharedConfig`: one znode. `set`, `get(fresh=True)` (sync then read), `update(fn)` (read-modify-write with a version check, retried on conflict), and `watch()` (a data watch that re-arms itself).

---

# Chapter 10: Tests

| File | Tests | What it checks |
|---|---|---|
| test_watches.py | 9 | Each watch type, fire-once, watch ordering, own writes, restore, no going back |
| test_sessions.py | 8 | Expiry, heartbeats via a follower, clamping, failover, leader crash, sync, DIFF/SNAP, same timestamps |
| test_recipes.py | 9 | Mutual exclusion, FIFO and no herd, timeout, expiry hand-over, election, group, config |
| Day 1 and Day 2 tests | 56 | Still pass unchanged |
| **Total** | **82** | `python -m pytest` in about 55 s |

---

# Chapter 11: Problems We Hit and How We Fixed Them

**1. `protoc` was blocked.** Windows Application Control refused to load grpcio-tools' native DLL. **Fix:** `zk/proto/gen.py` parses our `.proto` (a simple subset) and builds the FileDescriptorProto in pure Python. We checked that it produces exactly the same descriptor as `protoc` produced for the Day 2 proto.

**2. Replies overtaking watch events.** gRPC uses separate HTTP/2 streams, so ordering across them is not guaranteed. **Fix:** `watch_seq` (Chapter 5.3).

**3. A read cancelled by its own expiry.** When a resumed client learned that its session had expired, it closed its channel, and a read already in flight failed with `CancelledError` instead of an RPC error. **Fix:** the client treats that as connection loss and reports `SessionExpiredError`.

**4. Different timestamps on different servers.** `ctime` and `mtime` came from each server's own clock. **Fix:** the leader puts its time in the txn.

**5. DIFF for a follower at zxid 0.** A brand-new follower always got a snapshot, because zxid 0 was not "in" the history. **Fix:** `history_start`.

**6. A CLI client pinned to one server could not fail over.** `cli --server X` gave the client a list containing only X, so when X died the client kept retrying it until its session expired. **Fix:** `--server X` now means "start on X": the client gets X first and the rest of the cluster after it (`shuffle=False`). The old behaviour is still available with `--only`.

**7. Windows "Access is denied" when saving files.** Another program (an antivirus scanner or the search indexer) briefly holding the epoch file made `os.replace` fail and crashed a server. **Fix:** `zk/common/fsutil.atomic_replace` retries for up to 1 s.

---

# Chapter 12: Limits and Day 4

| Simplification | Why it is acceptable |
|---|---|
| Writes are not retried automatically after connection loss | Same as ZooKeeper; the recipes handle it |
| Watches live only on the client's current server | Same as ZooKeeper; they move with the client |
| No TRUNC: a follower with extra txns gets a SNAP | Same result, just more data on the wire |

Day 4 adds fault injection (partitions, delays, lost messages), a consistency checker, latency and failover measurements, Docker files, and a scripted demo.

---

# Appendix A: Glossary

| Term | Meaning |
|---|---|
| Attach | The client's long-lived stream for watch events; also moves a session |
| watch_seq | Number of events a server has pushed to a session; in every reply |
| last_zxid | Newest zxid the client has seen |
| DIFF | Sync by sending only the missing txns |
| Herd effect | Every waiter waking up at once; avoided by watching only the predecessor |
