# Day 3: Session expiry, watches, sync, client failover, recipes

Day 3 builds on Day 2 (`../day2`) and adds:

* **Session expiry**: followers report which sessions their clients used (inside the ZAB
  PING replies). The leader expires every session silent for longer than its timeout by
  replicating a `close_session` txn, so its ephemeral nodes vanish on every server at the
  same point in the history. A new leader restarts every session's clock, so sessions
  survive a leader crash.
* **Watches**: one-time watches on `get_data`, `exists` and `get_children`, delivered on an
  `Attach` stream. **Watch ordering** is guaranteed: every response carries `watch_seq`, and
  the client handles those events before it returns the response.
* **`sync`**: a no-op txn through ZAB. A read after `sync()` sees every write committed
  before it.
* **Client failover**: when its server dies or stops serving, the client moves to another
  server with the **same session**, and re-sends its watches. A server that is behind the
  client's `last_zxid` refuses it, so the client **never goes back in time**.
* **Recipes** (`zk/recipes`): `Lock`, `LeaderElection` (each waiter watches only its
  predecessor, so no herd effect), `GroupMembership`, `SharedConfig`, and self-re-arming
  `DataWatcher`/`ChildrenWatcher`.
* **DIFF sync**: a follower that is only a little behind gets just the txns it is missing
  instead of a full snapshot.
* Every server now stores the **same ctime/mtime** (the leader's clock is in the txn).

The full design is in `docs/Day3_Architecture.pdf` (source: `docs/Day3_Architecture.md`).

## Run it

All commands are run **from this `day3` folder**, with the virtual environment one level up:

```powershell
cd day3
..\.venv\Scripts\Activate.ps1          # or use ..\.venv\Scripts\python.exe everywhere
```

### Tests (82)

```powershell
python -m pytest -v
```

### A 3-server cluster

```powershell
python -m zk.server --id 1        # terminal 1
python -m zk.server --id 2        # terminal 2
python -m zk.server --id 3        # terminal 3
python -m zk.tools.status --watch # terminal 4
```

### Watches and sync

```powershell
python -m zk.tools.cli create /app hello
python -m zk.tools.cli --server 127.0.0.1:2182 get /app --watch   # waits for a change
python -m zk.tools.cli --server 127.0.0.1:2183 set /app world      # (another terminal) -> watch fires
python -m zk.tools.cli sync
```

`--server` picks the server to **start** on. The client still knows every server in
`--config` (default `cluster.json`) and fails over to them if that server dies. Add `--only`
to use that one server and nothing else (no failover).

### Client failover

```powershell
python -m zk.tools.cli --server 127.0.0.1:2181 shell
zk> create /mine x --ephemeral
# now press Ctrl+C in server 1's terminal
zk> ls /             # [session] SUSPENDED, then RECONNECTED on 2182 or 2183; /mine is still there
```

### Session expiry (interactive shell)

```powershell
python -m zk.tools.cli --session-timeout 3000 shell
zk> create /me here --ephemeral
zk> pause 5          # no heartbeats for 5 s -> the cluster expires the session
zk> ls /             # error: SessionExpiredError, and /me is gone everywhere
```

### Lock and leader election, live

```powershell
python -m zk.tools.contender --recipe lock --name A     # terminal 5: gets the lock
python -m zk.tools.contender --recipe lock --name B     # terminal 6: waits
```

Type `p` + Enter in A's terminal (pause = frozen process). About 3 s later B prints
`>>> GOT THE LOCK <<<`. Type `r` in A: it reports `LOST THE LOCK (session expired)`.
Use `--recipe election` the same way. Kill the server a contender uses (Ctrl+C in that
server's terminal): the contender prints `SUSPENDED`, then `RECONNECTED` on another server,
and keeps its place.

## Regenerating the gRPC code

`protoc` (grpcio-tools) is blocked by Windows Application Control on some machines, so the
project ships a pure-Python generator that builds the same descriptor:

```powershell
python -m zk.proto.gen
```
