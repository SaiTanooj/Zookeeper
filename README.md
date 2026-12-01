# ZooKeeper-style coordination service: final version

This is the final version of **Project 34** (Distributed Systems, Monsoon 2026) by
Gurudeepak Kondaveeti, Chaitanya K and T Sai Tanooj.

The code is Sai Tanooj's Day 4 code from the `chaitanya` branch (its `day4/` folder), moved to
the top level of the repository. The day-by-day history stays on the other branches:

| Branch | Contents |
|---|---|
| `guru` | Day 1: data tree, Fast Leader Election, liveness, client and tools |
| `tanooj` | Day 2: ZAB replication, durable storage, sessions |
| `chaitanya` | Days 3 and 4: watches, session expiry, client failover, recipes, evaluation |

The original proposal is `ZooKeeper_Go_Project_Writeup_v2.pdf`.

## Day 4: Fault injection, consistency checking, measurements, Docker, demo

Day 4 is the final version of the project. It contains everything from Days 1-3 (replication
with ZAB, storage, sessions and expiry, watches, sync, client failover, recipes) and adds:

* **Fault injection** (`zk/server/faults.py`): network partitions, extra delay on messages,
  lost election notifications. Tests control it directly; for real processes use
  `python -m zk.tools.faults` (through a new Admin RPC).
* **Consistency checker** (`python -m zk.tools.check`): every server keeps a hash chain over
  the txns it applied. The checker confirms that all servers have the same digest at every
  zxid they share, and identical trees when they are at the same zxid.
* **Measurements**: `zk.tools.bench` (latency p50/p95/p99 for create, setData, getData,
  sync+getData, plus write throughput) and `zk.tools.failover` (time to elect a new leader
  and to the first successful write after killing the leader, over 20 runs).
* **Scripted demo** (`zk.tools.demo`) of the three scenarios from the write-up: server
  failure, session expiry with the lock + leader-election recipes, and reconnection.
* **Docker**: `Dockerfile`, `docker-compose.yml` (3 servers), `docker-compose.5.yml` (5).
* **Guarantee tests**: linearizable writes, FIFO client order, read freshness, sync,
  no going back in time and watch ordering, several of them under injected failures.
* **Client list in the status table**: every server reports the clients attached to it
  (session id, name, address, how long attached, ephemeral nodes, watches), so you can see
  which client is on which server and watch the clients of a killed server move to the
  others with the same session ids.
* **Demo helpers**: `cli --server X` starts on X and still fails over to the other servers
  (`--only` turns failover off); `contender --server X` does the same, and
  `contender --do "p@60 r@69"` runs its commands on a schedule for scripted live demos.

The evaluation report is `docs/Day4_Evaluation.pdf` (source: `docs/Day4_Evaluation.md`).
Measured numbers are in `results/`.

### Run it

All commands are run **from the repository root**. Set up the virtual environment once:

```powershell
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Then activate it in each new terminal:

```powershell
.venv\Scripts\Activate.ps1          # or use .venv\Scripts\python.exe everywhere
```

| What | Command |
|---|---|
| All tests (94) | `python -m pytest -v` |
| The three demo scenarios | `python -m zk.tools.demo` |
| Latency + throughput, 3 / 5 servers | `python -m zk.tools.bench --servers 3` / `--servers 5` |
| Failover time, 20 runs | `python -m zk.tools.failover --servers 3 --runs 20` |
| Start a cluster by hand | `python -m zk.server --id 1` (2, 3 in other terminals) |
| Watch it (servers + connected clients) | `python -m zk.tools.status --watch` (`--no-clients` hides the client list) |
| Check consistency | `python -m zk.tools.check` |
| Partition / heal | `python -m zk.tools.faults isolate 1`, `python -m zk.tools.faults heal` |
| Lock / election live | `python -m zk.tools.contender --recipe lock --name A` |
| ... starting on a chosen server | `python -m zk.tools.contender --name A --server 127.0.0.1:2181` |
| ... with scheduled commands | `python -m zk.tools.contender --name A --do "s@10 p@20 r@28"` (p pause, r resume, s status, q quit; seconds after start) |
| CLI | `python -m zk.tools.cli shell` |
| CLI on a chosen server (fails over) | `python -m zk.tools.cli --server 127.0.0.1:2182 shell` (add `--only` for no failover) |
| 5 servers | add `--config cluster5.json` to every command (servers 1-5, ports 2181-2185) |
| Docker (if installed) | `docker compose up --build -d` |

The demo, benchmark and failover tools start their own servers on free ports, in
`runs/<name>/` (config, data and one log per server), so they never clash with a cluster you
started by hand.
