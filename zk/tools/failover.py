"""Failover time: how long the cluster is unavailable after the leader dies.

    python -m zk.tools.failover --servers 3 --runs 20
    python -m zk.tools.failover --servers 5 --runs 20

Each run:
  1. wait until the cluster is stable (one leader, everybody serving)
  2. a client connected to the other servers makes a write (warm-up)
  3. KILL the leader process (hard kill: no goodbye messages)
  4. measure
       (a) elected: time until a new leader is established (serving with
           a majority, as reported by the servers' status)
       (b) first write: time until the client's next write succeeds
  5. restart the killed server, wait until it has rejoined, repeat

It reports the median, the 95th percentile and the worst case over all
runs, and saves results/failover_<N>.json.
"""

import argparse
import asyncio
import json
import os
import statistics
import time

from zk.client import ZKClient
from zk.common.errors import ZKError
from zk.tools.bench import percentile
from zk.tools.local_cluster import LocalCluster


async def wait_new_leader(cluster, survivors, old_leader, t0):
    while True:
        leader = await cluster.stable_leader(survivors)
        if leader is not None and leader != old_leader:
            return time.perf_counter() - t0
        await asyncio.sleep(0.005)


async def first_write(zk, t0, run):
    i = 0
    while True:
        try:
            await zk.create(f"/failover/r{run}-{i}", b"x")
            return time.perf_counter() - t0
        except ZKError:
            i += 1
            await asyncio.sleep(0.005)


async def one_run(cluster, run):
    leader = await cluster.wait_stable()
    survivors = [sid for sid in cluster.alive() if sid != leader]
    zk = ZKClient(cluster.addresses(survivors), session_timeout_ms=10000,
                  retry_timeout=0.5, request_timeout=1.0, retry_delay=0.01)
    await zk.connect()
    try:
        await zk.ensure_path("/failover")
        await zk.create(f"/failover/warm{run}", b"x")
        t0 = time.perf_counter()
        cluster.kill(leader)
        elected, write = await asyncio.wait_for(asyncio.gather(
            wait_new_leader(cluster, survivors, leader, t0), first_write(zk, t0, run)), 30)
    finally:
        await zk.close()
    cluster.start(leader)
    await cluster.wait_stable()
    return leader, elected, write


def summary(values):
    ms = [v * 1000 for v in values]
    return {"median_ms": round(statistics.median(ms), 1), "p95_ms": round(percentile(ms, 95), 1),
            "max_ms": round(max(ms), 1), "min_ms": round(min(ms), 1)}


async def main_async(args):
    cluster = LocalCluster(args.servers, os.path.join("runs", f"failover{args.servers}"))
    cluster.start_all()
    runs = []
    try:
        await cluster.wait_stable()
        for run in range(1, args.runs + 1):
            try:
                leader, elected, write = await one_run(cluster, run)
            except (asyncio.TimeoutError, TimeoutError):
                print(f"run {run:2}: FAILED (no new leader in 30 s); crashed: "
                      f"{cluster.crashed()} - see {os.path.join(cluster.folder, 'logs')}")
                cluster.restart_crashed()
                for sid in cluster.config.servers:
                    if sid not in cluster.procs:
                        cluster.start(sid)
                await cluster.wait_stable()
                continue
            runs.append({"killed": leader, "elected_ms": round(elected * 1000, 1),
                         "first_write_ms": round(write * 1000, 1)})
            print(f"run {run:2}: killed leader S{leader}: new leader after "
                  f"{elected * 1000:6.0f} ms, first write after {write * 1000:6.0f} ms")
    finally:
        cluster.stop_all()
    result = {
        "servers": args.servers,
        "runs": runs,
        "elected": summary([r["elected_ms"] / 1000 for r in runs]),
        "first_write": summary([r["first_write_ms"] / 1000 for r in runs]),
        "when": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    if not runs:
        raise SystemExit("no successful runs")
    print(f"\n{args.servers} servers, {len(runs)} of {args.runs} runs succeeded:")
    for k in ("elected", "first_write"):
        s = result[k]
        print(f"  {k:12} median {s['median_ms']:6.0f} ms   p95 {s['p95_ms']:6.0f} ms   "
              f"worst {s['max_ms']:6.0f} ms")
    os.makedirs("results", exist_ok=True)
    out = os.path.join("results", f"failover_{args.servers}.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2)
    print(f"saved {out}")


def main():
    p = argparse.ArgumentParser(description="Measure leader failover time")
    p.add_argument("--servers", type=int, default=3)
    p.add_argument("--runs", type=int, default=20)
    asyncio.run(main_async(p.parse_args()))


if __name__ == "__main__":
    main()
