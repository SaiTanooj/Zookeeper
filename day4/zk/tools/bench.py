"""Latency benchmark (the measurements promised in the project write-up).

    python -m zk.tools.bench --servers 3 --ops 1000
    python -m zk.tools.bench --servers 5 --ops 1000
    python -m zk.tools.bench --config cluster.json      # an already running cluster

For each operation it sends `ops` requests one after another from one
client (so it measures latency, not queueing) and reports the median, 95th
and 99th percentile in milliseconds:

    create          new znode                    (write: goes through ZAB)
    set_data        100-byte update              (write)
    get_data        read                         (served locally)
    sync+get_data   sync, then read              (a read that is never stale)

Then it measures write throughput with several clients writing at once.

By default it starts its own cluster of real server processes (separate
ports and data folder under runs/) and connects the client to a FOLLOWER,
the usual case in a real cluster. Results go to results/bench_<N>.json
and are printed as a table.
"""

import argparse
import asyncio
import json
import os
import statistics
import time

from zk.client import ZKClient
from zk.common.config import ClusterConfig
from zk.tools.local_cluster import LocalCluster


def percentile(values, p):
    values = sorted(values)
    k = (len(values) - 1) * p / 100
    lo, hi = int(k), min(int(k) + 1, len(values) - 1)
    return values[lo] + (values[hi] - values[lo]) * (k - lo)


def summarize(samples):
    ms = [s * 1000 for s in samples]
    return {
        "n": len(ms),
        "mean_ms": round(statistics.fmean(ms), 3),
        "p50_ms": round(percentile(ms, 50), 3),
        "p95_ms": round(percentile(ms, 95), 3),
        "p99_ms": round(percentile(ms, 99), 3),
        "max_ms": round(max(ms), 3),
    }


async def timed(samples, coro_fn):
    t = time.perf_counter()
    await coro_fn()
    samples.append(time.perf_counter() - t)


async def latency(zk, ops, warmup):
    payload = os.urandom(100)
    await zk.ensure_path("/bench")
    await zk.create("/bench/item", payload)
    results = {}

    async def run(name, op):
        for i in range(warmup):
            await op(-1 - i)
        samples = []
        for i in range(ops):
            await timed(samples, lambda i=i: op(i))
        results[name] = summarize(samples)
        print(f"  {name:15} p50 {results[name]['p50_ms']:7.2f} ms   "
              f"p95 {results[name]['p95_ms']:7.2f} ms   p99 {results[name]['p99_ms']:7.2f} ms")

    async def sync_get(i):
        await zk.sync("/bench/item")
        await zk.get_data("/bench/item")

    await run("create", lambda i: zk.create(f"/bench/c{i}", payload))
    await run("set_data", lambda i: zk.set_data("/bench/item", payload))
    await run("get_data", lambda i: zk.get_data("/bench/item"))
    await run("sync+get_data", sync_get)
    return results


async def throughput(addresses, clients, seconds):
    zks = [ZKClient(addresses) for _ in range(clients)]
    for zk in zks:
        await zk.connect()
    await zks[0].ensure_path("/bench/tp")
    done = 0
    stop = time.perf_counter() + seconds

    async def writer(zk, k):
        nonlocal done
        i = 0
        while time.perf_counter() < stop:
            await zk.create(f"/bench/tp/w{k}-{i}", b"x")
            i += 1
            done += 1

    t = time.perf_counter()
    await asyncio.gather(*(writer(zk, k) for k, zk in enumerate(zks)))
    elapsed = time.perf_counter() - t
    for zk in zks:
        await zk.close()
    rate = done / elapsed
    print(f"  {clients} clients writing for {seconds:g} s: {rate:.0f} writes/s")
    return {"clients": clients, "seconds": round(elapsed, 2), "writes": done,
            "writes_per_s": round(rate, 1)}


async def main_async(args):
    cluster = None
    if args.config:
        config = ClusterConfig.load(args.config)
        addresses = [s.client_address for s in config.servers.values()]
        target_addresses = addresses
        n = len(addresses)
    else:
        n = args.servers
        cluster = LocalCluster(n, os.path.join("runs", f"bench{n}"))
        cluster.start_all()
        leader = await cluster.wait_stable()
        addresses = cluster.addresses()
        followers = [sid for sid in cluster.config.servers if sid != leader]
        target = leader if args.target == "leader" else followers[0]
        target_addresses = [cluster.address(target)]
        print(f"started {n} servers (leader S{leader}); client talks to "
              f"{'the leader' if args.target == 'leader' else 'a follower'} S{target}")
    try:
        print(f"latency, {args.ops} ops each, one client:")
        async with ZKClient(target_addresses) as zk:
            lat = await latency(zk, args.ops, args.warmup)
        print("throughput:")
        tp = await throughput(addresses, args.clients, args.seconds)
    finally:
        if cluster:
            cluster.stop_all()
    result = {"servers": n, "target": args.target, "ops": args.ops, "latency": lat,
              "throughput": tp, "when": time.strftime("%Y-%m-%d %H:%M:%S")}
    os.makedirs("results", exist_ok=True)
    out = os.path.join("results", f"bench_{n}.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2)
    print(f"saved {out}")


def main():
    p = argparse.ArgumentParser(description="Latency and throughput benchmark")
    p.add_argument("--servers", type=int, default=3, help="cluster size to start (3 or 5)")
    p.add_argument("--config", help="use this running cluster instead of starting one")
    p.add_argument("--ops", type=int, default=500)
    p.add_argument("--warmup", type=int, default=20)
    p.add_argument("--target", choices=["follower", "leader"], default="follower")
    p.add_argument("--clients", type=int, default=8, help="throughput: parallel writers")
    p.add_argument("--seconds", type=float, default=5.0, help="throughput: duration")
    asyncio.run(main_async(p.parse_args()))


if __name__ == "__main__":
    main()
