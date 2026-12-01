"""Consistency checker: did every server apply the same txns in the same order?

    python -m zk.tools.check                 # once
    python -m zk.tools.check --watch         # every second

Each server keeps a hash chain over the txns it applied:

    digest(n) = sha256(digest(n-1) | txn n)

so the digest at zxid Z summarises the *entire* history up to Z. The
checker fetches every server's recent (zxid, digest) pairs and reports a
problem if:

* two servers have different digests at the same zxid (they applied
  different histories - a safety violation), or
* two servers at the same last zxid have different trees, or
* a server's zxids are not strictly increasing.

A server that is behind is fine (it may still be catching up); it only
must agree with the others on everything it has.
"""

import argparse
import asyncio
import time
from dataclasses import dataclass, field

import grpc

from zk.common.config import ClusterConfig
from zk.common.zxid import zxid_str
from zk.proto import zk_pb2, zk_pb2_grpc


@dataclass
class Report:
    ok: bool = True
    problems: list = field(default_factory=list)
    compared_zxids: int = 0   # (pair, zxid) comparisons made

    def fail(self, text):
        self.ok = False
        self.problems.append(text)


def compare_histories(histories):
    """histories: HistoryResponse messages, one per live server."""
    report = Report()
    maps = {}
    for h in histories:
        zxids = list(h.zxids)
        if any(b <= a for a, b in zip(zxids, zxids[1:])):
            report.fail(f"S{h.server_id}: zxids are not strictly increasing")
        maps[h.server_id] = dict(zip(zxids, h.digests))
    for i, a in enumerate(histories):
        for b in histories[i + 1:]:
            common = maps[a.server_id].keys() & maps[b.server_id].keys()
            for z in sorted(common):
                report.compared_zxids += 1
                if maps[a.server_id][z] != maps[b.server_id][z]:
                    report.fail(f"S{a.server_id} and S{b.server_id} applied different "
                                f"histories up to {zxid_str(z)}")
                    break
            if a.last_applied_zxid == b.last_applied_zxid:
                if a.digest != b.digest:
                    report.fail(f"S{a.server_id} and S{b.server_id}: same zxid, different digest")
                if a.tree_digest != b.tree_digest:
                    report.fail(f"S{a.server_id} and S{b.server_id}: same zxid, different trees")
    return report


async def fetch(info):
    async with grpc.aio.insecure_channel(info.client_address) as channel:
        try:
            return await zk_pb2_grpc.AdminStub(channel).GetHistory(
                zk_pb2.HistoryRequest(), timeout=2.0)
        except grpc.aio.AioRpcError:
            return None


async def check_cluster(config, quiet=False):
    results = await asyncio.gather(*(fetch(i) for i in config.servers.values()))
    live = [h for h in results if h is not None]
    report = compare_histories(live)
    if not quiet:
        print(time.strftime("%H:%M:%S"))
        print(f"{'server':8}{'last zxid':14}{'digest':18}{'tree':18}{'history kept'}")
        for info, h in zip(config.servers.values(), results):
            if h is None:
                print(f"S{info.id:<7}DOWN")
                continue
            print(f"S{h.server_id:<7}{zxid_str(h.last_applied_zxid):14}{h.digest[:16]:18}"
                  f"{h.tree_digest[:16]:18}{len(h.zxids)} txns")
        if report.ok:
            print(f"CONSISTENT: {len(live)} servers agree "
                  f"({report.compared_zxids} zxid comparisons)")
        else:
            print("INCONSISTENT:")
            for p in report.problems:
                print("  -", p)
        print()
    return report


async def main_async(args):
    config = ClusterConfig.load(args.config)
    while True:
        report = await check_cluster(config)
        if not args.watch:
            return report.ok
        await asyncio.sleep(1.0)


def main():
    p = argparse.ArgumentParser(description="Cluster consistency checker")
    p.add_argument("--config", default="cluster.json")
    p.add_argument("--watch", action="store_true")
    try:
        ok = asyncio.run(main_async(p.parse_args()))
        raise SystemExit(0 if ok else 1)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
