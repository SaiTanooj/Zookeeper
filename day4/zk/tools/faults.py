"""Inject network faults into a running cluster (real processes).

    python -m zk.tools.faults partition 1 2,3    # S1 | S2,S3 (S1 is cut off)
    python -m zk.tools.faults isolate 2          # same as: partition 2 <everyone else>
    python -m zk.tools.faults delay 3 300        # S3's messages arrive 300 ms late
    python -m zk.tools.faults delay 3 300 --to 1 #   ... only those to S1
    python -m zk.tools.faults drop 0.5           # every server loses 50% of its votes
    python -m zk.tools.faults heal               # back to normal
    python -m zk.tools.faults show

Uses the Admin service (same port as clients). See zk/server/faults.py for
what each fault does to the protocols.
"""

import argparse
import asyncio

import grpc

from zk.common.config import ClusterConfig
from zk.proto import zk_pb2, zk_pb2_grpc


def ids(text):
    return [int(x) for x in text.replace("S", "").split(",") if x]


async def set_faults(info, **kw):
    async with grpc.aio.insecure_channel(info.client_address) as channel:
        try:
            return await zk_pb2_grpc.AdminStub(channel).SetFaults(
                zk_pb2.FaultConfig(**kw), timeout=2.0)
        except grpc.aio.AioRpcError as e:
            print(f"S{info.id}: unreachable ({e.code().name})")
            return None


async def get_status(info):
    async with grpc.aio.insecure_channel(info.client_address) as channel:
        try:
            return await zk_pb2_grpc.ZooKeeperStub(channel).GetStatus(zk_pb2.Empty(), timeout=2.0)
        except grpc.aio.AioRpcError:
            return None


async def run(args):
    config = ClusterConfig.load(args.config)
    servers = config.servers
    plan = {}  # sid -> FaultConfig kwargs

    if args.cmd in ("partition", "isolate"):
        if args.cmd == "isolate":
            groups = [ids(args.group)]
        else:
            groups = [ids(g) for g in args.groups]
        member = {sid: set(g) for g in groups for sid in g}
        if args.cmd == "isolate" or len(groups) == 1:
            rest = [sid for sid in servers if sid not in member]
            for sid in rest:
                member[sid] = set(rest)
        for sid in servers:
            plan[sid] = {"blocked": [p for p in servers if p not in member[sid]]}
    elif args.cmd == "delay":
        plan[args.server] = {"delay_ms": args.ms, "delay_peers": ids(args.to or "")}
    elif args.cmd == "drop":
        plan = {sid: {"drop_rate": args.rate} for sid in servers}
    elif args.cmd == "heal":
        plan = {sid: {} for sid in servers}

    for sid, kw in plan.items():
        await set_faults(servers[sid], **kw)
    for info in servers.values():
        st = await get_status(info)
        print(f"S{info.id}: " + ("DOWN" if st is None else f"{st.state:10} faults: {st.faults}"))


def main():
    p = argparse.ArgumentParser(description="Network fault injection")
    p.add_argument("--config", default="cluster.json")
    sub = p.add_subparsers(dest="cmd", required=True)
    part = sub.add_parser("partition", help="split the cluster: groups like 1 2,3")
    part.add_argument("groups", nargs="+")
    iso = sub.add_parser("isolate", help="cut one server (or group) off from the rest")
    iso.add_argument("group")
    d = sub.add_parser("delay", help="slow down one server's outgoing messages")
    d.add_argument("server", type=int)
    d.add_argument("ms", type=int)
    d.add_argument("--to", help="only to these peers, e.g. 1,2")
    dr = sub.add_parser("drop", help="lose a fraction of election notifications")
    dr.add_argument("rate", type=float)
    sub.add_parser("heal", help="remove every fault")
    sub.add_parser("show", help="show current faults")
    asyncio.run(run(p.parse_args()))


if __name__ == "__main__":
    main()
