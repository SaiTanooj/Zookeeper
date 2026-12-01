"""Show every server's role in one table; --watch refreshes it.

    python -m zk.tools.status                  # once
    python -m zk.tools.status --watch          # every 0.5 s, Ctrl+C to stop
    python -m zk.tools.status --no-clients     # only the server table

Below the server table it lists every connected client: which server it
is attached to, its session, its name and address, how long it has been
attached there, and how many ephemeral nodes and watches it has. Kill a
server and watch its clients move to the others with the same session.
"""

import argparse
import asyncio
import time

import grpc

from zk.common.config import ClusterConfig
from zk.common.zxid import zxid_str
from zk.proto import zk_pb2, zk_pb2_grpc


async def fetch(info):
    async with grpc.aio.insecure_channel(info.client_address) as channel:
        try:
            return await zk_pb2_grpc.ZooKeeperStub(channel).GetStatus(zk_pb2.Empty(), timeout=0.5)
        except grpc.aio.AioRpcError:
            return None


def show_clients(config, results):
    rows = [(info.id, c) for info, st in zip(config.servers.values(), results)
            if st is not None for c in st.clients]
    print(f"connected clients: {len(rows)}")
    if not rows:
        return
    print(f"  {'server':8}{'session':20}{'name':16}{'address':18}{'attached':10}"
          f"{'timeout':9}{'ephemerals':12}{'watches'}")
    for sid, c in rows:
        attached = f"{c.connected_ms / 1000:.1f}s"
        print(f"  S{sid:<7}{c.session_id:#018x}  {(c.name or '-')[:15]:16}{c.address[:17]:18}"
              f"{attached:10}{c.timeout_ms:<9}{c.ephemerals:<12}{c.watches}")


async def show(config, clients=True):
    results = await asyncio.gather(*(fetch(i) for i in config.servers.values()))
    print(time.strftime("%H:%M:%S"))
    print(f"{'server':8}{'state':11}{'serving':9}{'leader':8}{'epoch':7}"
          f"{'applied zxid':14}{'znodes':8}{'sessions':10}{'clients':9}{'watches':9}"
          f"{'digest':10}{'faults'}")
    for info, st in zip(config.servers.values(), results):
        if st is None:
            print(f"S{info.id:<7}DOWN")
            continue
        leader = f"S{st.leader_id}" if st.leader_id else "-"
        serving = "yes" if st.serving else "no"
        print(f"S{info.id:<7}{st.state:11}{serving:9}{leader:8}{st.current_epoch:<7}"
              f"{zxid_str(st.last_applied_zxid):14}{st.node_count:<8}{st.session_count:<10}"
              f"{st.connection_count:<9}{st.watch_count:<9}{st.digest[:8]:10}{st.faults}")
    print()
    if clients:
        show_clients(config, results)
        print()


async def main_async(args):
    config = ClusterConfig.load(args.config)
    while True:
        await show(config, clients=not args.no_clients)
        if not args.watch:
            return
        await asyncio.sleep(0.5)


def main():
    p = argparse.ArgumentParser(description="Cluster status table")
    p.add_argument("--config", default="cluster.json")
    p.add_argument("--watch", action="store_true")
    p.add_argument("--no-clients", action="store_true", help="hide the client list")
    try:
        asyncio.run(main_async(p.parse_args()))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
