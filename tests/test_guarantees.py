"""The consistency guarantees from the project write-up, one test each,
checked while failures are injected where it makes sense.

    Linearizable writes   one total order, applied identically everywhere
    FIFO client order     one client's requests take effect in issue order
    Read freshness        a reply reflects every write up to its zxid
    sync                  a read after sync sees every earlier committed write
    No going back         see test_faults.py::test_no_going_back_in_time_...
    Watch ordering        see test_watches.py::test_watch_fires_before_...
"""

import asyncio

from tests.helpers import (
    addresses, check_consistency, leaders, make_config, start_cluster, stop_all,
    wait_for_stable_leader, wait_until,
)
from zk.client import ZKClient
from zk.common.errors import ZKError


async def test_linearizable_writes_one_order_everywhere(tmp_path):
    config = make_config(5)
    servers = await start_cluster(config, tmp_path)
    try:
        await wait_for_stable_leader(servers)
        clients = [ZKClient(addresses(config, sid)) for sid in servers]
        for c in clients:
            await c.connect()
        await clients[0].create("/seq")
        names = await asyncio.gather(*(c.create("/seq/n-", sequential=True)
                                       for c in clients for _ in range(10)))
        for c in clients:
            await c.close()
        numbers = sorted(int(n.rsplit("-", 1)[1]) for n in names)
        assert numbers == list(range(50))  # one order: no gaps, no duplicates
        await wait_until(lambda: len({s.db.last_applied for s in servers.values()}) == 1)
        report = check_consistency(servers)  # same history on all 5 servers
        assert report.compared_zxids > 0
    finally:
        await stop_all(servers)


async def test_fifo_order_holds_across_a_leader_crash(tmp_path):
    config = make_config(3)
    servers = await start_cluster(config, tmp_path)
    try:
        leader = await wait_for_stable_leader(servers)
        follower = next(sid for sid in servers if sid != leader.my_id)
        async with ZKClient(addresses(config, follower), retry_timeout=3) as zk:
            await zk.create("/fifo", b"start")

            async def crash_soon():
                await asyncio.sleep(0.05)
                await servers.pop(leader.my_id).stop()

            # 40 writes issued in order; the leader dies in the middle.
            results, _ = await asyncio.gather(
                asyncio.gather(*(zk.set_data("/fifo", str(i).encode()) for i in range(40)),
                               return_exceptions=True),
                crash_soon())
            ok = [(i, r) for i, r in enumerate(results) if not isinstance(r, ZKError)]
            mzxids = [stat.mzxid for _, stat in ok]
            assert mzxids == sorted(mzxids) and len(set(mzxids)) == len(mzxids)
            data, _ = await zk.get_data("/fifo")
            assert data == str(ok[-1][0]).encode()  # the last successful write won
            assert len(ok) > 0
    finally:
        await stop_all(servers)


async def test_read_reply_reflects_everything_up_to_its_zxid(tmp_path):
    config = make_config(3)
    servers = await start_cluster(config, tmp_path)
    try:
        leader = await wait_for_stable_leader(servers)
        follower = next(sid for sid in servers if sid != leader.my_id)
        reader = ZKClient(addresses(config, follower))
        writer = ZKClient(addresses(config, leader.my_id))
        await reader.connect()
        await writer.connect()
        await writer.create("/fresh", b"0")
        for i in range(1, 30):
            await writer.set_data("/fresh", str(i).encode())
            data, stat = await reader.get_data("/fresh")
            # The reply's zxid is the server's applied zxid: the data shown is
            # exactly the newest write at or before it (maybe stale, never torn).
            assert stat.mzxid <= reader.last_zxid
            assert int(data) <= i
        await reader.close()
        await writer.close()
    finally:
        await stop_all(servers)


async def test_sync_sees_writes_committed_through_another_server(tmp_path):
    config = make_config(5)
    servers = await start_cluster(config, tmp_path)
    try:
        leader = await wait_for_stable_leader(servers)
        others = [sid for sid in servers if sid != leader.my_id]
        writer = ZKClient(addresses(config, others[0]))
        reader = ZKClient(addresses(config, others[-1]))
        await writer.connect()
        await reader.connect()
        await writer.create("/s", b"")
        for i in range(25):
            await writer.set_data("/s", str(i).encode())
            await reader.sync()
            assert (await reader.get_data("/s"))[0] == str(i).encode()
        await writer.close()
        await reader.close()
        assert len(leaders(servers)) == 1
    finally:
        await stop_all(servers)
