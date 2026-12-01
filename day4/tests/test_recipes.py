"""Lock, leader election, group membership and shared config recipes."""

import asyncio

import pytest

from tests.helpers import (
    addresses, make_config, start_cluster, stop_all, wait_for_stable_leader, wait_until,
)
from zk.client import ZKClient
from zk.recipes import GroupMembership, LeaderElection, Lock, SharedConfig


@pytest.fixture
async def cluster(tmp_path):
    config = make_config(3)
    servers = await start_cluster(config, tmp_path)
    leader = await wait_for_stable_leader(servers)
    yield config, servers, leader
    await stop_all(servers)


async def clients(config, n, **kw):
    out = [ZKClient(addresses(config), **kw) for _ in range(n)]
    for c in out:
        await c.connect()
    return out


async def close_all(cs):
    for c in cs:
        await c.close()


# ---------------------------------------------------------------- lock

async def test_lock_gives_mutual_exclusion(cluster):
    config, _, _ = cluster
    cs = await clients(config, 5)
    holders, max_holders, counter = 0, 0, {"n": 0}

    async def worker(zk, i):
        nonlocal holders, max_holders
        async with Lock(zk, "/locks/counter", f"w{i}"):
            holders += 1
            max_holders = max(max_holders, holders)
            value = counter["n"]
            await asyncio.sleep(0.02)  # a read-modify-write that would race without the lock
            counter["n"] = value + 1
            holders -= 1

    try:
        await asyncio.gather(*(worker(zk, i) for i, zk in enumerate(cs) for _ in range(3)))
        assert counter["n"] == 15
        assert max_holders == 1
        assert await cs[0].get_children("/locks/counter") == []
    finally:
        await close_all(cs)


async def test_lock_is_granted_in_arrival_order_and_waiters_watch_one_node(cluster):
    config, servers, _ = cluster
    cs = await clients(config, 4)
    order = []
    try:
        first = Lock(cs[0], "/locks/fifo", "c0")
        await first.acquire()
        waiters = []
        for i, zk in enumerate(cs[1:], start=1):
            lock = Lock(zk, "/locks/fifo", f"c{i}")
            waiters.append(asyncio.create_task(lock.acquire()))
            await wait_until(lambda: lock.node is not None)
            waiters[-1].lock = lock
        await asyncio.sleep(0.3)
        # No herd: every waiter watches exactly one node (its predecessor).
        assert sum(s.watches.count() for s in servers.values()) == 3
        assert await first.holder() == "c0"
        await first.release()
        for task in waiters:
            await task
            order.append(task.lock.identifier)
            await task.lock.release()
        assert order == ["c1", "c2", "c3"]
    finally:
        await close_all(cs)


async def test_lock_timeout_gives_up_cleanly(cluster):
    config, _, _ = cluster
    a, b = await clients(config, 2)
    try:
        holder = Lock(a, "/locks/t")
        await holder.acquire()
        waiter = Lock(b, "/locks/t")
        assert await waiter.acquire(timeout=0.3) is False
        assert len(await a.get_children("/locks/t")) == 1  # the waiter's node is gone
        await holder.release()
        assert await waiter.acquire(timeout=2) is True
        await waiter.release()
    finally:
        await close_all([a, b])


async def test_lock_passes_on_when_the_holder_session_expires(cluster):
    config, servers, _ = cluster
    holder_zk = ZKClient(addresses(config), session_timeout_ms=800)
    waiter_zk = ZKClient(addresses(config))
    await holder_zk.connect()
    await waiter_zk.connect()
    lost = []
    try:
        holder = Lock(holder_zk, "/locks/x", "holder", on_lost=lambda: lost.append(True))
        await holder.acquire()
        waiter = Lock(waiter_zk, "/locks/x", "waiter")
        waiting = asyncio.create_task(waiter.acquire())
        await asyncio.sleep(0.2)
        assert not waiting.done()

        holder_zk.pause()  # frozen: stops heartbeating
        await asyncio.wait_for(waiting, 5)
        assert await waiter.holder() == "waiter"

        holder_zk.resume()
        await wait_until(lambda: lost == [True])
        assert holder.is_held is False
        await waiter.release()
    finally:
        await close_all([holder_zk, waiter_zk])


# ---------------------------------------------------------------- election

async def test_leader_election_hands_over_in_order(cluster):
    config, _, _ = cluster
    cs = await clients(config, 3)
    elections = [LeaderElection(zk, "/election/svc", f"node-{i}") for i, zk in enumerate(cs)]
    try:
        for e in elections:
            await e.volunteer()
        assert await elections[0].wait_for_leadership(timeout=2)
        assert await elections[1].wait_for_leadership(timeout=0.3) is False
        assert await elections[2].leader() == "node-0"
        assert await elections[2].candidates() == ["node-0", "node-1", "node-2"]

        waiting = asyncio.create_task(elections[1].wait_for_leadership())
        await cs[0].close()  # the leader dies: its node goes with its session
        await asyncio.wait_for(waiting, 5)
        assert elections[1].is_leader
        assert await elections[2].leader() == "node-1"

        await elections[1].resign()
        assert await elections[2].wait_for_leadership(timeout=3)
    finally:
        await close_all(cs)


async def test_leader_whose_session_expires_is_replaced(cluster):
    config, _, _ = cluster
    old_zk = ZKClient(addresses(config), session_timeout_ms=800)
    new_zk = ZKClient(addresses(config))
    await old_zk.connect()
    await new_zk.connect()
    lost = []
    try:
        old = LeaderElection(old_zk, "/election/e", "old", on_lost=lambda: lost.append(1))
        new = LeaderElection(new_zk, "/election/e", "new")
        assert await old.run(timeout=2)
        await new.volunteer()
        old_zk.pause()
        assert await new.wait_for_leadership(timeout=5)
        old_zk.resume()
        await wait_until(lambda: lost == [1])
        assert not old.is_leader
    finally:
        await close_all([old_zk, new_zk])


# ---------------------------------------------------------------- group + config

async def test_group_membership_tracks_live_members(cluster):
    config, _, _ = cluster
    watcher_zk, m1, m2 = await clients(config, 3)
    seen = []
    try:
        group = GroupMembership(watcher_zk, "/groups/workers")
        w = await group.watch(seen.append)
        await GroupMembership(m1, "/groups/workers").join("m1", b"host1")
        await GroupMembership(m2, "/groups/workers").join("m2", b"host2")
        await wait_until(lambda: seen and seen[-1] == ["m1", "m2"])
        assert await group.member_data("m2") == b"host2"
        await m1.close()  # leaves by dying
        await wait_until(lambda: seen[-1] == ["m2"])
        w.stop()
        assert seen[0] == []
    finally:
        await close_all([watcher_zk, m1, m2])


async def test_shared_config_reaches_every_watcher(cluster):
    config, _, _ = cluster
    writer, r1, r2 = await clients(config, 3)
    got1, got2 = [], []
    try:
        await SharedConfig(r1, "/config/app").watch(lambda d, s: got1.append(d))
        await SharedConfig(r2, "/config/app").watch(lambda d, s: got2.append(d))
        cfg = SharedConfig(writer, "/config/app")
        await cfg.set(b"v1")
        await cfg.set(b"v2")
        await wait_until(lambda: got1[-1:] == [b"v2"] and got2[-1:] == [b"v2"])
        assert got1[0] is None  # did not exist when the watch started
        assert await SharedConfig(r1, "/config/app").get(fresh=True) == b"v2"
    finally:
        await close_all([writer, r1, r2])


async def test_shared_config_update_is_atomic(cluster):
    config, _, _ = cluster
    cs = await clients(config, 4)
    try:
        await SharedConfig(cs[0], "/config/count").set(b"0")
        await asyncio.gather(*(
            SharedConfig(zk, "/config/count").update(lambda old: str(int(old) + 1).encode())
            for zk in cs for _ in range(5)
        ))
        assert await SharedConfig(cs[0], "/config/count").get(fresh=True) == b"20"
    finally:
        await close_all(cs)
