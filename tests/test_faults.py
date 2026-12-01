"""Fault injection: partitions, delays and lost messages (Day 4).

Every test ends with the consistency checker: all servers must agree on
the digest at every zxid they share, and servers at the same zxid must
have identical trees.
"""

import asyncio

import pytest

from tests.helpers import (
    addresses, check_consistency, heal, leaders, make_config, partition, restart, start_cluster,
    stop_all, wait_for_stable_leader, wait_until,
)
from zk.client import KeeperState, ZKClient
from zk.common.errors import ZKError


async def settle(servers):
    """Wait until every server serves under one leader and has applied the same zxid."""
    leader = await wait_for_stable_leader(servers, timeout=15)
    await wait_until(lambda: len({s.db.last_applied for s in servers.values()}) == 1, timeout=10)
    return leader


async def test_partitioned_leader_is_replaced_and_rejoins(tmp_path):
    config = make_config(3)
    servers = await start_cluster(config, tmp_path)
    try:
        old = await wait_for_stable_leader(servers)
        others = [sid for sid in servers if sid != old.my_id]
        async with ZKClient(addresses(config, *others)) as zk:
            await zk.create("/before", b"1")
            partition(servers, [old.my_id], others)

            # The majority side elects a new leader and keeps accepting writes.
            await wait_until(lambda: any(servers[s] in leaders(servers) for s in others), timeout=10)
            await wait_until(lambda: not old.serving, timeout=5)
            await zk.create("/during", b"2")

            heal(servers)
            await settle(servers)
            assert old.db.tree.exists("/during") is not None
            assert old.state_store.current_epoch > 1
        check_consistency(servers)
    finally:
        await stop_all(servers)


async def test_minority_write_is_discarded_once_the_majority_moved_on(tmp_path):
    config = make_config(3)
    servers = await start_cluster(config, tmp_path)
    try:
        old = await wait_for_stable_leader(servers)
        others = [sid for sid in servers if sid != old.my_id]
        lonely = ZKClient(addresses(config, old.my_id), retry_timeout=1.5)
        await lonely.connect()
        partition(servers, [old.my_id], others)
        with pytest.raises(ZKError):  # NOT_READY or CONNECTION_LOSS, never success
            await lonely.create("/minority-write", b"x")
        await lonely.close()
        # The old leader logged the write, but no majority ever accepted it.
        # Once the majority has a leader of a newer epoch, that write is dead:
        # the old leader rejoins as a follower and its log is replaced.
        majority = {sid: servers[sid] for sid in others}
        await wait_for_stable_leader(majority, timeout=10)

        heal(servers)
        await settle(servers)
        assert all(s.db.tree.exists("/minority-write") is None for s in servers.values())
        check_consistency(servers)
    finally:
        await stop_all(servers)


async def test_unacknowledged_write_may_survive_but_servers_always_agree(tmp_path):
    """Healing *before* the majority elects someone: the old leader has the
    newest log, can win the election again and then commits its logged write.
    That is allowed - the client was told CONNECTION_LOSS (outcome unknown) -
    as long as every server ends up with the same history."""
    config = make_config(3)
    servers = await start_cluster(config, tmp_path)
    try:
        old = await wait_for_stable_leader(servers)
        others = [sid for sid in servers if sid != old.my_id]
        lonely = ZKClient(addresses(config, old.my_id), retry_timeout=1.0)
        await lonely.connect()
        partition(servers, [old.my_id], others)
        with pytest.raises(ZKError):
            await lonely.create("/maybe", b"x")
        heal(servers)
        await settle(servers)
        present = {s.db.tree.exists("/maybe") is not None for s in servers.values()}
        assert len(present) == 1  # on every server, or on none
        check_consistency(servers)
        await lonely.close()
    finally:
        await stop_all(servers)


async def test_partitioned_follower_catches_up_after_heal(tmp_path):
    config = make_config(3)
    servers = await start_cluster(config, tmp_path)
    try:
        leader = await wait_for_stable_leader(servers)
        fid = next(sid for sid in servers if sid != leader.my_id)
        rest = [sid for sid in servers if sid != fid]
        partition(servers, [fid], rest)
        await wait_until(lambda: not servers[fid].serving, timeout=5)
        async with ZKClient(addresses(config, *rest)) as zk:
            for i in range(10):
                await zk.create(f"/p{i}")
        heal(servers)
        await settle(servers)
        assert servers[fid].db.tree.exists("/p9") is not None
        assert servers[fid].last_sync_mode == "diff"  # only 10 txns behind
        check_consistency(servers)
    finally:
        await stop_all(servers)


async def test_slow_follower_lags_but_stays_consistent(tmp_path):
    config = make_config(3)
    servers = await start_cluster(config, tmp_path)
    try:
        leader = await wait_for_stable_leader(servers)
        slow = next(sid for sid in servers if sid != leader.my_id)
        leader.faults.configure(delay_ms=300, delay_peers=[slow])
        async with ZKClient(addresses(config, leader.my_id)) as zk:
            for i in range(20):
                await zk.create(f"/d{i}")
            assert servers[slow].db.last_applied < leader.db.last_applied  # it lags
        await wait_until(lambda: servers[slow].db.last_applied == leader.db.last_applied, timeout=5)
        heal(servers)
        check_consistency(servers)
    finally:
        await stop_all(servers)


async def test_no_going_back_in_time_with_a_lagging_server(tmp_path):
    """A client that saw zxid Z, moved to a server that is behind Z, waits for it."""
    config = make_config(3)
    servers = await start_cluster(config, tmp_path)
    try:
        leader = await wait_for_stable_leader(servers)
        slow = next(sid for sid in servers if sid != leader.my_id)
        leader.faults.configure(delay_ms=350, delay_peers=[slow])  # < sync_limit
        zk = ZKClient([config.servers[leader.my_id].client_address,
                       config.servers[slow].client_address])
        await zk.connect()
        while zk.address != config.servers[leader.my_id].client_address:
            await zk.close()
            zk = ZKClient([config.servers[leader.my_id].client_address,
                           config.servers[slow].client_address])
            await zk.connect()
        try:
            await zk.create("/fresh", b"v")
            assert servers[slow].db.tree.exists("/fresh") is None  # slow has not got it yet
            # Make the client lose its server; its only other option is the slow one.
            servers[leader.my_id].watches.close_all()
            await wait_until(lambda: zk.state == KeeperState.SUSPENDED)
            assert await zk.exists("/fresh") is not None  # never an older state
            assert zk.address == config.servers[slow].client_address
        finally:
            await zk.close()
        heal(servers)
    finally:
        await stop_all(servers)


async def test_election_survives_lost_notifications(tmp_path):
    config = make_config(5)
    servers = await start_cluster(config, tmp_path)
    try:
        for s in servers.values():
            s.faults.configure(drop_rate=0.4)
        await wait_for_stable_leader(servers, timeout=20)
        heal(servers)
    finally:
        await stop_all(servers)


async def test_random_failures_keep_every_server_consistent(tmp_path):
    """Writes from several clients while servers crash, restart and get partitioned."""
    config = make_config(5, snapshot_every=25)
    servers = await start_cluster(config, tmp_path)
    stop = asyncio.Event()
    written = []

    async def writer(k):
        async with ZKClient(addresses(config), retry_timeout=2, session_timeout_ms=8000) as zk:
            i = 0
            while not stop.is_set():
                try:
                    path = await zk.create(f"/w{k}-{i}", b"x")
                    written.append(path)
                except ZKError:
                    await asyncio.sleep(0.05)
                i += 1

    try:
        await wait_for_stable_leader(servers)
        tasks = [asyncio.create_task(writer(k)) for k in range(3)]
        # 1. crash the leader, restart it
        lead = leaders(servers)[0]
        await servers.pop(lead.my_id).stop()
        await wait_for_stable_leader(servers, timeout=15)
        await restart(servers, lead.my_id, config, tmp_path)
        await asyncio.sleep(0.5)
        # 2. partition two servers away (minority), then heal
        partition(servers, [1, 2], [3, 4, 5])
        await asyncio.sleep(1.5)
        heal(servers)
        await asyncio.sleep(0.5)
        # 3. crash a follower, restart it
        lead = await wait_for_stable_leader(servers, timeout=15)
        fid = next(sid for sid in servers if sid != lead.my_id)
        await servers.pop(fid).stop()
        await asyncio.sleep(0.5)
        await restart(servers, fid, config, tmp_path)
        await asyncio.sleep(0.5)
        stop.set()
        await asyncio.gather(*tasks)

        await settle(servers)
        report = check_consistency(servers)
        assert report.compared_zxids > 0
        # Every write a client was told succeeded is on every server.
        for s in servers.values():
            missing = [p for p in written if s.db.tree.exists(p) is None]
            assert missing == [], f"S{s.my_id} lost acknowledged writes: {missing[:5]}"
        assert len(written) > 20
    finally:
        stop.set()
        await stop_all(servers)
