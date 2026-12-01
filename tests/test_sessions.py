"""Session expiry, client failover and sync."""

import asyncio

import pytest

from tests.helpers import (
    addresses, make_config, restart, start_cluster, stop_all, wait_for_stable_leader, wait_until,
)
from zk.client import KeeperState, SessionExpiredError, ZKClient


@pytest.fixture
async def cluster(tmp_path):
    config = make_config(3)
    servers = await start_cluster(config, tmp_path)
    leader = await wait_for_stable_leader(servers)
    yield config, servers, leader
    await stop_all(servers)


def server_of(servers, zk):
    return next(s for s in servers.values() if s.info.client_address == zk.address)


def gone_everywhere(servers, path):
    return lambda: all(s.db.tree.exists(path) is None for s in servers.values())


async def test_silent_session_expires_and_its_ephemerals_vanish(cluster):
    config, servers, leader = cluster
    states = []
    zk = ZKClient(addresses(config), session_timeout_ms=800)
    zk.add_listener(states.append)
    await zk.connect()
    await zk.create("/eph", b"", ephemeral=True)
    session = zk.session_id

    zk.pause()  # the process "freezes": no heartbeats
    await wait_until(gone_everywhere(servers, "/eph"), timeout=5)
    assert all(session not in s.db.sessions for s in servers.values())

    zk.resume()
    with pytest.raises(SessionExpiredError):
        await zk.get_children("/")
    assert zk.state == KeeperState.EXPIRED
    assert states == [KeeperState.CONNECTED, KeeperState.EXPIRED]
    await zk.close()


async def test_heartbeats_through_a_follower_keep_the_session_alive(cluster):
    config, servers, leader = cluster
    follower = next(sid for sid in servers if sid != leader.my_id)
    async with ZKClient(addresses(config, follower), session_timeout_ms=600) as zk:
        await zk.create("/alive", b"", ephemeral=True)
        await asyncio.sleep(2.0)  # > 3 timeouts, only heartbeats
        assert await zk.exists("/alive") is not None
        assert zk.session_id in leader.db.sessions


async def test_session_timeout_is_clamped(cluster):
    config, servers, leader = cluster
    async with ZKClient(addresses(config), session_timeout_ms=10) as zk:
        assert zk.session_timeout_ms == config.timing.min_session_timeout_ms


async def test_client_fails_over_and_keeps_session_ephemerals_and_watches(cluster):
    config, servers, leader = cluster
    states = []
    zk = ZKClient(addresses(config), session_timeout_ms=4000)
    zk.add_listener(states.append)
    await zk.connect()
    try:
        await zk.create("/eph", b"", ephemeral=True)
        await zk.create("/watched", b"1")
        events = []
        await zk.get_data("/watched", watch=events.append)
        session, old_address = zk.session_id, zk.address

        dead = server_of(servers, zk)
        await servers.pop(dead.my_id).stop()

        await zk.get_children("/")  # waits for the failover, then works
        assert zk.address != old_address
        assert zk.session_id == session
        assert await zk.exists("/eph") is not None
        assert KeeperState.SUSPENDED in states and KeeperState.RECONNECTED in states

        # The watch moved with the session.
        async with ZKClient(addresses(config, *servers)) as other:
            await other.set_data("/watched", b"2")
        await zk.sync()
        await zk.get_data("/watched")
        assert len(events) == 1
    finally:
        await zk.close()


async def test_session_survives_a_leader_crash(cluster):
    config, servers, leader = cluster
    follower = next(sid for sid in servers if sid != leader.my_id)
    async with ZKClient(addresses(config, follower), session_timeout_ms=1500) as zk:
        await zk.create("/still-here", b"", ephemeral=True)
        await servers.pop(leader.my_id).stop()
        await wait_for_stable_leader(servers)
        await asyncio.sleep(2.0)  # longer than the session timeout
        assert await zk.exists("/still-here") is not None


async def test_sync_then_read_sees_every_earlier_write(cluster):
    config, servers, leader = cluster
    follower = next(sid for sid in servers if sid != leader.my_id)
    reader = ZKClient(addresses(config, follower))
    writer = ZKClient(addresses(config, leader.my_id))
    await reader.connect()
    await writer.connect()
    try:
        for i in range(20):
            await writer.set_data("/", str(i).encode()) if i else await writer.create("/s", b"0")
            await writer.set_data("/s", str(i).encode())
            await reader.sync()
            data, _ = await reader.get_data("/s")
            assert data == str(i).encode()
    finally:
        await reader.close()
        await writer.close()


async def test_restarted_follower_syncs_by_diff_or_snapshot(tmp_path):
    config = make_config(3, history_size=8)
    servers = await start_cluster(config, tmp_path)
    try:
        leader = await wait_for_stable_leader(servers)
        fid = next(sid for sid in servers if sid != leader.my_id)
        async with ZKClient(addresses(config, leader.my_id)) as zk:
            await servers.pop(fid).stop()
            for i in range(3):
                await zk.create(f"/a{i}")
            await restart(servers, fid, config, tmp_path)
            await wait_for_stable_leader(servers)
            assert servers[fid].last_sync_mode == "diff"
            assert servers[fid].db.tree.exists("/a2") is not None

            await servers.pop(fid).stop()
            for i in range(20):  # more than history_size
                await zk.create(f"/b{i}")
            await restart(servers, fid, config, tmp_path)
            await wait_for_stable_leader(servers)
            assert servers[fid].last_sync_mode == "snap"
            assert servers[fid].db.tree.exists("/b19") is not None
    finally:
        await stop_all(servers)


async def test_every_server_has_the_same_timestamps(cluster):
    config, servers, leader = cluster
    async with ZKClient(addresses(config)) as zk:
        await zk.create("/t", b"x")
        await zk.set_data("/t", b"y")
        zxid = zk.last_zxid
    await wait_until(lambda: all(s.db.last_applied >= zxid for s in servers.values()))
    stats = [s.db.tree.exists("/t") for s in servers.values()]
    assert len({(st.ctime, st.mtime) for st in stats}) == 1
