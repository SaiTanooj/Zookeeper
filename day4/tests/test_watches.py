"""One-time watches: what fires, when, and in which order."""

import asyncio
from types import SimpleNamespace

import pytest

from tests.helpers import (
    addresses, make_config, start_cluster, stop_all, wait_for_stable_leader, wait_until,
)
from zk.client import EventType, ZKClient
from zk.common.errors import ErrorCode, NoNodeError
from zk.proto import zk_pb2
from zk.server import client_service
from zk.server.client_service import ClientService
from zk.server.database import ZKDatabase
from zk.server.datatree import DataTree
from zk.server.session_tracker import SessionTracker
from zk.server.watch_manager import CHILD, DATA, WatchManager


@pytest.fixture
async def cluster(tmp_path):
    config = make_config(3)
    servers = await start_cluster(config, tmp_path)
    leader = await wait_for_stable_leader(servers)
    yield config, servers, leader
    await stop_all(servers)


async def two_clients(config, servers, leader):
    """One client on a follower, one on the leader."""
    follower = next(sid for sid in servers if sid != leader.my_id)
    a = ZKClient(addresses(config, follower))
    b = ZKClient(addresses(config, leader.my_id))
    await a.connect()
    await b.connect()
    return a, b


async def test_data_watch_fires_once_on_change(cluster):
    config, servers, leader = cluster
    a, b = await two_clients(config, servers, leader)
    try:
        await b.create("/w", b"1")
        events = []
        await a.get_data("/w", watch=events.append)
        await b.set_data("/w", b"2")
        await b.set_data("/w", b"3")  # the watch was used up by the first change
        await a.sync()
        await a.get_data("/w")
        assert [e.type for e in events] == [EventType.NODE_DATA_CHANGED]
        assert events[0].path == "/w"
    finally:
        await a.close()
        await b.close()


async def test_exists_watch_fires_on_create_and_delete(cluster):
    config, servers, leader = cluster
    a, b = await two_clients(config, servers, leader)
    try:
        events = []
        assert await a.exists("/later", watch=events.append) is None
        await b.create("/later")
        await a.sync()
        assert await a.exists("/later", watch=events.append) is not None
        await b.delete("/later")
        await a.sync()
        assert [e.type for e in events] == [EventType.NODE_CREATED, EventType.NODE_DELETED]
    finally:
        await a.close()
        await b.close()


async def test_child_watch_fires_on_new_and_removed_child(cluster):
    config, servers, leader = cluster
    a, b = await two_clients(config, servers, leader)
    try:
        await b.create("/kids")
        events = []
        await a.get_children("/kids", watch=events.append)
        await b.create("/kids/x")
        await a.sync()
        await a.get_children("/kids", watch=events.append)
        await b.delete("/kids/x")
        await a.sync()
        assert [e.type for e in events] == [EventType.NODE_CHILDREN_CHANGED] * 2
        assert all(e.path == "/kids" for e in events)
    finally:
        await a.close()
        await b.close()


async def test_watch_fires_before_the_client_sees_newer_state(cluster):
    """Watch ordering: the event is handled before any read that shows the change."""
    config, servers, leader = cluster
    a, b = await two_clients(config, servers, leader)
    try:
        await b.create("/order", b"old")
        seen_at_event = []
        await a.get_data("/order", watch=lambda e: seen_at_event.append(e.zxid))
        await b.set_data("/order", b"new")
        for _ in range(50):  # poll until a's server has the change
            data, stat = await a.get_data("/order")
            if data == b"new":
                break
        assert data == b"new"
        assert seen_at_event == [stat.mzxid]  # already fired when the read returned
    finally:
        await a.close()
        await b.close()


async def test_own_write_fires_own_watch_before_returning(cluster):
    config, servers, leader = cluster
    a, b = await two_clients(config, servers, leader)
    try:
        await a.create("/mine", b"x")
        events = []
        await a.get_data("/mine", watch=events.append)
        await a.set_data("/mine", b"y")
        assert len(events) == 1  # no sleep needed
    finally:
        await a.close()
        await b.close()


async def test_async_callbacks_and_failed_reads_leave_no_watch(cluster):
    config, servers, leader = cluster
    a, b = await two_clients(config, servers, leader)
    try:
        got = asyncio.Event()

        async def callback(event):
            got.set()

        with pytest.raises(NoNodeError):
            await a.get_data("/missing", watch=callback)
        assert a._watchers["data"] == {}
        await b.create("/missing")  # must not fire anything
        await b.create("/real")
        await a.sync()
        await a.get_data("/real", watch=callback)
        await b.delete("/real")
        await asyncio.wait_for(got.wait(), 3)
    finally:
        await a.close()
        await b.close()


async def test_watches_are_dropped_when_the_session_closes(cluster):
    config, servers, leader = cluster
    async with ZKClient(addresses(config)) as zk:
        await zk.create("/gone")
        await zk.get_data("/gone", watch=lambda e: None)
        server = next(s for s in servers.values() if s.info.client_address == zk.address)
        assert server.watches.count() == 1
    await wait_until(lambda: server.watches.count() == 0)


# ---------------------------------------------------------------- unit tests

def test_restore_fires_watches_for_changes_the_client_missed():
    tree = DataTree()
    tree.create("/changed", b"", zxid=5)
    tree.set_data("/changed", b"x", -1, zxid=9)
    tree.create("/same", b"", zxid=3)
    tree.create("/born", b"", zxid=8)
    tree.create("/parent", b"", zxid=2)
    tree.create("/parent/kid", b"", zxid=10)
    w = WatchManager()
    conn = w.attach(42)
    w.restore(42, tree, rel_zxid=7,
              data=["/changed", "/same", "/deleted"], exist=["/born", "/not-yet"],
              child=["/parent"], zxid=10)
    fired = []
    while not conn.queue.empty():
        e = conn.queue.get_nowait()
        fired.append((e.path, e.type))
    assert sorted(fired) == sorted([
        ("/changed", zk_pb2.NODE_DATA_CHANGED),
        ("/deleted", zk_pb2.NODE_DELETED),
        ("/born", zk_pb2.NODE_CREATED),
        ("/parent", zk_pb2.NODE_CHILDREN_CHANGED),
    ])
    # The others are watched again on this server.
    assert set(w.watches[DATA]) == {"/same", "/not-yet"}
    assert dict(w.watches[CHILD]) == {}


async def test_server_behind_the_client_refuses_it(tmp_path, monkeypatch):
    """No going back in time: a server older than the client's view refuses it."""
    monkeypatch.setattr(client_service, "CATCH_UP_WAIT", 0.1)
    db = ZKDatabase(str(tmp_path))
    db.sessions[7] = 6000
    db.last_applied = 5
    fake = SimpleNamespace(serving=True, db=db, session_tracker=SessionTracker(),
                           watches=WatchManager())
    service = ClientService(fake)

    refused = [e async for e in service.Attach(zk_pb2.AttachRequest(session_id=7, last_zxid=10), None)]
    assert [e.err for e in refused] == [ErrorCode.NOT_READY]

    stream = service.Attach(zk_pb2.AttachRequest(session_id=7, last_zxid=5), None)
    first = await anext(stream)
    assert first.err == ErrorCode.OK and first.type == zk_pb2.ATTACHED
    await stream.aclose()

    expired = [e async for e in service.Attach(zk_pb2.AttachRequest(session_id=8), None)]
    assert [e.err for e in expired] == [ErrorCode.SESSION_EXPIRED]
    db.close()
