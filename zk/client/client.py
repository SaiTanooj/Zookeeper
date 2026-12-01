"""ZKClient: the library applications use to talk to the cluster (Day 3).

    async with ZKClient(["127.0.0.1:2181", "127.0.0.1:2182"]) as zk:
        await zk.create("/app", b"hello")
        await zk.create("/workers/w1", b"", ephemeral=True)  # gone when we close
        data, stat = await zk.get_data("/app", watch=on_change)  # one-time watch
        await zk.sync()                                          # catch up, then read

What it does:
* Session: connect() opens a session on the cluster (a replicated
  create_session txn) and gets a session id. close() ends it, which
  deletes every ephemeral node the session created. If the client goes
  silent for longer than the session timeout, the cluster expires the
  session; the client then reports EXPIRED and every call raises
  SessionExpiredError.
* Heartbeats: while the client is idle, it pings every timeout/3.
* Watches: get_data, exists and get_children take `watch=callback`. The
  callback runs once, with a WatchEvent, when that node changes. Events
  arrive on an Attach stream the client keeps open to its server.
* Watch ordering: every response says how many watch events the server
  has sent so far (watch_seq). The client handles those events before it
  returns the response, so it never sees state newer than a change whose
  watch has not fired yet.
* Failover: when its server dies or stops serving, the client moves to
  another server *with the same session* and re-registers its watches
  there. A server that is behind what the client has already seen
  (last_zxid) refuses it, so the client never goes back in time.
* Retries: reads, sync and pings are retried across a failover. Writes are
  not, because the client cannot know whether a write it lost the answer
  to was applied: it raises ConnectionLossError (the recipes in zk.recipes
  show how to recover). NOT_READY (no leader right now) is always retried,
  because then nothing was changed.
* FIFO order: requests are sent one at a time, in the order the
  application made them, each with an increasing request number (xid).
* Listeners: add_listener(fn) is told about CONNECTED, SUSPENDED,
  RECONNECTED, EXPIRED and CLOSED (see zk.common.events.KeeperState).
"""

import asyncio
import inspect
import logging
import random
import time

import grpc

from zk.common.errors import (
    ConnectionLossError, ErrorCode, NotReadyError, SessionExpiredError, ZKError, error_for_code,
)
from zk.common.events import EventType, KeeperState, WatchEvent
from zk.common.stat import Stat
from zk.proto import zk_pb2, zk_pb2_grpc

log = logging.getLogger(__name__)

ANY_VERSION = -1
RETRY_DELAY = 0.2          # pause between attempts while no server serves us
NOT_READY_SWITCH = 3       # NOT_READY answers in a row before trying another server

DATA, EXIST, CHILD = "data", "exist", "child"
# Which client-side watch lists an event fires.
FIRES = {
    EventType.NODE_CREATED: (DATA, EXIST),
    EventType.NODE_DATA_CHANGED: (DATA, EXIST),
    EventType.NODE_DELETED: (DATA, EXIST, CHILD),
    EventType.NODE_CHILDREN_CHANGED: (CHILD,),
}

CHANNEL_OPTIONS = [
    ("grpc.initial_reconnect_backoff_ms", 100),
    ("grpc.min_reconnect_backoff_ms", 100),
    ("grpc.max_reconnect_backoff_ms", 500),
]


class _Connection:
    """One server the client is (or was) attached to."""

    def __init__(self, address):
        self.address = address
        self.channel = grpc.aio.insecure_channel(address, options=CHANNEL_OPTIONS)
        self.stub = zk_pb2_grpc.ZooKeeperStub(self.channel)
        self.call = None        # the Attach stream
        self.reader = None      # task reading the Attach stream
        self.events = 0         # watch events handled (compare with watch_seq)
        self.changed = asyncio.Event()
        self.broken = False

    def bump(self):
        self.changed.set()
        self.changed = asyncio.Event()

    async def close(self):
        self.broken = True
        self.bump()
        if self.call is not None:
            self.call.cancel()
        await self.channel.close()


class ZKClient:
    def __init__(self, servers, session_timeout_ms=6000, request_timeout=3.0,
                 retry_timeout=5.0, connect_timeout=10.0, retry_delay=RETRY_DELAY,
                 shuffle=True, name=""):
        self.servers = list(servers)          # ["host:port", ...]
        self.session_timeout_ms = session_timeout_ms
        self.request_timeout = request_timeout  # one RPC
        self.retry_timeout = retry_timeout      # how long a call keeps retrying
        self.connect_timeout = connect_timeout
        self.retry_delay = retry_delay          # pause between retries
        # Try the servers in random order (spreads clients over the cluster),
        # or in the given order (shuffle=False: the first one is preferred).
        # Either way, failover can move the session to any server in the list.
        self.shuffle = shuffle
        self.name = name                      # label the servers show in their status
        self.session_id = 0
        self.last_zxid = 0                    # newest zxid this client has seen
        self.state = None                     # a KeeperState once connect() ran

        self._xid = 0
        self._conn = None
        self._lock = asyncio.Lock()           # one request at a time = FIFO order
        self._last_sent = time.monotonic()
        self._last_error = None
        self._heartbeat_task = None
        self._reconnect_task = None
        self._state_changed = asyncio.Event()
        self._unpaused = asyncio.Event()
        self._unpaused.set()
        self._closing = False
        self._watchers = {DATA: {}, EXIST: {}, CHILD: {}}  # kind -> path -> [callbacks]
        self._listeners = []
        self._tasks = set()

    @property
    def address(self):
        """The server this client is attached to (None while reconnecting)."""
        conn = self._conn
        return conn.address if conn is not None and not conn.broken else None

    @property
    def connected(self):
        return self.state == KeeperState.CONNECTED and self.address is not None

    # ------------------------------------------------------------ connection

    async def connect(self):
        """Open a session on a server that serves, and attach to it."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.connect_timeout
        while True:
            order = random.sample(self.servers, len(self.servers)) if self.shuffle else self.servers
            for address in order:
                conn = _Connection(address)
                try:
                    resp = await conn.stub.Connect(
                        zk_pb2.ConnectRequest(timeout_ms=self.session_timeout_ms,
                                              last_zxid=self.last_zxid),
                        timeout=self.request_timeout)
                except grpc.aio.AioRpcError as e:
                    await conn.close()
                    self._last_error = ConnectionLossError(f"{address}: {e.code().name}")
                    continue
                if resp.err != ErrorCode.OK:
                    await conn.close()
                    self._last_error = error_for_code(resp.err, f"connect to {address}")
                    if resp.err in (ErrorCode.NOT_READY, ErrorCode.CONNECTION_LOSS):
                        continue
                    raise self._last_error
                self.session_id = resp.session_id
                self.session_timeout_ms = resp.timeout_ms
                self._see(resp.zxid)
                self._heartbeat_task = asyncio.create_task(self._heartbeat())
                if await self._attach(conn):
                    self._set_state(KeeperState.CONNECTED)
                    return address
                # The session exists, but this server will not take us: find another.
                await conn.close()
                self._set_state(KeeperState.SUSPENDED)
                self._start_reconnect()
                await self._wait_connected(deadline)
                return self.address
            if loop.time() > deadline:
                raise self._last_error or ConnectionLossError(f"no server in {self.servers}")
            await asyncio.sleep(self.retry_delay)

    async def close(self):
        """End the session (its ephemeral nodes are deleted) and disconnect."""
        if self.state in (None, KeeperState.CLOSED):
            return
        self._closing = True
        self._cancel(self._heartbeat_task)
        if self.state == KeeperState.CONNECTED:
            try:
                await self._call("CloseSession", zk_pb2.SessionRequest())
            except ZKError as e:
                log.debug("close session failed: %s", e)
        self._cancel(self._reconnect_task)
        self._watchers = {DATA: {}, EXIST: {}, CHILD: {}}
        self._set_state(KeeperState.CLOSED)
        if self._conn is not None:
            await self._conn.close()
        for task in list(self._tasks):
            task.cancel()

    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(self, *exc):
        await self.close()

    def add_listener(self, callback):
        """callback(state: KeeperState) on every connection state change."""
        self._listeners.append(callback)

    def remove_listener(self, callback):
        if callback in self._listeners:
            self._listeners.remove(callback)

    # ------------------------------------------------------------ demo helpers

    def pause(self):
        """Pretend this process froze (e.g. a long GC pause): no heartbeats,
        and incoming watch events wait. Used to demonstrate session expiry."""
        self._unpaused.clear()

    def resume(self):
        self._unpaused.set()

    # ------------------------------------------------------------ API: writes

    async def create(self, path, data=b"", ephemeral=False, sequential=False):
        """Create a znode; returns the real path (with counter if sequential)."""
        req = zk_pb2.CreateRequest(path=path, data=data, ephemeral=ephemeral, sequential=sequential)
        return (await self._call("Create", req)).path

    async def delete(self, path, version=ANY_VERSION):
        await self._call("Delete", zk_pb2.DeleteRequest(path=path, version=version))

    async def set_data(self, path, data, version=ANY_VERSION):
        req = zk_pb2.SetDataRequest(path=path, data=data, version=version)
        return Stat.from_proto((await self._call("SetData", req)).stat)

    async def sync(self, path="/"):
        """Wait until our server has every write committed before this call.

        Reads are served by the connected server and may be a little stale;
        a read made after sync() returns is not.
        """
        await self._call("Sync", zk_pb2.PathRequest(path=path), idempotent=True)

    async def ensure_path(self, path):
        """Create `path` and any missing parents (like mkdir -p)."""
        parts = path.strip("/").split("/")
        for i in range(1, len(parts) + 1):
            sub = "/" + "/".join(parts[:i])
            try:
                await self.create(sub)
            except ZKError as e:
                if e.code not in (ErrorCode.NODE_EXISTS, ErrorCode.CONNECTION_LOSS):
                    raise
                if e.code == ErrorCode.CONNECTION_LOSS and await self.exists(sub) is None:
                    raise

    # ------------------------------------------------------------ API: reads

    async def exists(self, path, watch=None):
        """Stat of the node, or None. watch fires on create, change or delete."""
        resp = await self._read("Exists", zk_pb2.PathRequest(path=path), EXIST, watch)
        if resp.exists and watch is not None:
            self._move_watcher(EXIST, DATA, path, watch)
        return Stat.from_proto(resp.stat) if resp.exists else None

    async def get_data(self, path, watch=None):
        """(data, stat). watch fires when the data changes or the node is deleted."""
        resp = await self._read("GetData", zk_pb2.PathRequest(path=path), DATA, watch)
        return resp.data, Stat.from_proto(resp.stat)

    async def get_children(self, path, watch=None):
        """Sorted child names. watch fires when a child is added or removed."""
        resp = await self._read("GetChildren", zk_pb2.PathRequest(path=path), CHILD, watch)
        return list(resp.children)

    async def status(self):
        """Role of the server we are connected to (handy for demos)."""
        conn = await self._wait_connected(asyncio.get_running_loop().time() + self.retry_timeout)
        resp = await conn.stub.GetStatus(zk_pb2.Empty(), timeout=self.request_timeout)
        return {f.name: getattr(resp, f.name) for f in resp.DESCRIPTOR.fields}

    async def _read(self, method, req, kind, watch):
        # The watcher is registered *before* the request is sent: its event may
        # arrive on the Attach stream before the response arrives.
        if watch is not None:
            req.watch = True
            self._watchers[kind].setdefault(req.path, []).append(watch)
        try:
            return await self._call(method, req, idempotent=True)
        except ZKError:
            if watch is not None:
                self._remove_watcher(kind, req.path, watch)
            raise

    # ------------------------------------------------------------ requests

    async def _call(self, method, request, idempotent=False):
        """Send one request (in FIFO order), retry what is safe to retry, raise on errors."""
        loop = asyncio.get_running_loop()
        fields = request.DESCRIPTOR.fields_by_name
        async with self._lock:
            deadline = loop.time() + self.retry_timeout
            not_ready = 0
            while True:
                conn = await self._wait_connected(deadline)
                if "session_id" in fields:
                    request.session_id = self.session_id
                if "xid" in fields:
                    self._xid += 1
                    request.xid = self._xid
                try:
                    resp = await getattr(conn.stub, method)(request, timeout=self.request_timeout)
                except (grpc.aio.AioRpcError, asyncio.CancelledError) as e:
                    if isinstance(e, asyncio.CancelledError) and asyncio.current_task().cancelling():
                        raise  # our caller cancelled us
                    # The server went away, or we closed this channel (failover, expiry).
                    reason = e.code().name if isinstance(e, grpc.aio.AioRpcError) else "closed"
                    self._last_error = ConnectionLossError(f"{conn.address}: {reason}")
                    self._connection_broken(conn)
                    if self.state == KeeperState.EXPIRED:
                        raise SessionExpiredError(f"session {self.session_id:#x} expired") from None
                    if idempotent and loop.time() < deadline:
                        continue
                    raise self._last_error from None
                self._last_sent = time.monotonic()

                if resp.err == ErrorCode.NOT_READY and loop.time() < deadline:
                    self._last_error = NotReadyError(f"{method}: no leader at {conn.address}")
                    not_ready += 1
                    if not_ready >= NOT_READY_SWITCH:
                        not_ready = 0
                        self._connection_broken(conn)  # look for a server that serves
                    await asyncio.sleep(self.retry_delay)
                    continue

                # Watch ordering: handle every event the server sent before this response.
                if not await self._events_caught_up(conn, getattr(resp, "watch_seq", 0)):
                    self._last_error = ConnectionLossError(f"{conn.address}: connection lost")
                    self._connection_broken(conn)
                    if idempotent and loop.time() < deadline:
                        continue
                    raise self._last_error
                break

        self._see(resp.zxid)
        if resp.err == ErrorCode.SESSION_EXPIRED and not self._closing:
            self._expire()
        if resp.err != ErrorCode.OK:
            raise error_for_code(resp.err, f"{method} {getattr(request, 'path', '')}".strip())
        return resp

    async def _wait_connected(self, deadline):
        """The current connection, waiting for a reconnect if needed."""
        loop = asyncio.get_running_loop()
        while True:
            if self.state == KeeperState.EXPIRED:
                raise SessionExpiredError(f"session {self.session_id:#x} expired")
            if self.state in (None, KeeperState.CLOSED):
                raise ConnectionLossError("not connected; call connect() first")
            if self.connected:
                return self._conn
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise self._last_error or ConnectionLossError("no server available")
            try:
                await asyncio.wait_for(self._state_changed.wait(), remaining)
            except asyncio.TimeoutError:
                pass

    async def _events_caught_up(self, conn, seq):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.request_timeout
        while conn.events < seq:
            if conn.broken or loop.time() > deadline:
                return False
            try:
                await asyncio.wait_for(conn.changed.wait(), deadline - loop.time())
            except asyncio.TimeoutError:
                return False
        return True

    def _see(self, zxid):
        self.last_zxid = max(self.last_zxid, zxid)

    # ------------------------------------------------------------ attach + events

    async def _attach(self, conn):
        """Attach our session to `conn`'s server. True if it took us."""
        req = zk_pb2.AttachRequest(
            session_id=self.session_id, last_zxid=self.last_zxid,
            data_watches=list(self._watchers[DATA]),
            exist_watches=list(self._watchers[EXIST]),
            child_watches=list(self._watchers[CHILD]),
            client_name=self.name)
        call = conn.stub.Attach(req)
        try:
            first = await asyncio.wait_for(call.read(), self.request_timeout)
        except (grpc.aio.AioRpcError, asyncio.TimeoutError) as e:
            call.cancel()
            self._last_error = ConnectionLossError(f"{conn.address}: {e}")
            return False
        if first is grpc.aio.EOF:
            self._last_error = ConnectionLossError(f"{conn.address}: stream closed")
            return False
        if first.err == ErrorCode.SESSION_EXPIRED:
            call.cancel()
            self._expire()
            raise SessionExpiredError(f"session {self.session_id:#x} expired")
        if first.err != ErrorCode.OK:
            call.cancel()
            self._last_error = error_for_code(first.err, f"attach to {conn.address}")
            return False

        conn.call = call
        old, self._conn = self._conn, conn
        self._see(first.zxid)
        conn.reader = asyncio.create_task(self._read_events(conn))
        if old is not None and old is not conn:
            self._spawn(old.close())
        log.info("session %#x attached to %s", self.session_id, conn.address)
        return True

    async def _read_events(self, conn):
        try:
            while True:
                msg = await conn.call.read()
                if msg is grpc.aio.EOF:
                    break
                await self._unpaused.wait()
                if msg.err == ErrorCode.SESSION_EXPIRED:
                    if not self._closing:
                        self._expire()
                    return
                if msg.err != ErrorCode.OK:
                    break  # the server stopped serving: find another one
                self._see(msg.zxid)
                self._dispatch(WatchEvent(EventType(msg.type), msg.path, msg.zxid))
                conn.events = msg.seq
                conn.bump()
        except asyncio.CancelledError:
            raise
        except grpc.aio.AioRpcError as e:
            log.debug("watch stream from %s ended: %s", conn.address, e.code().name)
        finally:
            self._connection_broken(conn)

    def _dispatch(self, event):
        callbacks = []
        for kind in FIRES[event.type]:
            callbacks += self._watchers[kind].pop(event.path, [])
        for callback in callbacks:
            self._invoke(callback, event)

    def _connection_broken(self, conn):
        conn.broken = True
        conn.bump()
        if conn is self._conn and self.state == KeeperState.CONNECTED and not self._closing:
            self._set_state(KeeperState.SUSPENDED)
            self._start_reconnect()

    def _start_reconnect(self):
        if self._reconnect_task is None or self._reconnect_task.done():
            self._reconnect_task = asyncio.create_task(self._reconnect())

    async def _reconnect(self):
        """Move the session to any server that serves (the failed one last)."""
        failed = self._conn.address if self._conn else None
        while self.state == KeeperState.SUSPENDED:
            others = [a for a in self.servers if a != failed]
            order = random.sample(others, len(others)) + ([failed] if failed in self.servers else [])
            saw_not_ready = False
            for address in order:
                if self.state != KeeperState.SUSPENDED:
                    return
                conn = _Connection(address)
                try:
                    ok = await self._attach(conn)
                except SessionExpiredError:
                    await conn.close()
                    return
                if ok:
                    self.state = KeeperState.CONNECTED
                    self._notify(KeeperState.RECONNECTED)
                    return
                saw_not_ready |= isinstance(self._last_error, NotReadyError)
                await conn.close()
            if saw_not_ready:
                self._last_error = NotReadyError("no server is serving (no majority?)")
            await asyncio.sleep(self.retry_delay)

    def _expire(self):
        if self.state in (KeeperState.EXPIRED, KeeperState.CLOSED):
            return
        log.warning("session %#x expired", self.session_id)
        self._watchers = {DATA: {}, EXIST: {}, CHILD: {}}
        if self._heartbeat_task is not asyncio.current_task():
            self._cancel(self._heartbeat_task)
        self._set_state(KeeperState.EXPIRED)
        if self._conn is not None:
            self._spawn(self._conn.close())

    # ------------------------------------------------------------ heartbeats

    async def _heartbeat(self):
        interval = self.session_timeout_ms / 3000
        while True:
            await asyncio.sleep(interval / 2)
            if not self._unpaused.is_set():
                continue  # "frozen": no heartbeats at all
            if self.state == KeeperState.EXPIRED:
                return
            if time.monotonic() - self._last_sent >= interval:
                try:
                    await self._call("Ping", zk_pb2.SessionRequest(), idempotent=True)
                except SessionExpiredError:
                    return
                except ZKError as e:
                    log.debug("heartbeat failed: %s", e)

    # ------------------------------------------------------------ helpers

    def _set_state(self, state):
        self.state = state
        self._notify(state)

    def _notify(self, state):
        self._state_changed.set()
        self._state_changed = asyncio.Event()
        for listener in list(self._listeners):
            self._invoke(listener, state)

    def _invoke(self, callback, arg):
        try:
            result = callback(arg)
            if inspect.isawaitable(result):
                self._spawn(result)
        except Exception:
            log.exception("callback %r failed", callback)

    def _spawn(self, coro):
        task = asyncio.ensure_future(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def _remove_watcher(self, kind, path, watch):
        callbacks = self._watchers[kind].get(path)
        if callbacks and watch in callbacks:
            callbacks.remove(watch)
            if not callbacks:
                del self._watchers[kind][path]

    def _move_watcher(self, src, dst, path, watch):
        callbacks = self._watchers[src].get(path)
        if callbacks and watch in callbacks:
            self._remove_watcher(src, path, watch)
            self._watchers[dst].setdefault(path, []).append(watch)

    @staticmethod
    def _cancel(task):
        if task is not None and not task.done():
            task.cancel()
