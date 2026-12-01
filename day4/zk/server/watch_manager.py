"""WatchManager: the one-time watches clients left on *this* server.

Watches are local to a server, exactly like in ZooKeeper: a client leaves
a watch on the server it is connected to, and that server notifies it.
Every server applies the same txns in the same order, so every server
would fire the same watches at the same point in the history.

Two kinds of watch, as in ZooKeeper:

    data watches   path -> sessions   left by GetData and Exists
    child watches  path -> sessions   left by GetChildren

    txn              fires
    -------------    -----------------------------------------------------
    create  /a/b     data(/a/b) NODE_CREATED,  child(/a) NODE_CHILDREN_CHANGED
    delete  /a/b     data+child(/a/b) NODE_DELETED, child(/a) NODE_CHILDREN_CHANGED
    set_data /a/b    data(/a/b) NODE_DATA_CHANGED

A watch fires once and is then removed.

Each attached session has a Connection: a queue of events that the
Attach stream (client_service.py) sends to the client, and a counter
`seq` that numbers them. Every response carries the current counter, so
the client can handle all earlier events before it looks at the response.
"""

import asyncio
import time
from collections import defaultdict

from zk.common.errors import ErrorCode
from zk.common.events import EventType
from zk.proto import zk_pb2

DATA, CHILD = "data", "child"


class Connection:
    """One client session attached to this server."""

    def __init__(self, session_id, name="", address=""):
        self.session_id = session_id
        self.name = name          # the client's label, for the status tool
        self.address = address    # the client's ip:port
        self.since = time.monotonic()
        self.queue = asyncio.Queue()
        self.seq = 0  # events pushed so far

    def push(self, event_type, path, zxid):
        self.seq += 1
        self.queue.put_nowait(zk_pb2.WatchEvent(type=int(event_type), path=path, zxid=zxid,
                                                seq=self.seq))

    def end(self, err=None):
        """Close the stream, optionally telling the client why first."""
        if err is not None:
            self.queue.put_nowait(zk_pb2.WatchEvent(err=int(err), seq=self.seq))
        self.queue.put_nowait(None)


class WatchManager:
    def __init__(self):
        self.watches = {DATA: defaultdict(set), CHILD: defaultdict(set)}  # kind -> path -> sids
        self.connections = {}  # session id -> Connection

    # ------------------------------------------------------------ connections

    def attach(self, session_id, name="", address=""):
        """A session (re)attached here: start clean, end any older stream of it."""
        old = self.connections.get(session_id)
        if old is not None:
            old.end()
        self._drop_watches(session_id)
        conn = Connection(session_id, name, address)
        self.connections[session_id] = conn
        return conn

    def detach(self, conn):
        if self.connections.get(conn.session_id) is conn:
            del self.connections[conn.session_id]
            self._drop_watches(conn.session_id)

    def close_all(self):
        """This server stopped serving: every client must find a server that serves."""
        for conn in list(self.connections.values()):
            conn.end(ErrorCode.NOT_READY)
            self.detach(conn)

    def session_closed(self, session_id):
        """The session ended (closed or expired): tell its client and forget it."""
        conn = self.connections.get(session_id)
        if conn is not None:
            conn.end(ErrorCode.SESSION_EXPIRED)
            self.detach(conn)

    def seq(self, session_id):
        conn = self.connections.get(session_id)
        return conn.seq if conn else 0

    # ------------------------------------------------------------ registering

    def add(self, kind, path, session_id):
        if session_id in self.connections:  # no stream = nobody to notify
            self.watches[kind][path].add(session_id)

    def restore(self, session_id, tree, rel_zxid, data, exist, child, zxid):
        """Re-register the watches a client brings along from another server.

        A watch whose node changed after `rel_zxid` (the newest zxid the client
        has seen) fires at once, because the client has missed that change.
        """
        conn = self.connections[session_id]
        for path in data:
            node = tree.nodes.get(path)
            if node is None:
                conn.push(EventType.NODE_DELETED, path, zxid)
            elif node.stat.mzxid > rel_zxid:
                conn.push(EventType.NODE_DATA_CHANGED, path, zxid)
            else:
                self.add(DATA, path, session_id)
        for path in exist:
            if path in tree.nodes:
                conn.push(EventType.NODE_CREATED, path, zxid)
            else:
                self.add(DATA, path, session_id)
        for path in child:
            node = tree.nodes.get(path)
            if node is None:
                conn.push(EventType.NODE_DELETED, path, zxid)
            elif node.stat.pzxid > rel_zxid:
                conn.push(EventType.NODE_CHILDREN_CHANGED, path, zxid)
            else:
                self.add(CHILD, path, session_id)

    # ------------------------------------------------------------ firing

    def trigger(self, path, event_type, zxid, kinds):
        """Fire (and remove) the watches of the given kinds on `path`."""
        sessions = set()
        for kind in kinds:
            sessions |= self.watches[kind].pop(path, set())
        for sid in sessions:
            conn = self.connections.get(sid)
            if conn is not None:
                conn.push(event_type, path, zxid)

    def node_created(self, path, parent, zxid):
        self.trigger(path, EventType.NODE_CREATED, zxid, (DATA,))
        self.trigger(parent, EventType.NODE_CHILDREN_CHANGED, zxid, (CHILD,))

    def node_deleted(self, path, parent, zxid):
        self.trigger(path, EventType.NODE_DELETED, zxid, (DATA, CHILD))
        self.trigger(parent, EventType.NODE_CHILDREN_CHANGED, zxid, (CHILD,))

    def data_changed(self, path, zxid):
        self.trigger(path, EventType.NODE_DATA_CHANGED, zxid, (DATA,))

    def tree_replaced(self, old_tree, new_tree, zxid):
        """A follower installed a snapshot: fire every watch whose node changed."""
        for path in list(self.watches[DATA]):
            old, new = old_tree.nodes.get(path), new_tree.nodes.get(path)
            if old is not None and new is None:
                self.trigger(path, EventType.NODE_DELETED, zxid, (DATA, CHILD))
            elif old is None and new is not None:
                self.trigger(path, EventType.NODE_CREATED, zxid, (DATA,))
            elif old is not None and old.stat.mzxid != new.stat.mzxid:
                self.trigger(path, EventType.NODE_DATA_CHANGED, zxid, (DATA,))
        for path in list(self.watches[CHILD]):
            old, new = old_tree.nodes.get(path), new_tree.nodes.get(path)
            if new is None:
                self.trigger(path, EventType.NODE_DELETED, zxid, (CHILD,))
            elif old is None or old.stat.pzxid != new.stat.pzxid:
                self.trigger(path, EventType.NODE_CHILDREN_CHANGED, zxid, (CHILD,))

    # ------------------------------------------------------------ helpers

    def _drop_watches(self, session_id):
        for by_path in self.watches.values():
            for path in [p for p, sids in by_path.items() if session_id in sids]:
                by_path[path].discard(session_id)
                if not by_path[path]:
                    del by_path[path]

    def count(self):
        return sum(len(s) for by_path in self.watches.values() for s in by_path.values())

    def count_of(self, session_id):
        """Watches one session has on this server."""
        return sum(session_id in s for by_path in self.watches.values() for s in by_path.values())
