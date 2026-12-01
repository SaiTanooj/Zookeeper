"""ZKDatabase: the replicated state of one server, in memory and on disk.

It holds:
* tree      - the znodes (DataTree)
* sessions  - session id -> timeout in ms (replicated through txns too)
* log       - every txn this server has accepted (TxnLog, on disk)
* snapshots - an occasional full copy of tree + sessions (on disk)
* history   - the most recent committed txns in memory, so a leader can
              send a follower that is only a little behind just the txns
              it is missing (DIFF) instead of a whole snapshot (SNAP)
* watches   - the WatchManager to notify when a txn changes a node
* digest    - a hash chain over every txn applied so far (Day 4):
                  digest(n) = sha256(digest(n-1) | txn n)
              Two servers that applied the same txns in the same order have
              the same digest at the same zxid. The consistency checker
              (zk.tools.check) compares them across the cluster.

Two zxids describe how far a server has got:

    last_logged   newest txn written to the log      (used in election votes)
    last_applied  newest txn applied to the tree     (what reads see)

A txn is *logged* when the server accepts a proposal, and *applied* when
it is committed. Txns that are logged but not applied yet wait in `pending`.

                 log(txn)                    commit(zxid)
    PROPOSAL  ------------->  pending  ------------------->  tree  --> watches
              (fsync, ACK)               (apply in order)
"""

import asyncio
import hashlib
import json
import logging
from collections import OrderedDict, deque

from zk.common.errors import ZKError
from zk.common.paths import parent_of
from zk.server import snapshot as snap
from zk.server import txn as T
from zk.server.datatree import ANY_VERSION, DataTree
from zk.server.snapshot import SnapshotStore
from zk.server.txnlog import TxnLog
from zk.server.watch_manager import WatchManager

log = logging.getLogger(__name__)


class ZKDatabase:
    def __init__(self, data_dir, snapshot_every=100, history_size=1000, watches=None):
        self.tree = DataTree()
        self.sessions = {}
        self.txnlog = TxnLog(data_dir)
        self.snapshots = SnapshotStore(data_dir)
        self.snapshot_every = snapshot_every
        self.history = deque(maxlen=history_size)  # recent committed txns, oldest first
        self.history_start = 0  # history holds every txn after this zxid
        self.watches = watches or WatchManager()
        self.digest = ""                                   # hash chain value
        self.digest_log = deque(maxlen=max(history_size, 1000) * 10)  # (zxid, digest)

        self.pending = OrderedDict()  # zxid -> Txn, logged but not applied
        self.last_logged = 0
        self.last_applied = 0
        self._applied_since_snapshot = 0
        self._waiters = []  # (zxid, future) for wait_until_applied

    # ------------------------------------------------------------ start-up

    def recover(self):
        """Rebuild memory from disk: load the snapshot, then replay the log.

        Every txn in the log is applied, even ones that were never committed.
        That is fine: a server does not serve clients until it has synced
        with a leader, and syncing replaces anything the leader does not have.
        """
        loaded = self.snapshots.load(with_digest=True)
        if loaded:
            self.tree, self.sessions, self.last_applied, self.digest = loaded
        self.last_logged = self.last_applied
        self.history_start = self.last_applied
        for txn in self.txnlog.read_all():
            self.last_logged = max(self.last_logged, txn.zxid)
            self._apply(txn)
        log.info("recovered: last zxid %d, %d znodes, %d sessions",
                 self.last_applied, len(self.tree), len(self.sessions))

    # ------------------------------------------------------------ log + commit

    def log_txn(self, txn):
        """Write a proposed txn to the log (fsync) and remember it as pending."""
        self.txnlog.append(txn)
        self.pending[txn.zxid] = txn
        self.last_logged = txn.zxid

    def commit(self, zxid):
        """Apply every pending txn up to `zxid`, in order.

        Returns the result of the txn with exactly this zxid (the new path for
        a create, the new Stat for set_data, ...), or None.
        """
        result = None
        while self.pending and next(iter(self.pending)) <= zxid:
            _, txn = self.pending.popitem(last=False)
            r = self._apply(txn)
            if txn.zxid == zxid:
                result = r
        self._after_apply()
        return result

    def commit_all_pending(self):
        """Used by a new leader: its whole log becomes committed history."""
        if self.pending:
            self.commit(next(reversed(self.pending)))

    async def wait_until_applied(self, zxid, timeout):
        """Wait until this server's tree includes txn `zxid`."""
        if self.last_applied >= zxid:
            return
        future = asyncio.get_running_loop().create_future()
        self._waiters.append((zxid, future))
        await asyncio.wait_for(future, timeout)

    # ------------------------------------------------------------ syncing followers

    def txns_after(self, zxid):
        """The committed txns after `zxid`, or None if a DIFF is not possible.

        A DIFF is safe only if `zxid` is a txn we committed ourselves (or our
        newest one): then the follower's history is a prefix of ours, because
        one zxid always names the same txn. Anything else needs a SNAP.
        """
        if zxid == self.last_applied:
            return []
        if zxid == self.history_start:
            return list(self.history)
        for i, txn in enumerate(self.history):
            if txn.zxid == zxid:
                return list(self.history)[i + 1:]
        return None

    def snapshot_bytes(self):
        """The committed state, ready to send in a SNAP message."""
        return snap.to_bytes(self.tree, self.sessions, self.last_applied, self.digest)

    def install_snapshot(self, raw):
        """Replace everything with the leader's snapshot (follower sync).

        Our own log is thrown away: the leader's history is the truth now.
        Watches on nodes that changed fire, as if we had applied the txns.
        """
        old_tree, old_sessions = self.tree, self.sessions
        self.tree, self.sessions, self.last_applied, self.digest = snap.from_bytes(
            raw, with_digest=True)
        self.last_logged = self.last_applied
        self.pending.clear()
        self.history.clear()
        self.history_start = self.last_applied
        self.digest_log.clear()
        self.digest_log.append((self.last_applied, self.digest))
        self.txnlog.clear()
        self.snapshots.save(self.tree, self.sessions, self.last_applied, self.digest)
        self.watches.tree_replaced(old_tree, self.tree, self.last_applied)
        for session_id in set(old_sessions) - set(self.sessions):
            self.watches.session_closed(session_id)
        self._after_apply()

    def take_snapshot(self):
        self.snapshots.save(self.tree, self.sessions, self.last_applied, self.digest)
        self.txnlog.drop_through(self.last_applied)
        self._applied_since_snapshot = 0
        log.info("snapshot written at zxid %d", self.last_applied)

    # ------------------------------------------------------------ applying

    def _apply(self, txn):
        """Apply one txn to the tree. Skips txns that are already applied."""
        if txn.zxid <= self.last_applied:
            return None
        try:
            result = self._apply_to_tree(txn)
        except ZKError as e:
            # Cannot happen if the leader checked the txn correctly.
            log.error("txn %d (%s %s) failed to apply: %s", txn.zxid, txn.type, txn.path, e)
            result = None
        self.last_applied = txn.zxid
        self._applied_since_snapshot += 1
        if len(self.history) == self.history.maxlen:
            self.history_start = self.history[0].zxid  # about to fall out
        self.history.append(txn)
        self.digest = hashlib.sha256(self.digest.encode() + b"|" + txn.to_json()).hexdigest()[:32]
        self.digest_log.append((txn.zxid, self.digest))
        return result

    def _apply_to_tree(self, txn):
        w = self.watches
        if txn.type == T.CREATE:
            path = self.tree.create(txn.path, txn.data, txn.zxid,
                                    ephemeral_owner=txn.ephemeral_owner, time_ms=txn.time_ms)
            w.node_created(path, parent_of(path), txn.zxid)
            return path
        if txn.type == T.DELETE:
            self.tree.delete(txn.path, ANY_VERSION, txn.zxid)
            w.node_deleted(txn.path, parent_of(txn.path), txn.zxid)
            return None
        if txn.type == T.SET_DATA:
            stat = self.tree.set_data(txn.path, txn.data, ANY_VERSION, txn.zxid,
                                      time_ms=txn.time_ms)
            w.data_changed(txn.path, txn.zxid)
            return stat
        if txn.type == T.CREATE_SESSION:
            self.sessions[txn.session_id] = txn.timeout_ms
            return txn.session_id
        if txn.type == T.CLOSE_SESSION:
            deleted = self.tree.delete_ephemerals(txn.session_id, txn.zxid)
            for path in deleted:
                w.node_deleted(path, parent_of(path), txn.zxid)
            self.sessions.pop(txn.session_id, None)
            w.session_closed(txn.session_id)
            return deleted
        if txn.type == T.SYNC:
            return None
        raise ValueError(f"unknown txn type {txn.type}")

    def _after_apply(self):
        if self._applied_since_snapshot >= self.snapshot_every:
            self.take_snapshot()
        # Wake up everybody waiting for a zxid we have now reached.
        still_waiting = []
        for zxid, future in self._waiters:
            if future.done():
                continue
            if self.last_applied >= zxid:
                future.set_result(None)
            else:
                still_waiting.append((zxid, future))
        self._waiters = still_waiting

    def tree_digest(self):
        """A hash of the whole state (every node with its data and stat, and
        the session table). Equal on two servers = identical state."""
        h = hashlib.sha256()
        for path in sorted(self.tree.nodes):
            node = self.tree.nodes[path]
            stat = node.snapshot_stat()
            h.update(json.dumps([path, node.data.hex(), sorted(node.children),
                                 [getattr(stat, f) for f in stat.__dataclass_fields__]]).encode())
        h.update(json.dumps(sorted(self.sessions.items())).encode())
        return h.hexdigest()[:32]

    def close(self):
        self.txnlog.close()
