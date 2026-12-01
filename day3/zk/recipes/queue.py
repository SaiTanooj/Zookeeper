"""The heart of the lock and leader-election recipes: a fair queue of znodes.

Every contender creates an EPHEMERAL + SEQUENTIAL child of a common parent:

    /locks/db/lock-3f2a...-0000000004     <- lowest number: holds the lock
    /locks/db/lock-91bc...-0000000005     watches ...0004 only
    /locks/db/lock-07de...-0000000007     watches ...0005 only

* The contender with the lowest sequence number is first in line.
* Every other contender watches *only the node just before its own*. When
  that node goes away, exactly one contender wakes up (no "herd effect"
  where every waiter rushes the server each time the lock changes hands).
* When it wakes up it re-reads the children: its predecessor may have just
  given up (then it simply watches the next one ahead), or it may now be
  first.
* Because the nodes are ephemeral, a crashed or partitioned holder loses
  its place automatically when its session expires.

Connection loss while creating our node is the tricky case: the create may
or may not have happened. Every node name carries a random id (the "GUID"
trick from the ZooKeeper recipes), so after a connection loss we can look
for our own node instead of creating a second one.
"""

import asyncio
import uuid

from zk.common.errors import ConnectionLossError, NoNodeError, SessionExpiredError
from zk.common.events import KeeperState


def sequence_of(name):
    """'lock-3f2a...-0000000004' -> 4"""
    return int(name.rsplit("-", 1)[1])


class SequentialQueue:
    def __init__(self, zk, path, prefix, data=b""):
        self.zk = zk
        self.path = path.rstrip("/")
        self.data = data
        self.node = None                      # our full path once created
        self._prefix = f"{prefix}-{uuid.uuid4().hex}-"
        self._session_lost = asyncio.get_running_loop().create_future()
        zk.add_listener(self._on_state)

    # ------------------------------------------------------------ public

    async def join(self):
        """Create our node (once). Returns its path."""
        if self.node is None:
            await self.zk.ensure_path(self.path)
            self.node = await self._create()
        return self.node

    async def wait_until_first(self, timeout=None):
        """Wait until our node is the first in the queue. False on timeout."""
        loop = asyncio.get_running_loop()
        deadline = None if timeout is None else loop.time() + timeout
        mine = self.node.rsplit("/", 1)[1]
        while True:
            children = await self.zk.get_children(self.path)
            if mine not in children:
                raise SessionExpiredError(f"{self.node} is gone (session expired?)")
            ordered = sorted(children, key=sequence_of)
            index = ordered.index(mine)
            if index == 0:
                return True
            predecessor = f"{self.path}/{ordered[index - 1]}"
            gone = loop.create_future()

            def on_event(event, gone=gone):
                if not gone.done():
                    gone.set_result(event)

            if await self.zk.exists(predecessor, watch=on_event) is None:
                continue  # it left between our two reads: look again
            remaining = None if deadline is None else max(0.0, deadline - loop.time())
            done, _ = await asyncio.wait({gone, self._session_lost}, timeout=remaining,
                                         return_when=asyncio.FIRST_COMPLETED)
            if self._session_lost in done:
                raise SessionExpiredError("session expired while waiting")
            if not done:
                return False

    async def leave(self):
        """Delete our node (fine if it is already gone)."""
        node, self.node = self.node, None
        if node is not None:
            try:
                await self.zk.delete(node)
            except NoNodeError:
                pass

    async def ordered_children(self):
        """[(name, data), ...] in queue order."""
        out = []
        for name in sorted(await self.zk.get_children(self.path), key=sequence_of):
            try:
                data, _ = await self.zk.get_data(f"{self.path}/{name}")
            except NoNodeError:
                continue
            out.append((name, data))
        return out

    def close(self):
        self.zk.remove_listener(self._on_state)

    # ------------------------------------------------------------ internals

    async def _create(self):
        for _ in range(5):
            try:
                return await self.zk.create(f"{self.path}/{self._prefix}", self.data,
                                            ephemeral=True, sequential=True)
            except ConnectionLossError:
                # Did the create happen before we lost the answer? Look for our id.
                children = await self.zk.get_children(self.path)
                mine = [c for c in children if c.startswith(self._prefix)]
                if mine:
                    return f"{self.path}/{mine[0]}"
        raise ConnectionLossError(f"could not create a node under {self.path}")

    def _on_state(self, state):
        if state == KeeperState.EXPIRED:
            self.node = None
            if not self._session_lost.done():
                self._session_lost.set_result(state)
            self.on_session_lost()

    def on_session_lost(self):
        """Hook for subclasses."""
