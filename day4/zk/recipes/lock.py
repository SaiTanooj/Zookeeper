"""Distributed lock (the ZooKeeper "Locks" recipe).

    lock = Lock(zk, "/locks/printer", identifier="worker-1")
    async with lock:                 # waits for its turn
        ...                          # only one holder in the whole cluster

    if await lock.acquire(timeout=2.0):
        try: ...
        finally: await lock.release()

How it works: see queue.py. The holder is the contender with the lowest
sequence number; each waiter watches only its predecessor.

Losing the lock: if the holder's session expires (it froze, or was cut off
from the cluster for longer than its session timeout), its ephemeral node
is deleted by the cluster and the next contender gets the lock. The old
holder learns about it through `lock.is_held` becoming False and the
optional `on_lost` callback, and any later call raises SessionExpiredError.
"""

from zk.recipes.queue import SequentialQueue


class Lock:
    def __init__(self, zk, path, identifier="", on_lost=None):
        self.zk = zk
        self.path = path
        self.identifier = identifier
        self.on_lost = on_lost
        self.is_held = False
        self._queue = None

    async def acquire(self, timeout=None):
        """Wait for the lock. True once held, False if `timeout` ran out."""
        if self.is_held:
            return True
        if self._queue is None:
            self._queue = SequentialQueue(self.zk, self.path, "lock", self.identifier.encode())
            self._queue.on_session_lost = self._lost
        await self._queue.join()
        try:
            got = await self._queue.wait_until_first(timeout)
        except BaseException:
            await self._give_up()
            raise
        if not got:
            await self._give_up()
            return False
        self.is_held = True
        return True

    async def release(self):
        self.is_held = False
        await self._give_up()

    async def holder(self):
        """Identifier of the current holder, or None if nobody holds the lock."""
        if await self.zk.exists(self.path) is None:
            return None
        queue = SequentialQueue(self.zk, self.path, "lock")
        try:
            contenders = await queue.ordered_children()
        finally:
            queue.close()
        return contenders[0][1].decode() if contenders else None

    @property
    def node(self):
        return self._queue.node if self._queue else None

    async def __aenter__(self):
        await self.acquire()
        return self

    async def __aexit__(self, *exc):
        await self.release()

    async def _give_up(self):
        queue, self._queue = self._queue, None
        if queue is not None:
            queue.close()
            try:
                await queue.leave()
            except Exception:
                pass  # session gone: the cluster deletes the node for us

    def _lost(self):
        was_held, self.is_held = self.is_held, False
        if was_held and self.on_lost:
            self.on_lost()
