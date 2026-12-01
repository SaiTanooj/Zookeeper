"""Watchers that stay armed.

A ZooKeeper watch fires once. To follow a node for a long time, a client
re-reads the node *and sets a new watch in the same call* every time the
old watch fires. Because the read and the new watch happen together on the
server, no change can slip through unnoticed between two watches.

    DataWatcher(zk, "/config/app", callback)      callback(data or None, stat or None)
    ChildrenWatcher(zk, "/groups/x", callback)    callback(sorted child names)

Callbacks may be plain functions or coroutines. Consecutive changes that
happen very close together may be reported as one call with the newest
state (exactly like ZooKeeper watches).
"""

import asyncio
import inspect
import logging

from zk.common.errors import NoNodeError, SessionExpiredError, ZKError

log = logging.getLogger(__name__)


class _Watcher:
    def __init__(self, zk, path, callback):
        self.zk = zk
        self.path = path
        self.callback = callback
        self.stopped = False
        self._task = None
        self._wake = asyncio.Event()

    async def start(self):
        await self._refresh()                      # first call happens before start() returns
        self._task = asyncio.create_task(self._loop())
        return self

    def stop(self):
        self.stopped = True
        if self._task is not None:
            self._task.cancel()

    def _fired(self, event):
        self._wake.set()

    async def _loop(self):
        while not self.stopped:
            await self._wake.wait()
            self._wake.clear()
            try:
                await self._refresh()
            except SessionExpiredError:
                return
            except ZKError as e:
                log.warning("watcher on %s: %s; retrying", self.path, e)
                await asyncio.sleep(0.2)
                self._wake.set()

    async def _call(self, *args):
        result = self.callback(*args)
        if inspect.isawaitable(result):
            await result


class DataWatcher(_Watcher):
    async def _refresh(self):
        try:
            data, stat = await self.zk.get_data(self.path, watch=self._fired)
        except NoNodeError:
            # Not there (yet): watch for it to be created.
            if await self.zk.exists(self.path, watch=self._fired) is not None:
                self._wake.set()  # created in between: read it again
                return
            data, stat = None, None
        await self._call(data, stat)


class ChildrenWatcher(_Watcher):
    async def _refresh(self):
        try:
            children = await self.zk.get_children(self.path, watch=self._fired)
        except NoNodeError:
            if await self.zk.exists(self.path, watch=self._fired) is not None:
                self._wake.set()
                return
            children = []
        await self._call(children)
