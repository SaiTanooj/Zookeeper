"""Configuration management (the ZooKeeper "Configuration" recipe).

    config = SharedConfig(zk, "/config/app")
    await config.set(b'{"batch_size": 64}')
    data = await config.get()
    watcher = await config.watch(lambda data, stat: print("config is now", data))

One znode holds the configuration. Writers replace it with set() (or
update() for a safe read-modify-write that retries on concurrent writers,
using the node's version). Readers follow it with watch(): the callback
runs once with the current value and again after every change, so every
process converges on the newest configuration.
"""

from zk.common.errors import BadVersionError, NodeExistsError, NoNodeError
from zk.common.paths import parent_of
from zk.recipes.watchers import DataWatcher


class SharedConfig:
    def __init__(self, zk, path):
        self.zk = zk
        self.path = path

    async def set(self, data):
        """Store `data` (bytes), creating the node if needed. Returns the new version."""
        try:
            return (await self.zk.set_data(self.path, data)).version
        except NoNodeError:
            parent = parent_of(self.path)
            if parent != "/":
                await self.zk.ensure_path(parent)
            try:
                await self.zk.create(self.path, data)
                return 0
            except NodeExistsError:
                return (await self.zk.set_data(self.path, data)).version

    async def get(self, fresh=False):
        """Current value, or None. fresh=True syncs first (never stale)."""
        if fresh:
            await self.zk.sync(self.path)
        try:
            data, _ = await self.zk.get_data(self.path)
            return data
        except NoNodeError:
            return None

    async def update(self, change, retries=20):
        """Atomic read-modify-write: change(old bytes or None) -> new bytes."""
        for _ in range(retries):
            try:
                data, stat = await self.zk.get_data(self.path)
            except NoNodeError:
                try:
                    await self.set(change(None))
                    return
                except NodeExistsError:
                    continue
            try:
                await self.zk.set_data(self.path, change(data), version=stat.version)
                return
            except BadVersionError:
                continue  # someone else wrote in between: try again on the new value
        raise BadVersionError(f"{self.path}: too many concurrent writers")

    async def watch(self, callback):
        """callback(data or None, stat or None) now and after every change."""
        watcher = DataWatcher(self.zk, self.path, callback)
        await watcher.start()
        return watcher
