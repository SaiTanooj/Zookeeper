"""Group membership (the ZooKeeper "Group Membership" recipe).

    group = GroupMembership(zk, "/groups/workers")
    await group.join("worker-1", b"10.0.0.7:9000")   # ephemeral: leaves when we die
    print(await group.members())                     # ["worker-1", "worker-2"]
    watcher = await group.watch(lambda members: print("now:", members))
    ...
    watcher.stop()

Each member is an ephemeral child of the group node, so a member that
crashes or loses its session leaves the group by itself. watch() keeps a
child watch armed and calls back with the new member list every time it
changes (a watch fires once, so it is re-armed after every event).
"""

from zk.common.errors import NodeExistsError, NoNodeError
from zk.recipes.watchers import ChildrenWatcher


class GroupMembership:
    def __init__(self, zk, path):
        self.zk = zk
        self.path = path.rstrip("/")

    async def join(self, name, data=b""):
        await self.zk.ensure_path(self.path)
        try:
            return await self.zk.create(f"{self.path}/{name}", data, ephemeral=True)
        except NodeExistsError:
            raise NodeExistsError(f"a member called {name!r} is already in {self.path}")

    async def leave(self, name):
        try:
            await self.zk.delete(f"{self.path}/{name}")
        except NoNodeError:
            pass

    async def members(self):
        try:
            return await self.zk.get_children(self.path)
        except NoNodeError:
            return []

    async def member_data(self, name):
        data, _ = await self.zk.get_data(f"{self.path}/{name}")
        return data

    async def watch(self, callback):
        """callback(members) now and after every change. Returns a watcher with stop()."""
        await self.zk.ensure_path(self.path)
        watcher = ChildrenWatcher(self.zk, self.path, callback)
        await watcher.start()
        return watcher
