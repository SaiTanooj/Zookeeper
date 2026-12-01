"""Leader election (the ZooKeeper "Leader Election" recipe).

    election = LeaderElection(zk, "/election/scheduler", identifier="node-A")
    await election.run()           # volunteer, then wait until we lead
    print(await election.leader()) # "node-A"
    ...
    await election.resign()        # step down; the next candidate takes over

Every candidate creates an ephemeral sequential node holding its
identifier. The candidate with the lowest number is the leader. Every
other candidate watches only the node just before its own (see queue.py),
so when the leader dies exactly one candidate - the next in line - is
woken up and takes over.

If the leader's session expires, its node disappears from every server at
the same point in the history, so the cluster can never have two
leaders in its replicated state. The old leader is told through
`is_leader` becoming False and the optional `on_lost` callback.
"""

from zk.recipes.queue import SequentialQueue


class LeaderElection:
    def __init__(self, zk, path, identifier, on_elected=None, on_lost=None):
        self.zk = zk
        self.path = path
        self.identifier = identifier
        self.on_elected = on_elected
        self.on_lost = on_lost
        self.is_leader = False
        self._queue = None

    async def volunteer(self):
        """Join the election (create our candidate node)."""
        if self._queue is None:
            self._queue = SequentialQueue(self.zk, self.path, "n", self.identifier.encode())
            self._queue.on_session_lost = self._lost
        return await self._queue.join()

    async def wait_for_leadership(self, timeout=None):
        """Wait until we lead. True once leading, False on timeout (still a candidate)."""
        if not await self._queue.wait_until_first(timeout):
            return False
        self.is_leader = True
        if self.on_elected:
            result = self.on_elected()
            if hasattr(result, "__await__"):
                await result
        return True

    async def run(self, timeout=None):
        await self.volunteer()
        return await self.wait_for_leadership(timeout)

    async def resign(self):
        self.is_leader = False
        queue, self._queue = self._queue, None
        if queue is not None:
            queue.close()
            await queue.leave()

    async def candidates(self):
        """Identifiers of every candidate, the leader first."""
        if await self.zk.exists(self.path) is None:
            return []
        queue = SequentialQueue(self.zk, self.path, "n")
        try:
            return [data.decode() for _, data in await queue.ordered_children()]
        finally:
            queue.close()

    async def leader(self):
        """Identifier of the current leader, or None."""
        candidates = await self.candidates()
        return candidates[0] if candidates else None

    def _lost(self):
        was_leader, self.is_leader = self.is_leader, False
        if was_leader and self.on_lost:
            self.on_lost()
