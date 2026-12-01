"""FaultInjector: break the network between servers on purpose (Day 4).

Every server has one. The test harness (in-process) or the `faults` tool
(through the Admin RPC, for real processes) configures it:

    blocked      peers this server cannot exchange messages with. A
                 partition {1} | {2, 3} blocks 2 and 3 on server 1, and 1
                 on servers 2 and 3.
    delay_ms     extra latency on messages this server sends to
                 `delay_peers` (every peer if empty): election
                 notifications, forwarded writes, and the leader's ZAB
                 stream. Messages keep their order; they just arrive later.
    drop_rate    fraction of election notifications silently lost.

How a partition looks to the protocols:
* Election notifications to or from a blocked peer are dropped.
* A ZAB stream to or from a blocked peer stops delivering anything (both
  ways) from the first blocked message on. ZAB assumes FIFO channels like
  TCP: a stream that skipped messages and then went on would be a broken
  channel, so a "cut" stream stays silent until its timeout closes it,
  exactly like a TCP connection over a dead link.
* Forwarded writes to a blocked leader fail with CONNECTION_LOSS.

Clients are never blocked: a client cut off from its server is simply a
dead server from the client's point of view (stop the server for that).
"""

import random

from zk.proto import zk_pb2


class FaultInjector:
    def __init__(self, seed=None):
        self.blocked = set()
        self.delay_ms = 0
        self.delay_peers = set()
        self.drop_rate = 0.0
        self._rng = random.Random(seed)

    def configure(self, blocked=(), delay_ms=0, delay_peers=(), drop_rate=0.0):
        self.blocked = set(blocked)
        self.delay_ms = delay_ms
        self.delay_peers = set(delay_peers)
        self.drop_rate = drop_rate

    def clear(self):
        self.configure()

    @property
    def active(self):
        return bool(self.blocked or self.delay_ms or self.drop_rate)

    # ------------------------------------------------------------ checks

    def blocks(self, peer_id):
        return peer_id in self.blocked

    def delay_to(self, peer_id):
        """Seconds to hold back a message to `peer_id`."""
        if self.delay_ms and (not self.delay_peers or peer_id in self.delay_peers):
            return self.delay_ms / 1000
        return 0.0

    def drops_notification(self):
        return self.drop_rate > 0 and self._rng.random() < self.drop_rate

    # ------------------------------------------------------------ protobuf

    def to_proto(self):
        return zk_pb2.FaultConfig(blocked=sorted(self.blocked), delay_ms=self.delay_ms,
                                  delay_peers=sorted(self.delay_peers), drop_rate=self.drop_rate)

    def apply_proto(self, m):
        self.configure(m.blocked, m.delay_ms, m.delay_peers, m.drop_rate)

    def describe(self):
        if not self.active:
            return "none"
        parts = []
        if self.blocked:
            parts.append("blocked " + ",".join(f"S{p}" for p in sorted(self.blocked)))
        if self.delay_ms:
            to = ",".join(f"S{p}" for p in sorted(self.delay_peers)) or "all"
            parts.append(f"delay {self.delay_ms}ms to {to}")
        if self.drop_rate:
            parts.append(f"drop {self.drop_rate:.0%} of votes")
        return "; ".join(parts)
