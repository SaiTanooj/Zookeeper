"""Watch events and client connection states, shared by server and client."""

from dataclasses import dataclass
from enum import Enum, IntEnum


class EventType(IntEnum):
    # Same numbers as `enum EventType` in zk.proto.
    ATTACHED = 0
    NODE_CREATED = 1
    NODE_DELETED = 2
    NODE_DATA_CHANGED = 3
    NODE_CHILDREN_CHANGED = 4


@dataclass(frozen=True)
class WatchEvent:
    """What a watch callback receives: what happened, to which node, at which zxid."""
    type: EventType
    path: str
    zxid: int = 0


class KeeperState(str, Enum):
    """The client's connection to the cluster, as reported to listeners.

    CONNECTED    session open, talking to a server
    SUSPENDED    lost the server; reconnecting (the session may still be alive)
    RECONNECTED  back on a server with the same session (watches restored)
    EXPIRED      the cluster ended the session; its ephemeral nodes are gone
    CLOSED       close() was called
    """
    CONNECTED = "CONNECTED"
    SUSPENDED = "SUSPENDED"
    RECONNECTED = "RECONNECTED"
    EXPIRED = "EXPIRED"
    CLOSED = "CLOSED"
