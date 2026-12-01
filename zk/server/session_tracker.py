"""SessionTracker: remembers when each session was last heard from.

Every request from a client (including its Ping heartbeat) "touches" its
session on the server it is connected to.

* On a follower, the touched session ids are collected and sent to the
  leader with the next ZAB PING reply (drain_touched).
* On the leader, those reports and the leader's own clients touch the
  same table. The leader expires every session that has been silent for
  longer than its timeout: it replicates a close_session txn, so every
  server deletes the session's ephemeral nodes at the same point in the
  history.
* A new leader does not know when sessions were last heard from, so it
  starts every session's clock afresh (reset_all). A client therefore gets
  a full timeout to reconnect after a leader change, just like ZooKeeper.
"""

import time


class SessionTracker:
    def __init__(self):
        self.last_seen = {}    # session id -> time.monotonic()
        self.touched = set()   # touched since the last drain (follower -> leader)

    def touch(self, session_id):
        if session_id:
            self.last_seen[session_id] = time.monotonic()
            self.touched.add(session_id)

    def touch_many(self, session_ids):
        now = time.monotonic()
        for session_id in session_ids:
            self.last_seen[session_id] = now

    def drain_touched(self):
        touched, self.touched = self.touched, set()
        return touched

    def forget(self, session_id):
        self.last_seen.pop(session_id, None)
        self.touched.discard(session_id)

    def reset_all(self, session_ids):
        self.last_seen = {}
        self.touch_many(session_ids)

    def idle_for(self, session_id):
        """Seconds since the session was last heard from (None if never)."""
        t = self.last_seen.get(session_id)
        return None if t is None else time.monotonic() - t

    def expired(self, sessions):
        """Session ids in `sessions` (id -> timeout ms) silent for longer than their timeout.

        A session we have never heard of starts its clock now.
        """
        now = time.monotonic()
        out = []
        for session_id, timeout_ms in sessions.items():
            seen = self.last_seen.get(session_id)
            if seen is None:
                self.last_seen[session_id] = now
            elif now - seen > timeout_ms / 1000:
                out.append(session_id)
        return out
