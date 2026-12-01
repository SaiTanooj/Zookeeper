"""AdminService: tools talk to a running server (Day 4).

* SetFaults  - turn fault injection on or off (see faults.py). The
               `zk.tools.faults` command uses it to partition real processes.
* GetHistory - this server's hash chain: the digest after each recently
               applied txn, plus a hash of its whole tree. The consistency
               checker (`zk.tools.check`) compares these across servers.

It shares the client port with the ZooKeeper service.
"""

import logging

from zk.proto import zk_pb2, zk_pb2_grpc

log = logging.getLogger(__name__)


class AdminService(zk_pb2_grpc.AdminServicer):
    def __init__(self, server):
        self.server = server

    async def SetFaults(self, request, context):
        self.server.faults.apply_proto(request)
        log.warning("S%d fault injection: %s", self.server.my_id, self.server.faults.describe())
        return self.server.faults.to_proto()

    async def GetHistory(self, request, context):
        return history_of(self.server, request.limit)


def history_of(server, limit=0):
    db = server.db
    entries = list(db.digest_log)
    if limit:
        entries = entries[-limit:]
    return zk_pb2.HistoryResponse(
        server_id=server.my_id,
        last_applied_zxid=db.last_applied,
        digest=db.digest,
        tree_digest=db.tree_digest(),
        zxids=[z for z, _ in entries],
        digests=[d for _, d in entries],
    )
