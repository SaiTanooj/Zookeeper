"""ClientService: the gRPC API that ZooKeeper clients call.

* Reads are answered from this server's own tree (fast; may be slightly
  behind the leader, exactly like real ZooKeeper). A read can leave a
  one-time watch on this server.
* Writes - including creating and closing sessions, and sync - go through
  server.submit_write(): on the leader they are replicated with ZAB, on a
  follower they are forwarded to the leader first.
* Attach is a stream the client keeps open: this server pushes the
  client's watch events on it. Attaching is also how a client moves its
  session to this server after its old server died.
* Nothing is served until this server is synced with an active leader:
  until then every call answers NOT_READY.
* Every request touches the client's session (heartbeat), and every
  response echoes the request's xid, the zxid this server has applied, and
  how many watch events this server has sent the session (watch_seq).
"""

import asyncio

from zk.common.errors import NotReadyError, SessionExpiredError, ZKError
from zk.proto import zk_pb2, zk_pb2_grpc
from zk.server import write_op as W
from zk.server.watch_manager import CHILD, DATA
from zk.server.write_op import WriteOp


def _peer_address(context):
    """'ipv4:127.0.0.1:53211' -> '127.0.0.1:53211' (for the status tool)."""
    peer = (context.peer() if context is not None else "") or ""
    return peer.split(":", 1)[1] if peer.startswith(("ipv4:", "ipv6:")) else peer

CATCH_UP_WAIT = 2.0  # seconds to wait for a client's last_zxid before refusing it


class ClientService(zk_pb2_grpc.ZooKeeperServicer):
    def __init__(self, server):
        self.server = server

    # ------------------------------------------------------------ sessions

    async def Connect(self, req, context):
        async def op():
            await self._catch_up(req.last_zxid)
            result = await self.server.submit_write(
                WriteOp(W.CREATE_SESSION, timeout_ms=req.timeout_ms))
            self.server.session_tracker.touch(result.session_id)
            timeout = self.server.db.sessions.get(result.session_id, req.timeout_ms)
            return zk_pb2.ConnectResponse(session_id=result.session_id, timeout_ms=timeout,
                                          zxid=result.zxid)
        return await self._run(None, op, zk_pb2.ConnectResponse)

    async def Attach(self, req, context):
        """Attach a session to this server and stream its watch events.

        Refused (first message has an error, then the stream ends) when:
        * this server does not serve right now          -> NOT_READY
        * it is behind what the client has already seen -> NOT_READY
          (after waiting a little for it to catch up: no going back in time)
        * the session does not exist (any more)         -> SESSION_EXPIRED
        """
        server = self.server
        try:
            self._check_serving()
            await self._catch_up(req.last_zxid)
            self._check_serving()
            if req.session_id not in server.db.sessions:
                raise SessionExpiredError()
        except ZKError as e:
            yield zk_pb2.WatchEvent(err=int(e.code))
            return

        # From here to the first yield there is no await, so no txn can be
        # applied between restoring the watches and attaching.
        server.session_tracker.touch(req.session_id)
        conn = server.watches.attach(req.session_id, req.client_name, _peer_address(context))
        server.watches.restore(req.session_id, server.db.tree, req.last_zxid,
                               req.data_watches, req.exist_watches, req.child_watches,
                               server.db.last_applied)
        try:
            yield zk_pb2.WatchEvent(type=zk_pb2.ATTACHED, zxid=server.db.last_applied)
            while True:
                event = await conn.queue.get()
                if event is None:
                    return
                yield event
        finally:
            server.watches.detach(conn)

    async def Ping(self, req, context):
        async def op():
            self._check_serving()
            if req.session_id not in self.server.db.sessions:
                raise SessionExpiredError()
            return zk_pb2.SessionResponse()
        return await self._run(req, op, zk_pb2.SessionResponse)

    async def CloseSession(self, req, context):
        async def op():
            result = await self.server.submit_write(
                WriteOp(W.CLOSE_SESSION, session_id=req.session_id))
            self.server.session_tracker.forget(req.session_id)
            return zk_pb2.SessionResponse(zxid=result.zxid)
        return await self._run(req, op, zk_pb2.SessionResponse)

    # ------------------------------------------------------------ writes

    async def Create(self, req, context):
        async def op():
            result = await self.server.submit_write(WriteOp(
                W.CREATE, path=req.path, data=req.data, ephemeral=req.ephemeral,
                sequential=req.sequential, session_id=req.session_id))
            return zk_pb2.CreateResponse(path=result.path, zxid=result.zxid)
        return await self._run(req, op, zk_pb2.CreateResponse)

    async def Delete(self, req, context):
        async def op():
            result = await self.server.submit_write(
                WriteOp(W.DELETE, path=req.path, version=req.version))
            return zk_pb2.DeleteResponse(zxid=result.zxid)
        return await self._run(req, op, zk_pb2.DeleteResponse)

    async def SetData(self, req, context):
        async def op():
            result = await self.server.submit_write(
                WriteOp(W.SET_DATA, path=req.path, data=req.data, version=req.version))
            return zk_pb2.SetDataResponse(stat=result.stat.to_proto(zk_pb2.Stat()), zxid=result.zxid)
        return await self._run(req, op, zk_pb2.SetDataResponse)

    async def Sync(self, req, context):
        """Catch this server up with the leader before the client's next read.

        A no-op txn goes through ZAB like any write. submit_write returns once
        this server has applied it, and therefore every write committed before
        the sync was issued.
        """
        async def op():
            result = await self.server.submit_write(WriteOp(W.SYNC))
            return zk_pb2.SyncResponse(path=req.path, zxid=result.zxid)
        return await self._run(req, op, zk_pb2.SyncResponse)

    # ------------------------------------------------------------ reads

    async def Exists(self, req, context):
        async def op():
            self._check_serving()
            stat = self.server.db.tree.exists(req.path)
            if req.watch:
                # A watch on a missing node fires when it is created.
                self.server.watches.add(DATA, req.path, req.session_id)
            if stat is None:
                return zk_pb2.ExistsResponse(exists=False)
            return zk_pb2.ExistsResponse(exists=True, stat=stat.to_proto(zk_pb2.Stat()))
        return await self._run(req, op, zk_pb2.ExistsResponse)

    async def GetData(self, req, context):
        async def op():
            self._check_serving()
            data, stat = self.server.db.tree.get_data(req.path)  # NoNode: no watch left
            if req.watch:
                self.server.watches.add(DATA, req.path, req.session_id)
            return zk_pb2.GetDataResponse(data=data, stat=stat.to_proto(zk_pb2.Stat()))
        return await self._run(req, op, zk_pb2.GetDataResponse)

    async def GetChildren(self, req, context):
        async def op():
            self._check_serving()
            children = self.server.db.tree.get_children(req.path)
            if req.watch:
                self.server.watches.add(CHILD, req.path, req.session_id)
            return zk_pb2.GetChildrenResponse(children=children)
        return await self._run(req, op, zk_pb2.GetChildrenResponse)

    async def GetStatus(self, req, context):
        return self.server.status()

    # ------------------------------------------------------------ helpers

    def _check_serving(self):
        if not self.server.serving:
            raise NotReadyError("server is not synced with a leader")

    async def _catch_up(self, zxid):
        """Never serve a client from a state older than one it has already seen."""
        if zxid > self.server.db.last_applied:
            try:
                await self.server.db.wait_until_applied(zxid, CATCH_UP_WAIT)
            except asyncio.TimeoutError:
                raise NotReadyError("this server is behind the client")

    async def _run(self, req, op, response_type):
        """Run `op`, turn ZKErrors into error codes, fill in xid, zxid, watch_seq."""
        if req is not None:
            self.server.session_tracker.touch(req.session_id)
        try:
            if req is not None and self.server.serving and req.session_id not in self.server.db.sessions:
                raise SessionExpiredError(f"session {req.session_id:#x} does not exist")
            response = await op()
        except ZKError as e:
            response = response_type(err=int(e.code))
        if req is not None:
            if hasattr(response, "xid"):
                response.xid = req.xid
            if hasattr(response, "watch_seq"):
                response.watch_seq = self.server.watches.seq(req.session_id)
        if not response.zxid:
            response.zxid = self.server.db.last_applied
        return response

