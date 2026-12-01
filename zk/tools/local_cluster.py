"""LocalCluster: start, kill and restart real server processes from Python.

Used by the benchmark, the failover measurement and the demo. Every
cluster gets its own folder with a generated config (free ports, so it
never clashes with a cluster you started by hand), the servers' data, and
one log file per server.

    cluster = LocalCluster(3, "runs/demo")
    cluster.start_all()
    leader = await cluster.wait_stable()
    cluster.kill(leader)          # hard kill, like a crash or power cut
    cluster.start(leader)         # restart: recovers from its own disk
    cluster.stop_all()
"""

import asyncio
import json
import os
import shutil
import socket
import subprocess
import sys
import time

import grpc

from zk.common.config import ClusterConfig
from zk.proto import zk_pb2, zk_pb2_grpc

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class LocalCluster:
    def __init__(self, n, folder, timing=None, fresh=True):
        self.n = n
        self.folder = os.path.abspath(folder)
        if fresh and os.path.exists(self.folder):
            shutil.rmtree(self.folder, ignore_errors=True)
        os.makedirs(os.path.join(self.folder, "logs"), exist_ok=True)
        self.config_path = os.path.join(self.folder, "cluster.json")
        raw = {
            "servers": {
                str(sid): {"host": "127.0.0.1", "client_port": free_port(), "peer_port": free_port()}
                for sid in range(1, n + 1)
            },
            "timing": timing or {},
        }
        with open(self.config_path, "w", encoding="utf-8") as f:
            json.dump(raw, f, indent=2)
        self.config = ClusterConfig.load(self.config_path)
        self.procs = {}

    # ------------------------------------------------------------ processes

    def start(self, sid):
        log = open(os.path.join(self.folder, "logs", f"S{sid}.log"), "a", encoding="utf-8")
        cmd = [sys.executable, "-m", "zk.server", "--id", str(sid),
               "--config", self.config_path, "--data-dir", os.path.join(self.folder, "data")]
        self.procs[sid] = subprocess.Popen(cmd, cwd=PROJECT_ROOT, stdout=log, stderr=log)

    def start_all(self):
        for sid in self.config.servers:
            self.start(sid)

    def kill(self, sid):
        """Hard kill (no clean shutdown), like a crash."""
        proc = self.procs.pop(sid, None)
        if proc is not None:
            proc.kill()
            proc.wait()

    def stop_all(self):
        for sid in list(self.procs):
            self.kill(sid)

    def alive(self):
        return sorted(self.procs)

    def crashed(self):
        """Servers whose process exited on its own (see their log)."""
        return sorted(sid for sid, proc in self.procs.items() if proc.poll() is not None)

    def restart_crashed(self):
        for sid in self.crashed():
            self.procs.pop(sid)
            self.start(sid)

    def address(self, sid):
        return self.config.servers[sid].client_address

    def addresses(self, sids=None):
        return [self.address(sid) for sid in (sids or self.config.servers)]

    # ------------------------------------------------------------ status

    async def status(self, sid, timeout=0.5):
        async with grpc.aio.insecure_channel(self.address(sid)) as channel:
            try:
                return await zk_pb2_grpc.ZooKeeperStub(channel).GetStatus(
                    zk_pb2.Empty(), timeout=timeout)
            except grpc.aio.AioRpcError:
                return None

    async def statuses(self, sids=None):
        sids = sids or self.alive()
        results = await asyncio.gather(*(self.status(sid) for sid in sids))
        return dict(zip(sids, results))

    async def stable_leader(self, sids=None):
        """The leader id if every given server serves under one leader, else None."""
        sts = await self.statuses(sids)
        if any(st is None or not st.serving for st in sts.values()):
            return None
        leaders = {sid for sid, st in sts.items() if st.state == "LEADING"}
        if len(leaders) != 1:
            return None
        leader = leaders.pop()
        if all(st.leader_id == leader for st in sts.values()):
            return leader
        return None

    async def wait_stable(self, sids=None, timeout=20.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            leader = await self.stable_leader(sids)
            if leader is not None:
                return leader
            await asyncio.sleep(0.05)
        raise TimeoutError(f"no stable leader within {timeout}s: {await self.statuses(sids)}")
