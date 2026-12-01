"""The three live demonstrations from the project write-up, fully scripted.

    python -m zk.tools.demo                 # all three, 3 servers
    python -m zk.tools.demo --scenario 2    # just one
    python -m zk.tools.demo --servers 5

It starts real server processes (own ports and data folder under runs/demo)
and narrates what happens:

1. Server failure
   Kill the leader: a new leader is elected, writes continue, every
   committed write is still there. Restart it (it catches up), then kill a
   follower: the majority keeps working.

2. Session expiry (with the lock and leader-election recipes)
   Client A holds a lock and is the elected leader. A freezes (stops its
   heartbeats). After its session timeout the cluster expires the session,
   A's ephemeral nodes disappear on every server, B is notified and takes
   both the lock and the leadership. When A wakes up it gets
   SessionExpiredError.

3. Reconnection
   Kill the server a client is connected to. The client moves to another
   server within its session timeout, and its session, ephemeral node and
   watch all survive.

At the end the consistency checker confirms every server applied the same
history.
"""

import argparse
import asyncio
import os
import time

from zk.client import KeeperState, SessionExpiredError, ZKClient
from zk.common.zxid import zxid_str
from zk.recipes import LeaderElection, Lock
from zk.tools.check import check_cluster
from zk.tools.local_cluster import LocalCluster

T0 = time.perf_counter()


def say(text=""):
    print(f"[{time.perf_counter() - T0:6.2f}s] {text}" if text else "", flush=True)


def header(title):
    print()
    print("=" * 72)
    print(title)
    print("=" * 72)


async def show_cluster(cluster):
    for sid, st in sorted((await cluster.statuses(sorted(cluster.config.servers))).items()):
        if st is None:
            say(f"  S{sid}: DOWN")
        else:
            say(f"  S{sid}: {st.state:9} serving={'yes' if st.serving else 'no '} "
                f"epoch={st.current_epoch} zxid={zxid_str(st.last_applied_zxid)} "
                f"znodes={st.node_count}")


# ------------------------------------------------------------------ 1

async def scenario_server_failure(cluster):
    header("1. SERVER FAILURE: kill the leader, then a follower")
    leader = await cluster.wait_stable()
    await show_cluster(cluster)
    async with ZKClient(cluster.addresses()) as zk:
        await zk.ensure_path("/demo1")
        for i in range(10):
            await zk.create(f"/demo1/item{i}", str(i).encode())
        say(f"wrote 10 znodes through {zk.address}")

    say(f"KILLING the leader S{leader} (hard kill)")
    t = time.perf_counter()
    cluster.kill(leader)
    survivors = cluster.alive()
    new_leader = await cluster.wait_stable(survivors)
    say(f"new leader S{new_leader} elected after {(time.perf_counter() - t) * 1000:.0f} ms")
    await show_cluster(cluster)

    async with ZKClient(cluster.addresses(survivors)) as zk:
        t = time.perf_counter()
        await zk.create("/demo1/after-crash", b"!")
        say(f"a write succeeds on the new leader ({(time.perf_counter() - t) * 1000:.0f} ms)")
        items = await zk.get_children("/demo1")
        say(f"all committed data is still there: {len(items)} znodes under /demo1")
        assert len(items) == 11

    say(f"restarting S{leader}: it recovers from its disk and syncs with S{new_leader}")
    cluster.start(leader)
    await cluster.wait_stable()
    await show_cluster(cluster)

    follower = next(sid for sid in cluster.alive() if sid != new_leader)
    say(f"KILLING the follower S{follower}")
    cluster.kill(follower)
    await asyncio.sleep(1.0)
    async with ZKClient(cluster.addresses(cluster.alive())) as zk:
        await zk.create("/demo1/majority-still-works", b"")
        say(f"writes still work with {len(cluster.alive())} of {cluster.n} servers (a majority)")
    await show_cluster(cluster)
    cluster.start(follower)
    await cluster.wait_stable()
    say(f"S{follower} restarted and back in sync")


# ------------------------------------------------------------------ 2

async def scenario_session_expiry(cluster, timeout_ms):
    header("2. SESSION EXPIRY: the lock holder / leader freezes")
    await cluster.wait_stable()
    a = ZKClient(cluster.addresses(), session_timeout_ms=timeout_ms)
    b = ZKClient(cluster.addresses(), session_timeout_ms=timeout_ms)
    await a.connect()
    await b.connect()
    a.add_listener(lambda st: say(f"  A's client reports: {st.value}"))
    try:
        lock_a = Lock(a, "/demo2/lock", "A", on_lost=lambda: say("  A: I LOST THE LOCK"))
        lock_b = Lock(b, "/demo2/lock", "B")
        elect_a = LeaderElection(a, "/demo2/election", "A",
                                 on_lost=lambda: say("  A: I AM NO LONGER THE LEADER"))
        elect_b = LeaderElection(b, "/demo2/election", "B")

        await lock_a.acquire()
        await elect_a.run()
        say(f"A holds the lock and leads (session {a.session_id:#x}, timeout {timeout_ms} ms)")
        b_lock = asyncio.create_task(lock_b.acquire())
        b_lead = asyncio.create_task(elect_b.run())
        await asyncio.sleep(0.5)
        say(f"B waits: lock holder = {await lock_b.holder()}, leader = {await elect_b.leader()}")
        say("B watches only A's node (its predecessor), not the whole queue")

        say("A FREEZES now (no heartbeats, like a long GC pause)")
        t = time.perf_counter()
        a.pause()
        await b_lock
        say(f"B GOT THE LOCK after {(time.perf_counter() - t) * 1000:.0f} ms "
            f"(the {timeout_ms} ms timeout counts from A's last heartbeat)")
        await b_lead
        say(f"B IS THE LEADER now: leader = {await elect_b.leader()}")
        sts = await cluster.statuses()
        gone = all(st.session_count == 1 for st in sts.values() if st)
        say(f"A's session and ephemeral nodes are gone on every server: {gone}")

        say("A wakes up")
        a.resume()
        await asyncio.sleep(0.3)
        try:
            await a.get_children("/demo2/lock")
            say("  A: (unexpected) request worked")
        except SessionExpiredError:
            say("  A gets SessionExpiredError: it knows it must not act as holder/leader")
        say(f"A: lock.is_held={lock_a.is_held}  election.is_leader={elect_a.is_leader}")
        await lock_b.release()
        await elect_b.resign()
    finally:
        await a.close()
        await b.close()


# ------------------------------------------------------------------ 3

async def scenario_reconnection(cluster):
    header("3. RECONNECTION: kill the server a client is using")
    await cluster.wait_stable()
    zk = ZKClient(cluster.addresses(), session_timeout_ms=5000)
    zk.add_listener(lambda st: say(f"  client reports: {st.value} (server {zk.address or '-'})"))
    await zk.connect()
    try:
        await zk.ensure_path("/demo3")
        await zk.create("/demo3/eph", b"mine", ephemeral=True)
        await zk.create("/demo3/config", b"v1")
        fired = asyncio.Event()

        def on_change(event):
            say(f"  WATCH FIRED: {event.type.name} {event.path}")
            fired.set()

        await zk.get_data("/demo3/config", watch=on_change)
        session, server = zk.session_id, zk.address
        sid = next(s for s in cluster.config.servers if cluster.address(s) == server)
        say(f"client: session {session:#x} on S{sid}, owns /demo3/eph, watches /demo3/config")

        say(f"KILLING S{sid}, the client's server")
        t = time.perf_counter()
        cluster.kill(sid)
        children = await zk.get_children("/demo3")
        say(f"client moved to {zk.address} after {(time.perf_counter() - t) * 1000:.0f} ms, "
            f"same session: {zk.session_id == session}")
        say(f"ephemeral node survived: {'eph' in children}")

        async with ZKClient(cluster.addresses(cluster.alive())) as other:
            await other.set_data("/demo3/config", b"v2")
            say("another client changed /demo3/config")
        await asyncio.wait_for(fired.wait(), 5)
        say("the watch moved with the session and fired")
        assert zk.state == KeeperState.CONNECTED
        cluster.start(sid)
        await cluster.wait_stable()
        say(f"S{sid} restarted")
    finally:
        await zk.close()


async def main_async(args):
    cluster = LocalCluster(args.servers, os.path.join("runs", "demo"))
    say(f"starting {args.servers} servers (logs in {cluster.folder}\\logs)")
    cluster.start_all()
    try:
        leader = await cluster.wait_stable()
        say(f"cluster is up, leader S{leader}")
        if args.scenario in ("1", "all"):
            await scenario_server_failure(cluster)
        if args.scenario in ("2", "all"):
            await scenario_session_expiry(cluster, args.session_timeout)
        if args.scenario in ("3", "all"):
            await scenario_reconnection(cluster)
        header("CONSISTENCY CHECK")
        await asyncio.sleep(0.5)
        report = await check_cluster(cluster.config)
        if not report.ok:
            raise SystemExit(1)
    finally:
        cluster.stop_all()


def main():
    p = argparse.ArgumentParser(description="Scripted failure demos")
    p.add_argument("--scenario", choices=["1", "2", "3", "all"], default="all")
    p.add_argument("--servers", type=int, default=3)
    p.add_argument("--session-timeout", type=int, default=2000, help="ms, scenario 2")
    asyncio.run(main_async(p.parse_args()))


if __name__ == "__main__":
    main()
