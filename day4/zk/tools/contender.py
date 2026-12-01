"""An interactive lock holder / election candidate, for live demos.

Open one terminal per contender:

    python -m zk.tools.contender --recipe lock --name A
    python -m zk.tools.contender --recipe lock --name B
    python -m zk.tools.contender --recipe election --name C

Each one joins the queue, prints when it gets the lock (or becomes the
leader), and then accepts single-letter commands:

    p   pause:   stop heartbeats (simulate a frozen process); after the
                 session timeout the cluster expires the session, deletes
                 our node, and the next contender takes over
    r   resume:  heartbeats start again; a paused holder now learns its
                 session expired
    s   status:  who holds the lock / leads right now, and which server we use
    q   quit:    release and exit (the next contender takes over at once)

For a scripted demo, --server picks the server to start on (failover still
goes to the others) and --do runs the commands on a schedule, in seconds
after start:

    python -m zk.tools.contender --name A --server 127.0.0.1:2181 --do "p@60 r@69 s@70"

Killing the server a contender is connected to shows client failover: the
contender prints SUSPENDED, then RECONNECTED on another server, and it
keeps its place in the queue (same session, same ephemeral node).
"""

import argparse
import asyncio
import threading
import time

from zk.client import KeeperState, SessionExpiredError, ZKClient
from zk.common.config import ClusterConfig
from zk.common.errors import ZKError
from zk.recipes import LeaderElection, Lock


def say(name, text):
    print(f"{time.strftime('%H:%M:%S')} [{name}] {text}", flush=True)


COMMANDS = {"p": "pause (stop heartbeats)", "r": "resume", "s": "status", "q": "quit"}


def parse_schedule(text):
    """'p@20 r@28 s@29' -> [(20.0, 'p'), (28.0, 'r'), (29.0, 's')], sorted by time."""
    schedule = []
    for item in (text or "").split():
        cmd, _, at = item.partition("@")
        if cmd not in COMMANDS or not at:
            raise SystemExit(f"bad --do item {item!r}: use e.g. p@20 (command@seconds)")
        schedule.append((float(at), cmd))
    return sorted(schedule)


async def run(args):
    config = ClusterConfig.load(args.config)
    servers = [s.client_address for s in config.servers.values()]
    if args.server:
        # Start on this server; the others stay in the list for failover.
        servers = [args.server] + [a for a in servers if a != args.server]
    zk = ZKClient(servers, session_timeout_ms=args.session_timeout,
                  shuffle=not args.server, name=f"{args.recipe} {args.name}")
    zk.add_listener(lambda st: say(args.name, f"session {st.value} (server {zk.address or '-'})"))
    await zk.connect()
    say(args.name, f"connected to {zk.address}, session {zk.session_id:#x}, "
                   f"timeout {zk.session_timeout_ms} ms")

    if args.recipe == "lock":
        recipe = Lock(zk, args.path or "/demo/lock", args.name,
                      on_lost=lambda: say(args.name, "!!! LOST THE LOCK (session expired)"))
        title = "the lock"
        holder = recipe.holder
    else:
        recipe = LeaderElection(zk, args.path or "/demo/election", args.name,
                                on_lost=lambda: say(args.name, "!!! NO LONGER LEADER (session expired)"))
        title = "leadership"
        holder = recipe.leader

    async def contend():
        say(args.name, f"waiting for {title}...")
        if args.recipe == "lock":
            await recipe.acquire()
        else:
            await recipe.run()
        say(args.name, f">>> GOT {title.upper()} <<<")

    task = asyncio.create_task(contend())
    say(args.name, "commands: p=pause  r=resume  s=status  q=quit")
    commands = asyncio.Queue()
    loop = asyncio.get_running_loop()
    schedule = parse_schedule(args.do)

    def read_keyboard():
        # A daemon thread (not asyncio.to_thread) so a scheduled 'q' can exit
        # without waiting for someone to press Enter.
        try:
            while True:
                loop.call_soon_threadsafe(commands.put_nowait, input())
        except (EOFError, KeyboardInterrupt, RuntimeError):
            if not schedule:
                loop.call_soon_threadsafe(commands.put_nowait, "q")

    async def run_schedule():
        start = time.monotonic()
        for at, cmd in schedule:
            await asyncio.sleep(max(0.0, start + at - time.monotonic()))
            say(args.name, f"[scheduled at +{at:g}s] {cmd} = {COMMANDS[cmd]}")
            commands.put_nowait(cmd)

    threading.Thread(target=read_keyboard, daemon=True).start()
    scheduler = asyncio.create_task(run_schedule())
    try:
        while True:
            cmd = (await commands.get()).strip().lower()
            if cmd == "p":
                zk.pause()
                say(args.name, "paused: no heartbeats (frozen)")
            elif cmd == "r":
                zk.resume()
                say(args.name, "resumed")
            elif cmd == "s":
                try:
                    say(args.name, f"holder={await holder()}  server={zk.address}  "
                                   f"state={zk.state.value}")
                except SessionExpiredError:
                    say(args.name, "session expired; restart this contender to rejoin")
                except ZKError as e:
                    say(args.name, f"error: {type(e).__name__}")
            elif cmd == "q":
                break
            if task.done() and task.exception():
                say(args.name, f"stopped: {type(task.exception()).__name__}")
    except (EOFError, KeyboardInterrupt):
        pass
    finally:
        task.cancel()
        scheduler.cancel()
        if zk.state == KeeperState.CONNECTED:
            say(args.name, "releasing and leaving")
        await zk.close()


def main():
    p = argparse.ArgumentParser(description="Lock / election contender for demos")
    p.add_argument("--recipe", choices=["lock", "election"], default="lock")
    p.add_argument("--name", required=True)
    p.add_argument("--path", help="lock or election node (default /demo/lock or /demo/election)")
    p.add_argument("--config", default="cluster.json")
    p.add_argument("--session-timeout", type=int, default=3000, help="ms")
    p.add_argument("--server", help="connect to this server (host:port) first; "
                                    "failover still goes to the others")
    p.add_argument("--do", help="run commands on a schedule, seconds after start, "
                                "e.g. \"p@20 r@28 s@29\" (typed commands still work)")
    try:
        asyncio.run(run(p.parse_args()))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
