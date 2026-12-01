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

Killing the server a contender is connected to shows client failover: the
contender prints SUSPENDED, then RECONNECTED on another server, and it
keeps its place in the queue (same session, same ephemeral node).
"""

import argparse
import asyncio
import time

from zk.client import KeeperState, SessionExpiredError, ZKClient
from zk.common.config import ClusterConfig
from zk.common.errors import ZKError
from zk.recipes import LeaderElection, Lock


def say(name, text):
    print(f"{time.strftime('%H:%M:%S')} [{name}] {text}", flush=True)


async def run(args):
    config = ClusterConfig.load(args.config)
    zk = ZKClient([s.client_address for s in config.servers.values()],
                  session_timeout_ms=args.session_timeout)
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
    try:
        while True:
            cmd = (await asyncio.to_thread(input)).strip().lower()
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
    try:
        asyncio.run(run(p.parse_args()))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
