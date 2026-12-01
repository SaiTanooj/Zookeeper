"""Tiny command-line client.

One command, one session (the session closes when the command ends):
    python -m zk.tools.cli create /app hello
    python -m zk.tools.cli create /app/task- job --sequential
    python -m zk.tools.cli get /app
    python -m zk.tools.cli set /app world --version 0
    python -m zk.tools.cli ls /app
    python -m zk.tools.cli stat /app
    python -m zk.tools.cli delete /app
    python -m zk.tools.cli sync
    python -m zk.tools.cli status
    python -m zk.tools.cli --server 127.0.0.1:2182 get /app     # start on this server
    python -m zk.tools.cli --server 127.0.0.1:2182 --only get /app   # and never leave it
    python -m zk.tools.cli get /app --watch      # wait for the next change, then exit

Interactive shell (one session kept open - good for ephemeral nodes and watches):
    python -m zk.tools.cli shell
    zk> create /workers/w1 busy --ephemeral
    zk> ls /workers --watch        # prints an event when a child comes or goes
    zk> pause 10                   # stop heartbeats for 10 s (the session expires)
    zk> quit                       # session closes, /workers/w1 disappears

The shell also prints every connection change (SUSPENDED, RECONNECTED,
EXPIRED), so killing the server it uses shows the client failing over.
"""

import argparse
import asyncio
import shlex

from zk.client import ZKClient
from zk.common.config import ClusterConfig
from zk.common.errors import ZKError
from zk.common.zxid import zxid_str


def build_parser():
    p = argparse.ArgumentParser(description="ZooKeeper-style command-line client")
    p.add_argument("--config", default="cluster.json", help="cluster config (for server list)")
    p.add_argument("--server", help="connect to this server (host:port) first; if it fails, "
                                    "the client fails over to the other servers in --config")
    p.add_argument("--only", action="store_true",
                   help="with --server: use only that server (no failover)")
    p.add_argument("--session-timeout", type=int, default=6000, help="session timeout (ms)")
    p.add_argument("--name", help="label shown in the status tool's client list "
                                  "(default: 'cli <command>')")
    sub = p.add_subparsers(dest="cmd", required=True)
    add_commands(sub)
    sub.add_parser("shell", help="interactive shell with one session")
    return p


def add_commands(sub):
    c = sub.add_parser("create", help="create a znode")
    c.add_argument("path")
    c.add_argument("data", nargs="?", default="")
    c.add_argument("--sequential", action="store_true")
    c.add_argument("--ephemeral", action="store_true")

    for name in ("get", "ls", "stat"):
        r = sub.add_parser(name)
        r.add_argument("path")
        r.add_argument("--watch", action="store_true", help="leave a one-time watch")

    s = sub.add_parser("set", help="set a znode's data")
    s.add_argument("path")
    s.add_argument("data")
    s.add_argument("--version", type=int, default=-1)

    d = sub.add_parser("delete", help="delete a znode")
    d.add_argument("path")
    d.add_argument("--version", type=int, default=-1)

    sub.add_parser("sync", help="catch the server up with the leader").add_argument(
        "path", nargs="?", default="/")
    sub.add_parser("status", help="role of the connected server")


def print_stat(stat):
    print(f"  czxid={zxid_str(stat.czxid)}  mzxid={zxid_str(stat.mzxid)}  "
          f"version={stat.version}  cversion={stat.cversion}  "
          f"children={stat.num_children}  data_length={stat.data_length}  "
          f"ephemeral_owner={stat.ephemeral_owner}")


def print_event(event):
    print(f"\n[watch] {event.type.name} {event.path} (zxid {zxid_str(event.zxid)})")


async def run_command(zk, args, on_event=print_event):
    """Run one parsed command on an open client."""
    watch = on_event if getattr(args, "watch", False) else None
    if args.cmd == "create":
        path = await zk.create(args.path, args.data.encode(),
                               ephemeral=args.ephemeral, sequential=args.sequential)
        print(f"created {path}")
    elif args.cmd == "get":
        data, stat = await zk.get_data(args.path, watch=watch)
        print(data.decode(errors="replace"))
        print_stat(stat)
    elif args.cmd == "set":
        print_stat(await zk.set_data(args.path, args.data.encode(), args.version))
    elif args.cmd == "ls":
        print(await zk.get_children(args.path, watch=watch))
    elif args.cmd == "stat":
        stat = await zk.exists(args.path, watch=watch)
        if stat:
            print_stat(stat)
        else:
            print("does not exist")
    elif args.cmd == "delete":
        await zk.delete(args.path, args.version)
        print(f"deleted {args.path}")
    elif args.cmd == "sync":
        await zk.sync(args.path)
        print(f"synced (server now at zxid {zxid_str(zk.last_zxid)})")
    elif args.cmd == "status":
        for k, v in (await zk.status()).items():
            print(f"  {k:18} {v}")


async def shell(zk):
    parser = argparse.ArgumentParser(prog="", add_help=False, exit_on_error=False)
    add_commands(parser.add_subparsers(dest="cmd", required=True))
    zk.add_listener(lambda state: print(f"\n[session] {state.value} "
                                        f"(server {zk.address or '-'})"))
    print(f"session {zk.session_id:#x}. Commands: create get set ls stat delete sync "
          f"status pause quit   (--watch on get/ls/stat)")
    while True:
        line = (await asyncio.to_thread(input, "zk> ")).strip().lstrip("\ufeff")  # BOM from Windows pipes
        if line in ("quit", "exit"):
            return
        if not line:
            continue
        if line.startswith("pause"):
            seconds = float(line.split()[1]) if len(line.split()) > 1 else 10.0
            print(f"no heartbeats for {seconds:g} s (session timeout {zk.session_timeout_ms} ms)")
            zk.pause()
            await asyncio.sleep(seconds)
            zk.resume()
            print("resumed")
            continue
        try:
            await run_command(zk, parser.parse_args(shlex.split(line)))
        except ZKError as e:
            print(f"error: {type(e).__name__}: {e}")
        except (argparse.ArgumentError, SystemExit):
            print(f"bad command: {line!r}")


async def main_async(args):
    servers = [s.client_address for s in ClusterConfig.load(args.config).servers.values()]
    if args.server:
        # The chosen server first, the rest of the cluster as failover targets.
        servers = [args.server] if args.only else \
            [args.server] + [a for a in servers if a != args.server]
    async with ZKClient(servers, session_timeout_ms=args.session_timeout,
                        shuffle=not args.server, name=args.name or f"cli {args.cmd}") as zk:
        print(f"(connected to {zk.address}, session {zk.session_id:#x})")
        if args.cmd == "shell":
            await shell(zk)
        elif getattr(args, "watch", False):
            fired = asyncio.Event()

            def on_event(event):
                print_event(event)
                fired.set()
            await run_command(zk, args, on_event)
            print("waiting for the watch to fire (Ctrl+C to stop)...")
            await fired.wait()
        else:
            await run_command(zk, args)


def main():
    args = build_parser().parse_args()
    try:
        asyncio.run(main_async(args))
    except ZKError as e:
        print(f"error: {type(e).__name__}: {e}")
        raise SystemExit(1)
    except (KeyboardInterrupt, EOFError):
        pass


if __name__ == "__main__":
    main()
