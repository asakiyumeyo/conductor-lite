"""Conductor Lite command line."""

import argparse
import json
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

from . import store as s


def parser():
    p = argparse.ArgumentParser(
        prog="conductor-lite",
        description="Local or Slurm queue with an optional monitoring hub",
    )
    p.add_argument("--version", action="version", version="Conductor Lite 0.1.0")
    sub = p.add_subparsers(dest="action", required=True)
    demo = sub.add_parser("demo", help="start an isolated local sample and a dashboard")
    demo.add_argument("--port", type=int, default=8765)
    init = sub.add_parser("init", help="initialize an empty workspace")
    init.add_argument("--site", default="desk")
    init.add_argument("--backend", choices=["local", "slurm"], default="local")
    add = sub.add_parser("add", help="import trusted jobs, one JSON object per line")
    add.add_argument("file", type=Path, nargs="?", default=Path("jobs.jsonl"))
    run = sub.add_parser("run", help="refill slots, Ctrl+C stops the agent only")
    mode = run.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="poll and refill once")
    mode.add_argument("--drain", action="store_true", help="exit when finished")
    status = sub.add_parser("status", help="inspect ledger, including logs and errors")
    status.add_argument("--json", action="store_true")
    status.add_argument("--limit", type=int, default=100)
    sub.add_parser("pause", help="pause new submissions")
    sub.add_parser("resume", help="allow new submissions")
    sub.add_parser("doctor", help="check the local environment without submitting jobs")
    key = sub.add_parser("key", help="show the monitoring secret or install from stdin")
    key.add_argument("--install", action="store_true")
    hub = sub.add_parser("hub", help="start read-only monitoring on loopback")
    hub.add_argument("--port", type=int, default=8765)
    hub.add_argument(
        "--stale", type=int, default=90, help="seconds before marking a site offline"
    )
    resolve = sub.add_parser(
        "resolve", help="record a verified final outcome for an unknown job"
    )
    resolve.add_argument("id")
    resolve.add_argument(
        "--as", choices=["succeeded", "failed"], dest="outcome", required=True
    )
    resolve.add_argument("--evidence", required=True)
    return p


def key(install):
    file = s.DATA / "token"
    if install:
        if sys.stdin.isatty():
            import getpass

            value = getpass.getpass("Hub key: ").strip()
        else:
            value = sys.stdin.readline(128).strip()
        if not re.fullmatch("[0-9a-f]{64}", value):
            raise ValueError("expected a 64-character hex key produced by the hub")
        with tempfile.NamedTemporaryFile(mode="w", dir=s.DATA, delete=False) as f:
            print(value, file=f)
        os.replace(f.name, file)
    else:
        print(file.read_text().strip())


def doctor(db, cfg):
    print("Workspace", s.HOME, "·", cfg["backend"], "·", cfg["site"])
    check = db.execute("PRAGMA quick_check").fetchone()[0]
    print("SQLite", check)
    free = shutil.disk_usage(s.HOME).free // 1048576
    print("Free MiB", free, "· threshold", cfg["min_free_mb"])
    ok = check == "ok" and free >= cfg["min_free_mb"]
    if cfg["backend"] == "slurm":
        for exe in ("sbatch", "squeue", "sacct"):
            print(exe, shutil.which(exe) or "missing")
            ok &= bool(shutil.which(exe))
    print("Monitor", "configured (not contacted)" if cfg["hub_url"] else "disabled")
    return int(not ok)


def demo(port):
    import threading

    from .agent import run
    from .dashboard import HTML
    from .hub import _Hub

    if not 1 <= port <= 65535:
        raise ValueError("port must be 1..65535")
    s.init("demo", "local")
    cfg, db = s.open_workspace()
    try:
        cfg.update(hub_url=f"http://127.0.0.1:{port}", interval=1)
        s.CONFIG.write_text(json.dumps(cfg, indent=2) + "\n")
        with _Hub(s.HOME, port, 90, HTML) as server:
            s.add(db, Path("jobs.jsonl"))
            print("Open", cfg["hub_url"], "· Ctrl+C to stop the demo", flush=True)
            if sys.stdout.isatty():
                print(
                    "Private demo key:",
                    (s.DATA / "token").read_text().strip(),
                    flush=True,
                )
            else:
                print(
                    "Use the key command in this directory to view the demo key.",
                    flush=True,
                )
            t = threading.Thread(target=server.serve_forever, daemon=True)
            t.start()
            try:
                return run(db, cfg, False, False)
            finally:
                server.shutdown()
                t.join()
    finally:
        db.close()


def main(argv=None):
    os.umask(0o077)
    args = sys.argv[1:] if argv is None else argv
    if len(args) == 2 and args[0] == "_worker":
        from .worker import supervise

        return supervise(args[1])
    a = parser().parse_args(args)
    if a.action == "demo":
        return demo(a.port)
    if a.action == "init":
        s.init(a.site, a.backend)
        print("Created config.json and jobs.jsonl. Review before add and run.")
        return 0
    cfg, db = s.open_workspace()
    try:
        if a.action == "run":
            from .agent import run

            return run(db, cfg, a.once, a.drain)
        if a.action == "hub":
            from .hub import serve

            if not 1 <= a.port <= 65535 or not 1 <= a.stale <= 604800:
                raise ValueError("invalid port or stale threshold")
            print(
                f"View http://127.0.0.1:{a.port}/ · run key in another terminal",
                flush=True,
            )
            serve(s.HOME, a.port, a.stale)
        if a.action == "key":
            key(a.install)
        if a.action == "doctor":
            return doctor(db, cfg)
        if a.action == "add":
            print(json.dumps(s.add(db, a.file)))
        if a.action in ("pause", "resume"):
            with db:
                db.execute("UPDATE settings SET paused=?", (a.action == "pause",))
            print("Paused" if s.paused(db) else "Ready")
        if a.action == "status":
            if not 1 <= a.limit <= 10000:
                raise ValueError("--limit must be 1..10000")
            db.execute("BEGIN")
            state = {
                "site": cfg["site"],
                "backend": cfg["backend"],
                "paused": s.paused(db),
                "counts": s.counts(db),
                "jobs": s.recent(db, a.limit),
            }
            if a.json:
                print(json.dumps(state))
            else:
                print(
                    cfg["site"],
                    "paused" if state["paused"] else "ready",
                    state["counts"],
                )
                for job in state["jobs"]:
                    print(job["id"], job["state"], job["native"], repr(job["error"]))
                print("Logs: .lite/logs/")
        if a.action == "resolve":
            if not a.evidence.strip():
                raise ValueError("record proof of termination first")
            with s.exclusive(), db:
                r = db.execute(
                    "SELECT * FROM jobs WHERE id=? AND state='unknown'", (a.id,)
                ).fetchone()
                if not r:
                    raise ValueError("resolve accepts unknown jobs only")
                db.execute(
                    "INSERT INTO decisions VALUES(?,?,?,?,?)",
                    (r["id"], r["native"], a.outcome, a.evidence, time.time()),
                )
                s.update(db, r, a.outcome, r["native"], "operator verified")
    finally:
        db.close()
    return 0


def entry():
    try:
        return main()
    except KeyboardInterrupt:
        return 130
    except (ValueError, TypeError, OSError, RuntimeError, sqlite3.Error) as exc:
        print("Error:", exc, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(entry())
