"""Reservation precedes every external side effect. Unknowns retain capacity."""

import json
import os
import shutil
import subprocess
import sys
import threading
import time
import zipimport

from .resources import sample
from .store import DATA, HOME, counts, exclusive, job_path, paused, recent, update


def worker_command(token):
    if isinstance(__loader__, zipimport.zipimporter):
        return [sys.executable, "-I", __loader__.archive, "_worker", token]
    return [sys.executable, "-B", "-m", "conductor_lite", "_worker", token]


def local_poll(db, row):
    receipt = DATA / (row["token"] + ".done")
    if receipt.exists():
        try:
            result = json.loads(receipt.read_bytes())
            if (
                type(result) is not dict
                or result.get("token") != row["token"]
                or type(result.get("error")) is not str
                or (result.get("code") is not None and type(result["code"]) is not int)
                or "code" not in result
            ):
                raise ValueError("invalid receipt")
        except (ValueError, OSError):
            update(db, row, "unknown", row["native"], "unreadable or invalid receipt")
            return
        state = "succeeded" if result["code"] == 0 and not result["error"] else "failed"
        update(db, row, state, row["native"], result["error"])
    elif row["state"] == "submitting":
        # Detached child claims via CAS. A late child cannot start after this transition.
        if time.time() - row["updated"] > 30:
            with db:
                db.execute(
                    """UPDATE jobs SET state='unknown',error='missing supervisor acknowledgement'
                           WHERE token=? AND state='submitting'""",
                    (row["token"],),
                )
    elif row["state"] == "running":
        try:
            os.kill(int(row["native"]), 0)
        except (ProcessLookupError, PermissionError):
            update(
                db,
                row,
                "unknown",
                row["native"],
                "supervisor lost, check output before resolving",
            )


def launch(db, cfg, row, children):
    spec = json.loads(row["spec"])
    local = cfg["backend"] == "local"
    cwd = job_path(spec)
    path = DATA / "logs" / row["id"]
    with db:
        db.execute("BEGIN IMMEDIATE")
        if paused(db):
            return False
        changed = db.execute(
            """UPDATE jobs SET state='submitting',updated=?
                                WHERE token=? AND state='queued'""",
            (time.time(), row["token"]),
        )
        if not changed.rowcount:
            return False
    if local:
        try:
            child = subprocess.Popen(
                worker_command(row["token"]),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
                close_fds=True,
            )
            children.append(child)
        except OSError as exc:
            db.execute(
                "UPDATE jobs SET state='failed',error=? WHERE token=? AND state='submitting'",
                (str(exc), row["token"]),
            )
            db.commit()
        return True
    from . import slurm

    current = db.execute("SELECT * FROM jobs WHERE token=?", (row["token"],)).fetchone()
    try:
        native = slurm.submit(
            row["token"],
            spec["argv"],
            cwd,
            path.with_suffix(".out"),
            path.with_suffix(".err"),
            cfg["slurm_args"],
        )
        if db.execute("SELECT 1 FROM jobs WHERE native=?", (native,)).fetchone():
            raise RuntimeError("duplicate scheduler id")
    except (RuntimeError, OSError, ValueError, TypeError) as exc:
        update(db, current, "unknown", "", str(exc))
        return False
    update(db, current, "pending", native)
    return True


def tick(db, cfg, children):
    children[:] = [c for c in children if c.poll() is None]
    is_slurm = cfg["backend"] == "slurm"
    rows = db.execute("""SELECT * FROM jobs WHERE state IN
                      ('running','pending','submitting','unknown') ORDER BY seq""").fetchall()
    native_count = 0
    hold = "none"
    if is_slurm:
        from . import slurm

        for row in rows:
            if row["state"] == "submitting":
                update(
                    db,
                    row,
                    "unknown",
                    "",
                    "interrupted submission, check scheduler by token",
                )
        ids = [r["native"] for r in rows if r["native"]]
        try:
            native_count, states = slurm.probe(ids)
            for r in rows:
                if r["native"]:
                    state = states.get(r["native"], "unknown")
                    update(
                        db,
                        r,
                        state,
                        r["native"],
                        "no terminal evidence" if state == "unknown" else "",
                    )
        except (RuntimeError, OSError, ValueError, TypeError) as exc:
            print(f"Slurm probe unavailable: {exc}", file=sys.stderr, flush=True)
            hold = "probe"
    else:
        for row in rows:
            local_poll(db, row)
    tally = counts(db)
    busy = sum(tally[s] for s in ("running", "pending", "submitting", "unknown"))
    # Account jobs include third-party submissions. Never add our known live IDs twice.
    reserved = max(busy, native_count + tally["unknown"]) if is_slurm else busy
    free = shutil.disk_usage(HOME).free // 1048576
    metrics = None if is_slurm else sample()
    if paused(db):
        hold = "paused"
    elif any(
        cfg.get("max_" + k) is not None
        and (not metrics or metrics[k] >= cfg["max_" + k])
        for k in ("cpu", "ram")
    ):
        hold = "resource" if metrics else "probe"
    elif hold != "probe":
        if free < cfg["min_free_mb"]:
            hold = "disk"
        elif (
            is_slurm
            and db.execute(
                "SELECT 1 FROM jobs WHERE state='unknown' AND native=''"
            ).fetchone()
        ):
            hold = "unknown"
        elif reserved >= cfg["slots"]:
            hold = "unknown" if tally["unknown"] else "full"
        else:
            capacity = min(cfg["slots"] - reserved, 32)
            batch = db.execute(
                "SELECT * FROM jobs WHERE state='queued' ORDER BY seq LIMIT ?",
                (capacity,),
            ).fetchall()
            for row in batch:
                try:
                    cwd = job_path(json.loads(row["spec"]))
                    if shutil.disk_usage(cwd).free // 1048576 < cfg["min_free_mb"]:
                        hold = "disk"
                        break
                except (OSError, ValueError) as exc:
                    update(db, row, "failed", "", str(exc))
                    continue
                if not launch(db, cfg, row, children):
                    hold = "paused" if paused(db) else "unknown"
                    break
                reserved += 1
            if reserved >= cfg["slots"] and hold == "none":
                hold = "full"
    return {
        "site": cfg["site"],
        "backend": cfg["backend"],
        "counts": counts(db),
        "slots": cfg["slots"],
        "host": metrics,
        "paused": paused(db),
        "hold": hold,
        "free_mb": free,
        "sampled": time.time(),
        "recent": recent(db, 12, public=True),
    }


class Reporter:
    """One sender and one replaceable snapshot. A slow monitor never owns the queue."""

    def __init__(self, url):
        self.url = url
        self.cond = threading.Condition()
        self.latest = None
        self.closing = False
        self.thread = threading.Thread(target=self.send, daemon=True)
        self.thread.start()

    def offer(self, data):
        with self.cond:
            self.latest = data
            self.cond.notify()

    def close(self):
        with self.cond:
            self.closing = True
            self.cond.notify()
        self.thread.join(timeout=3.5)

    def send(self):
        from .hub import push

        failed = False
        while True:
            with self.cond:
                self.cond.wait_for(lambda: self.latest is not None or self.closing)
                if self.latest is None:
                    return
                data, self.latest = self.latest, None
            try:
                push(HOME, self.url, data)
                if failed:
                    print("monitor reconnected", file=sys.stderr, flush=True)
                failed = False
            except (OSError, RuntimeError, ValueError) as exc:
                if not failed:
                    print(
                        "monitor offline:",
                        type(exc).__name__,
                        file=sys.stderr,
                        flush=True,
                    )
                failed = True


def run(db, cfg, once, drain):
    with exclusive():
        reporter = Reporter(cfg["hub_url"]) if cfg["hub_url"] else None
        try:
            return loop(db, cfg, once, drain, reporter)
        finally:
            if reporter:
                reporter.close()


def loop(db, cfg, once, drain, reporter):
    children = []
    last = None
    while True:
        snapshot = tick(db, cfg, children)
        summary = (snapshot["counts"], snapshot["hold"])
        if summary != last:
            print(json.dumps({"counts": summary[0], "hold": summary[1]}), flush=True)
            last = summary
        if reporter:
            reporter.offer(snapshot)
        if once:
            return int(snapshot["hold"] in ("probe", "unknown"))
        if drain:
            c = snapshot["counts"]
            if not any(c[k] for k in ("running", "pending", "submitting")):
                if c["queued"] == 0:
                    return int(bool(c["unknown"] or c["failed"]))
                if snapshot["hold"] in ("unknown", "disk", "probe"):
                    return 2
        time.sleep(cfg["interval"])
