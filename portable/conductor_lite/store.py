"""One local SQLite ledger per workspace. Only the CLI writes jobs into it."""

import json
import re
import secrets
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

STATES = (
    "queued",
    "submitting",
    "pending",
    "running",
    "succeeded",
    "failed",
    "unknown",
)
ACTIVE = ("submitting", "pending", "running", "unknown")
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,47}")
HOME = Path.cwd()
DATA = HOME / ".lite"
CONFIG = HOME / "config.json"
DEFAULTS = {
    "site": "desk",
    "backend": "local",
    "slots": 2,
    "interval": 2,
    "min_free_mb": 128,
    "slurm_args": [],
    "hub_url": "",
}


def validate(cfg):
    if type(cfg) is not dict or set(cfg) - {"max_cpu", "max_ram"} != set(DEFAULTS):
        raise ValueError("config.json requires exactly: " + ", ".join(DEFAULTS))
    if not isinstance(cfg["site"], str) or not NAME.fullmatch(cfg["site"]):
        raise ValueError("site must be a simple name, 1–48 characters")
    if cfg["backend"] not in ("slurm", "local"):
        raise ValueError("backend must be local or slurm")
    for k, low, high in [("slots", 1, 1024), ("min_free_mb", 0, 10**12)]:
        if type(cfg[k]) is not int or not low <= cfg[k] <= high:
            raise ValueError(f"{k} must be an integer in {low}..{high}")
    if type(cfg["interval"]) not in (float, int) or not 0.2 <= cfg["interval"] <= 3600:
        raise ValueError("interval must be 0.2..3600 seconds")
    if cfg["backend"] == "slurm" and cfg["interval"] < 5:
        raise ValueError("use interval >= 5 seconds for Slurm")
    if not isinstance(cfg["slurm_args"], list) or not all(
        isinstance(x, str) for x in cfg["slurm_args"]
    ):
        raise ValueError("slurm_args must be a list of strings")
    if cfg["backend"] == "slurm" or cfg["slurm_args"]:
        from .slurm import validate_args

        validate_args(cfg["slurm_args"])
    if not isinstance(cfg["hub_url"], str):
        raise TypeError("hub_url must be a string")
    if cfg["hub_url"]:
        from .hub import validate_url

        validate_url(cfg["hub_url"])
    for name in ("max_cpu", "max_ram"):
        if cfg.get(name) is not None and (
            cfg["backend"] != "local"
            or type(cfg[name]) is not int
            or not 1 <= cfg[name] <= 100
        ):
            raise ValueError(f"{name} must be an integer 1..100 for Linux local mode")
    return cfg


def connect():
    db = sqlite3.connect(DATA / "queue.db", timeout=15)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA synchronous=FULL")
    return db


def init(name, backend):
    cfg = validate(
        dict(
            DEFAULTS,
            site=name,
            backend=backend,
            interval=15 if backend == "slurm" else 2,
        )
    )
    if any(p.exists() for p in (CONFIG, DATA, HOME / "jobs.jsonl")):
        raise ValueError("choose a new workspace, init does not overwrite files")
    DATA.mkdir(mode=0o700)
    (DATA / "logs").mkdir()
    (DATA / "token").write_text(secrets.token_hex(32) + "\n")
    with CONFIG.open("x") as f:
        print(json.dumps(cfg, indent=2), file=f)
    with (HOME / "jobs.jsonl").open("x") as f:
        for i in range(1, 4):
            cmd = f"import time; time.sleep({i}); print({i} ** 2)"
            print(
                json.dumps({"id": f"example-{i}", "argv": ["python3", "-c", cmd]}),
                file=f,
            )
    db = connect()
    with db:
        db.executescript("""
          CREATE TABLE settings(paused INTEGER NOT NULL, backend TEXT NOT NULL, site TEXT NOT NULL);
          CREATE TABLE jobs(seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE,
              spec TEXT NOT NULL, token TEXT NOT NULL UNIQUE, state TEXT NOT NULL,
              native TEXT NOT NULL DEFAULT '', error TEXT NOT NULL DEFAULT '',
              updated REAL NOT NULL);
          CREATE INDEX jobs_state ON jobs(state, seq);
          CREATE INDEX jobs_time ON jobs(updated DESC, seq DESC);
          CREATE TABLE decisions(id TEXT, native TEXT, state TEXT, evidence TEXT, updated REAL);
        """)
        db.execute("INSERT INTO settings VALUES(0,?,?)", (backend, name))
    db.close()


def open_workspace():
    if not (DATA / "queue.db").is_file():
        raise ValueError("run init in an empty working directory first")
    cfg = validate(json.loads(CONFIG.read_text(encoding="utf-8")))
    db = connect()
    backend, site = db.execute("SELECT backend,site FROM settings").fetchone()
    if (cfg["backend"], cfg["site"]) != (backend, site):
        raise ValueError("site/backend are pinned at init, use a separate workspace")
    return cfg, db


@contextmanager
def exclusive():
    import fcntl

    with (DATA / "agent.lock").open("a") as f:
        try:
            fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("an agent already owns this workspace") from None
        yield


def job_path(spec):
    p = Path(spec["cwd"])
    full = (HOME / p).resolve()
    if p.is_absolute() or not full.is_relative_to(HOME) or not full.is_dir():
        raise ValueError("cwd must be an existing directory within the workspace")
    return full


def canonical(obj):
    if type(obj) is not dict or set(obj) - {"id", "argv", "cwd"}:
        raise ValueError("expected a job with id, argv and optional cwd")
    obj.setdefault("cwd", ".")
    if not isinstance(obj.get("id"), str) or not NAME.fullmatch(obj["id"]):
        raise ValueError("invalid job id")
    args = obj.get("argv")
    if (
        not isinstance(args, list)
        or not args
        or not all(isinstance(x, str) and "\0" not in x for x in args)
        or not args[0].strip()
    ):
        raise ValueError("argv must be a nonempty string array with a command")
    if not isinstance(obj["cwd"], str):
        raise TypeError("invalid cwd")
    job_path(obj)
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)


def add(db, path):
    new = old = 0
    with path.open(encoding="utf-8") as f, db:
        db.execute("BEGIN IMMEDIATE")
        for n, line in enumerate(f, 1):
            if not line.strip():
                continue
            try:
                obj = json.loads(line)
                spec = canonical(obj)
                row = db.execute(
                    "SELECT spec FROM jobs WHERE id=?", (obj["id"],)
                ).fetchone()
                if row:
                    if spec != row["spec"]:
                        raise ValueError(
                            "ID already exists with a different command or cwd"
                        )
                    old += 1
                    continue
                db.execute(
                    "INSERT INTO jobs(id,spec,token,state,updated) VALUES(?,?,?,'queued',?)",
                    (obj["id"], spec, secrets.token_hex(12), time.time()),
                )
                new += 1
            except (ValueError, TypeError) as exc:
                raise ValueError(f"line {n}: {exc}") from None
    return {"added": new, "existing": old}


def counts(db):
    result = dict.fromkeys(STATES, 0)
    result.update(dict(db.execute("SELECT state,COUNT(*) FROM jobs GROUP BY state")))
    return result


def paused(db):
    return bool(db.execute("SELECT paused FROM settings").fetchone()[0])


def update(db, row, state, native="", error=""):
    if (row["state"], row["native"], row["error"]) == (state, native, error):
        return
    with db:
        changed = db.execute(
            """UPDATE jobs SET state=?,native=?,error=?,updated=?
                                WHERE token=? AND state=?""",
            (state, native, error[:400], time.time(), row["token"], row["state"]),
        )
        if not changed.rowcount:
            raise ValueError("job state changed unexpectedly")


def recent(db, limit, public=False):
    cols = "id,state,native" if public else "id,state,native,error,updated,token"
    return [
        dict(r)
        for r in db.execute(
            f"SELECT {cols} FROM jobs ORDER BY updated DESC,seq DESC LIMIT ?", (limit,)
        )
    ]
