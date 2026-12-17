"""A detached, one-job supervisor. Its receipt survives loss of the agent."""

import json
import os
import subprocess
import time


def supervise(token):
    # Only a parent-created request in the current workspace is accepted.
    from .store import DATA, connect, job_path

    db = connect()
    row = db.execute(
        "SELECT * FROM jobs WHERE token=? AND state='submitting'", (token,)
    ).fetchone()
    if row is None:
        return 1
    with db:
        claimed = db.execute(
            """UPDATE jobs SET native=?,state='running',updated=?
                                 WHERE token=? AND state='submitting'""",
            (str(os.getpid()), time.time(), token),
        )
    db.close()
    if not claimed.rowcount:
        return 1
    rc, error = None, ""
    spec = json.loads(row["spec"])
    path = DATA / "logs" / row["id"]
    try:
        with (
            path.with_suffix(".out").open("xb") as stdout,
            path.with_suffix(".err").open("xb") as stderr,
        ):
            rc = subprocess.run(
                spec["argv"],
                cwd=job_path(spec),
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
                check=False,
            ).returncode
        if rc:
            error = f"exit {rc}"
    except (ValueError, OSError) as exc:
        error = str(exc)[:400]
    receipt = DATA / (token + ".done")
    temp = receipt.with_suffix(".tmp")
    with temp.open("x") as f:
        json.dump({"token": token, "code": rc, "error": error}, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp, receipt)
    return 0
