"""Portable Slurm CLI adapter for Conductor Lite."""

from __future__ import annotations

import os
import pwd
import re
import shlex
import subprocess
from pathlib import Path

_COMMAND_TIMEOUT_SECONDS = 15
_SACCT_BATCH_SIZE = 100

_TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,47}")
_JOB_ID_RE = re.compile(r"[0-9]{1,20}")
_ACTIVE_JOB_ID_RE = re.compile(r"[0-9]{1,20}(?:_[0-9]{1,20})?")

_ALLOWED_ARGS = frozenset(
    {
        "partition",
        "account",
        "time",
        "mem",
        "mem-per-cpu",
        "mem-per-gpu",
        "cpus-per-task",
        "cpus-per-gpu",
        "qos",
        "gres",
        "gpus",
        "gpus-per-task",
        "gpus-per-node",
        "nodes",
        "ntasks",
        "ntasks-per-node",
        "threads-per-core",
        "constraint",
    }
)

_LONG_STATES = {
    "PENDING": "pending",
    "REQUEUED": "pending",
    "REQUEUE_HOLD": "pending",
    "REQUEUE_FED": "pending",
    "RUNNING": "running",
    "CONFIGURING": "running",
    "COMPLETING": "running",
    "SIGNALING": "running",
    "STAGE_OUT": "running",
    "RESIZING": "running",
    "SUSPENDED": "running",
    "STOPPED": "running",
    "COMPLETED": "succeeded",
    "FAILED": "failed",
    "CANCELLED": "failed",
    "TIMEOUT": "failed",
    "OUT_OF_MEMORY": "failed",
    "NODE_FAIL": "failed",
    "PREEMPTED": "failed",
    "BOOT_FAIL": "failed",
    "DEADLINE": "failed",
    "SPECIAL_EXIT": "failed",
    "REVOKED": "failed",
    "UNKNOWN": "unknown",
}

_SHORT_STATES = {
    "PD": "pending",
    "RQ": "pending",
    "RH": "pending",
    "RF": "pending",
    "R": "running",
    "CF": "running",
    "CG": "running",
    "SO": "running",
    "SI": "running",
    "RS": "running",
    "S": "running",
    "ST": "running",
    "CD": "succeeded",
    "F": "failed",
    "CA": "failed",
    "TO": "failed",
    "NF": "failed",
    "OOM": "failed",
    "PR": "failed",
    "BF": "failed",
    "DL": "failed",
    "SE": "failed",
    "RV": "failed",
}


def validate_args(args: list[str]) -> None:
    """Validate operator-supplied Slurm resource options."""
    if not isinstance(args, (list, tuple)):
        raise TypeError("args must be a list of strings")
    seen: set[str] = set()
    for item in args:
        if not isinstance(item, str):
            raise TypeError("args must contain strings")
        if any(ord(ch) < 32 or ord(ch) == 127 for ch in item):
            raise ValueError("args must not contain control characters")
        if not item.startswith("--"):
            raise ValueError("resource options must use --key=value")
        key, sep, value = item[2:].partition("=")
        if not sep:
            raise ValueError("resource options must use --key=value")
        if key not in _ALLOWED_ARGS:
            raise ValueError(f"unsupported Slurm option: {key}")
        if key in seen:
            raise ValueError(f"duplicate Slurm option: {key}")
        if not value or any(ch.isspace() for ch in value):
            raise ValueError(f"invalid value for Slurm option: {key}")
        seen.add(key)


def _safe_absolute_path(
    value: object, name: str, *, no_slurm_pattern: bool = False
) -> Path:
    if isinstance(value, Path):
        path = value
    elif isinstance(value, (str, os.PathLike)):
        try:
            path = Path(value)
        except TypeError as exc:
            raise ValueError(f"{name} must be an absolute path") from exc
    else:
        raise TypeError(f"{name} must be an absolute path")
    if not path.is_absolute():
        raise ValueError(f"{name} must be an absolute path")
    text = str(path)
    if not text or any(ord(ch) < 32 or ord(ch) == 127 for ch in text):
        raise ValueError(f"{name} must be a safe absolute path")
    if no_slurm_pattern and "%" in text:
        raise ValueError(f"{name} must not contain a Slurm filename pattern")
    return path


def _clean_env() -> dict[str, str]:
    env: dict[str, str] = {}
    for key, value in os.environ.items():
        upper = key.upper()
        if upper.startswith(("SBATCH_", "SQUEUE_", "SACCT_")):
            continue
        if upper.startswith("SLURM_") and ("FORMAT" in upper or "PARSABLE" in upper):
            continue
        if upper.startswith("SLURM_JSON"):
            continue
        env[key] = value
    return env


def _run_cli(
    cmd: list[str],
    *,
    input_text: str | None = None,
    cwd: str | None = None,
) -> subprocess.CompletedProcess[str]:
    options: dict[str, object] = {
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
        "capture_output": True,
        "timeout": _COMMAND_TIMEOUT_SECONDS,
        "env": _clean_env(),
        "cwd": cwd,
    }
    if input_text is None:
        options["stdin"] = subprocess.DEVNULL
    else:
        options["input"] = input_text
    try:
        return subprocess.run(cmd, check=False, **options)
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"{cmd[0]} timed out") from exc
    except OSError as exc:
        raise RuntimeError(f"{cmd[0]} unavailable") from exc


def _command_failure(
    name: str, result: subprocess.CompletedProcess[str]
) -> RuntimeError:
    detail = (result.stderr or "").strip().replace("\n", " ")
    if len(detail) > 200:
        detail = detail[:200]
    message = f"{name} failed with exit code {result.returncode}"
    if detail:
        message += f": {detail}"
    return RuntimeError(message)


def _parse_sbatch_id(stdout: str) -> str:
    lines = stdout.splitlines()
    if len(lines) != 1:
        raise RuntimeError("ambiguous sbatch response")
    candidate = lines[0]
    if not _JOB_ID_RE.fullmatch(candidate):
        raise RuntimeError("non-simple sbatch job id")
    return candidate


def submit(
    token: str,
    argv: list[str],
    cwd: Path,
    out: Path,
    err: Path,
    args: list[str],
) -> str:
    """Submit one non-array batch job and return its numeric Slurm id."""
    if not isinstance(token, str) or not _TOKEN_RE.fullmatch(token):
        raise ValueError("invalid job token")
    if not isinstance(argv, (list, tuple)) or not argv:
        raise ValueError("argv must be a non-empty list")
    clean_argv: list[str] = []
    for item in argv:
        if not isinstance(item, str) or "\x00" in item:
            raise ValueError("argv must contain valid strings")
        clean_argv.append(item)
    if not clean_argv[0]:
        raise ValueError("argv command must not be empty")

    cwd_path = _safe_absolute_path(cwd, "cwd")
    out_path = _safe_absolute_path(out, "output", no_slurm_pattern=True)
    err_path = _safe_absolute_path(err, "error", no_slurm_pattern=True)
    validate_args(args)

    script = "#!/bin/sh\nexec " + shlex.join(clean_argv) + "\n"
    cmd = [
        "sbatch",
        "--parsable",
        f"--job-name={token}",
        f"--chdir={cwd_path}",
        f"--output={out_path}",
        f"--error={err_path}",
        *list(args),
    ]
    run_cwd = str(cwd_path) if cwd_path.is_dir() else None
    result = _run_cli(cmd, input_text=script, cwd=run_cwd)
    if result.returncode != 0:
        raise _command_failure("sbatch", result)
    return _parse_sbatch_id(result.stdout or "")


def _normalize_state(raw: str) -> str:
    if not isinstance(raw, str):
        return "unknown"
    text = raw.strip().upper()
    if not text:
        return "unknown"
    token = text.split(None, 1)[0].rstrip("+")
    if token in _LONG_STATES:
        return _LONG_STATES[token]
    if token in _SHORT_STATES:
        return _SHORT_STATES[token]
    return "unknown"


def _split_record(line: str) -> tuple[str, str]:
    if "|" in line:
        parts = line.split("|")
        job_id = parts[0].strip()
        state = parts[1].strip() if len(parts) > 1 else ""
        return job_id, state
    parts = line.split(None, 1)
    if len(parts) == 1:
        return parts[0], ""
    return parts[0], parts[1].strip()


def _extract_state(text: str) -> str:
    return _normalize_state(text)


def _is_table_noise(line: str) -> bool:
    if not line:
        return True
    return all(ch in "-|+ " for ch in line)


def _current_user() -> str:
    try:
        user = pwd.getpwuid(os.getuid()).pw_name
    except (KeyError, OSError):
        user = ""
    if not user or any(ch.isspace() or ord(ch) < 32 for ch in user):
        raise RuntimeError("current user unavailable")
    return user


def _parse_squeue_output(stdout: str) -> dict[str, str | None]:
    jobs: dict[str, str | None] = {}
    for raw_line in stdout.splitlines():
        line = raw_line.strip()
        if _is_table_noise(line):
            continue
        job_id, state_text = _split_record(line)
        if not job_id:
            continue
        if job_id.upper() in {"JOBID", "JOBIDRAW"}:
            continue
        if not _ACTIVE_JOB_ID_RE.fullmatch(job_id):
            raise RuntimeError("invalid squeue job id")
        state = _extract_state(state_text) if state_text else "unknown"
        if job_id in jobs:
            jobs[job_id] = None
        else:
            jobs[job_id] = state
    return jobs


def _query_active_jobs() -> dict[str, str | None]:
    user = _current_user()
    cmd = [
        "squeue",
        "--noheader",
        "--array",
        f"--user={user}",
        "--format=%i|%T",
    ]
    result = _run_cli(cmd)
    if result.returncode != 0:
        raise _command_failure("squeue", result)
    return _parse_squeue_output(result.stdout or "")


def _parse_sacct_output(stdout: str, requested: set[str]) -> dict[str, list[str]]:
    records: dict[str, list[str]] = {job_id: [] for job_id in requested}
    for raw_line in stdout.splitlines():
        line = raw_line.strip()
        if _is_table_noise(line):
            continue
        job_id, state_text = _split_record(line)
        if not job_id or job_id.upper() in {"JOBID", "JOBIDRAW"}:
            continue
        if job_id not in records:
            continue
        records[job_id].append(_extract_state(state_text))
    return records


def _query_sacct_states(ids: list[str]) -> dict[str, str]:
    states: dict[str, str] = {}
    for start in range(0, len(ids), _SACCT_BATCH_SIZE):
        batch = ids[start : start + _SACCT_BATCH_SIZE]
        cmd = [
            "sacct",
            "-X",
            "--noheader",
            "--parsable2",
            "--jobs=" + ",".join(batch),
            "--format=JobID,State",
        ]
        try:
            result = _run_cli(cmd)
        except RuntimeError:
            for job_id in batch:
                states[job_id] = "unknown"
            continue
        if result.returncode != 0:
            for job_id in batch:
                states[job_id] = "unknown"
            continue
        records = _parse_sacct_output(result.stdout or "", set(batch))
        for job_id in batch:
            values = records[job_id]
            if len(values) == 1:
                states[job_id] = values[0]
            else:
                states[job_id] = "unknown"
    return states


def probe(ids: list[str]) -> tuple[int, dict[str, str]]:
    """Return own-account live count and mapped states for native job ids."""
    if not isinstance(ids, (list, tuple)):
        raise TypeError("ids must be a list of strings")
    unique_ids: list[str] = []
    seen: set[str] = set()
    for item in ids:
        if not isinstance(item, str) or not _JOB_ID_RE.fullmatch(item):
            raise ValueError("invalid Slurm job id")
        if item not in seen:
            seen.add(item)
            unique_ids.append(item)

    active_jobs = _query_active_jobs()
    live_count = sum(
        1 for state in active_jobs.values() if state not in ("succeeded", "failed")
    )

    absent = [job for job in unique_ids if job not in active_jobs]
    sacct_states = _query_sacct_states(absent)
    # A job may be newly submitted or temporarily missing from squeue.
    live_count += sum(st in ("running", "pending") for st in sacct_states.values())
    mapped: dict[str, str] = {}
    for job_id in unique_ids:
        if job_id in active_jobs:
            active_state = active_jobs[job_id]
            mapped[job_id] = active_state or "unknown"
        else:
            mapped[job_id] = sacct_states.get(job_id, "unknown")
    return live_count, mapped
