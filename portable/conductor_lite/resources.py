"""Optional Linux host readings. Slurm decisions always belong to its scheduler."""

import time
from pathlib import Path


def _cpu():
    with Path("/proc/stat").open("r") as f:
        tag, *values = f.readline().split()
    if tag != "cpu" or len(values) < 4:
        raise ValueError("invalid CPU sample")
    times = [int(v) for v in values[:8]]
    return sum(times), sum(times[3:5])


def sample():
    try:
        a, b = _cpu()
        info = {}
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith(("MemAvailable:", "MemTotal:")):
                info[line.split(":")[0]] = int(line.split()[1])
        time.sleep(0.12)
        c, d = _cpu()
        cpu = round(100 * (1 - (d - b) / (c - a)), 1)
        ram = round(100 * (1 - info["MemAvailable"] / info["MemTotal"]), 1)
        if 0 <= cpu <= 100 and 0 <= ram <= 100:
            return {"cpu": cpu, "ram": ram}
    except (OSError, ValueError, IndexError, KeyError, ZeroDivisionError):
        pass
    return None
