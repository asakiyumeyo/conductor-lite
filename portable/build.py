"""Reproducible stdlib build. Only named source files can enter the archive."""

import argparse
from hashlib import sha256
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parent
MODULES = (
    "__init__",
    "__main__",
    "agent",
    "store",
    "worker",
    "slurm",
    "dashboard",
    "hub",
    "resources",
)
FILES = ["conductor_lite/" + x + ".py" for x in MODULES]


def write(z, name, data):
    item = ZipInfo(name, (2026, 1, 1, 0, 0, 0))
    item.external_attr = 0o100644 << 16
    z.writestr(item, data, compress_type=ZIP_DEFLATED, compresslevel=9)


def build(out, full=True):
    out.mkdir(parents=True, exist_ok=True)
    app = out / "conductor.pyz"
    with ZipFile(app, "w") as z:
        write(
            z,
            "__main__.py",
            b"from conductor_lite.__main__ import entry\nraise SystemExit(entry())\n",
        )
        for name in FILES:
            write(z, name, (ROOT / name).read_bytes())
    print(sha256(app.read_bytes()).hexdigest(), app.name)
    if not full:
        return
    docs = [
        "README.md",
        "DESIGN.md",
        "build.py",
        "examples/local.json",
        "examples/slurm.json",
        "examples/jobs.jsonl",
        "examples/generate.py",
        "tests/__init__.py",
    ]
    tests = [
        "tests/test_" + name + ".py"
        for name in ("hub", "recovery", "slurm", "flow", "stress")
    ]
    archive = out / "conductor-lite-0.1.0.zip"
    with ZipFile(archive, "w") as z:
        write(z, "conductor-lite/conductor.pyz", app.read_bytes())
        for name in FILES + docs + tests:
            write(z, "conductor-lite/" + name, (ROOT / name).read_bytes())
    print(sha256(archive.read_bytes()).hexdigest(), archive.name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, default=ROOT / "dist")
    parser.add_argument("--app-only", action="store_true")
    args = parser.parse_args()
    build(args.out, not args.app_only)
