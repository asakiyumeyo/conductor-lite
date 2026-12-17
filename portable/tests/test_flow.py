"""End-to-end CLI tests. Only the three scheduler commands are simulated."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FAKE = r"""
import os,sys,json
from pathlib import Path
f=Path.cwd()
name=Path(sys.argv[0]).name
if name=='squeue':
 if (f/'outage').exists(): sys.exit(1)
 if (f/'live').exists(): print((f/'live').read_text(),end='')
elif name=='sacct':
 if not (f/'finished').exists(): sys.exit(1)
 print((f/'finished').read_text(),end='')
else:
 entry={'args':sys.argv[1:],'script':sys.stdin.read()}
 with open('launches','a') as stream: print(json.dumps(entry),file=stream)
 if (f/'lost').exists(): sys.exit(1)
 print(100+len(Path('launches').read_text().splitlines()))
"""


class Flow(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        tools = self.root / "tools"
        tools.mkdir()
        self.env = {
            "PATH": str(tools) + os.pathsep + os.defpath,
            "PYTHONPATH": str(ROOT),
            "HOME": tmp.name,
        }
        for name in ("sacct", "sbatch", "squeue"):
            f = tools / name
            f.write_text("#!" + sys.executable + "\n" + FAKE)
            f.chmod(0o700)

    def cli(self, *args, expected=0):
        p = subprocess.run(
            [sys.executable, "-B", "-m", "conductor_lite", *args],
            cwd=self.root,
            env=self.env,
            timeout=15,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(p.returncode, expected, p.stdout + p.stderr)
        return p.stdout

    def configure(self, **fields):
        file = self.root / "config.json"
        file.write_text(json.dumps(dict(json.loads(file.read_bytes()), **fields)))

    def counts(self):
        return json.loads(self.cli("status", "--json"))["counts"]

    def test_other_userspace_jobs_and_missing_evidence(self):
        self.cli("init", "--site", "cluster", "--backend", "slurm")
        self.configure(slurm_args=["--partition=test", "--time=00:02:00"])
        self.cli("doctor")
        self.cli("add")
        (self.root / "live").write_text("99|PENDING\n")
        self.cli("run", "--once")
        self.assertEqual(self.counts()["pending"], 1)
        launches = self.root / "launches"
        entry = json.loads(launches.read_text())
        self.assertIn("--partition=test", entry["args"])
        self.assertTrue(entry["script"].startswith("#!/bin/sh\nexec "))
        # 101 not returned by either tool. It must still consume its slot.
        self.cli("run", "--once", expected=1)
        self.assertEqual(self.counts()["unknown"], 1)
        self.assertEqual(len(launches.read_text().splitlines()), 1)
        (self.root / "live").write_text("99|RUNNING\n101|RUNNING\n")
        self.cli("run", "--once")
        self.assertEqual(self.counts()["running"], 1)
        (self.root / "outage").touch()
        self.cli("run", "--once", expected=1)
        self.assertEqual(len(launches.read_text().splitlines()), 1)
        (self.root / "outage").unlink()
        (self.root / "live").write_text("")
        (self.root / "finished").write_text("101|COMPLETED\n")
        self.cli("run", "--once")
        self.assertEqual(self.counts()["pending"], 2)
        (self.root / "finished").write_text("102|TIMEOUT\n103|COMPLETED\n")
        self.cli("run", "--drain", expected=1)
        self.assertEqual(self.counts()["succeeded"], 2)
        self.assertEqual(self.counts()["failed"], 1)
        self.assertEqual(len(launches.read_text().splitlines()), 3)

    def test_lost_sbatch_response_halts_new_submissions(self):
        self.cli("init", "--backend", "slurm")
        self.cli("add")
        (self.root / "lost").touch()
        self.cli("run", "--once", expected=1)
        self.cli("run", "--once", expected=1)
        self.assertEqual(self.counts()["unknown"], 1)
        self.assertEqual(len((self.root / "launches").read_text().splitlines()), 1)
        self.cli("resolve", "example-1", "--as", "failed", "--evidence", "test receipt")
        self.assertEqual(self.counts()["failed"], 1)
        self.cli(
            "resolve", "example-1", "--as", "failed", "--evidence", "repeat", expected=2
        )

    def test_bad_config_and_site_switch_rejected(self):
        self.cli("init")
        self.cli("init", expected=2)
        self.configure(hub_url="http://example.org")
        self.cli("doctor", expected=2)
        self.configure(hub_url="", slots=False)
        self.cli("doctor", expected=2)
        self.configure(slots=1, backend="slurm", interval=30)
        self.cli("doctor", expected=2)

    def test_monitor_down_does_not_stop_jobs(self):
        self.cli("init")
        self.configure(hub_url="http://127.0.0.1:1", interval=0.2)
        (self.root / "jobs.jsonl").write_text(
            json.dumps({"id": "offline", "argv": [sys.executable, "-c", "print(42)"]})
        )
        self.cli("add")
        self.cli("run", "--drain")
        self.assertEqual(self.counts()["succeeded"], 1)
        self.assertEqual(
            (self.root / ".lite/logs/offline.out").read_text().strip(), "42"
        )

    def test_disk_hold_and_cwd_escape(self):
        self.cli("init")
        self.cli("add")
        self.configure(min_free_mb=10**12)
        self.cli("run", "--once")
        self.assertEqual(self.counts()["queued"], 3)
        (self.root / "bad").write_text(
            json.dumps({"id": "bad", "argv": ["false"], "cwd": ".."})
        )
        self.cli("add", "bad", expected=2)
        self.assertEqual(self.counts()["queued"], 3)
