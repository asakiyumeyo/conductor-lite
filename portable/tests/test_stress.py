"""Local workloads only. Runs the built archive without access to the source tree."""

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class ArchiveTest(unittest.TestCase):
    def test_refill_restart_and_stress(self):
        with tempfile.TemporaryDirectory() as tmp:
            workspace = Path(tmp) / "trial 空格"
            workspace.mkdir()
            subprocess.run(
                [sys.executable, ROOT / "build.py", "--out", tmp, "--app-only"],
                check=True,
                stdout=subprocess.DEVNULL,
            )
            cmd = [sys.executable, "-I", str(Path(tmp) / "conductor.pyz")]
            env = {"PATH": os.defpath, "HOME": tmp, "TMPDIR": tmp}

            def run(*args, expected=0):
                p = subprocess.run(
                    [*cmd, *args],
                    check=False,
                    cwd=workspace,
                    env=env,
                    timeout=90,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(p.returncode, expected, p.stderr[-500:])
                return p.stdout

            run("init")
            config = workspace / "config.json"
            config.write_text(
                json.dumps(dict(json.loads(config.read_bytes()), interval=0.2, slots=8))
            )
            total = int(os.getenv("LITE_STRESS", "40"))
            worker = """import os,sys,time
i=int(sys.argv[1])
with open('trace','ab',buffering=0) as out:
 out.write(('start %d\\n'%i).encode())
 time.sleep(.08)
 out.write(('end %d\\n'%i).encode())
sys.exit(int(i%13==0))
"""
            batch = workspace / "jobs.jsonl"
            batch.write_text(
                "".join(
                    json.dumps(
                        {
                            "id": f"case-{i}",
                            "argv": [sys.executable, "-c", worker, str(i)],
                        }
                    )
                    + "\n"
                    for i in range(total)
                )
            )
            self.assertEqual(json.loads(run("add"))["added"], total)
            self.assertEqual(json.loads(run("add"))["existing"], total)
            process = subprocess.Popen(
                [*cmd, "run"],
                cwd=workspace,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
            )
            trace = workspace / "trace"
            try:
                deadline = time.monotonic() + 15
                while not trace.exists() and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertTrue(trace.exists())
            finally:
                process.kill()
                process.wait(timeout=10)
            run("run", "--drain", expected=1)
            status = json.loads(run("status", "--json"))
            failures = len(range(0, total, 13))
            self.assertEqual(status["counts"]["failed"], failures)
            self.assertEqual(status["counts"]["succeeded"], total - failures)
            run("run", "--drain", expected=1)
            seen = Counter()
            active = set()
            peak = 0
            for line in trace.read_text().splitlines():
                event, num = line.split()
                if event == "start":
                    seen[num] += 1
                    active.add(num)
                else:
                    active.remove(num)
                peak = max(len(active), peak)
            self.assertEqual(len(seen), total)
            self.assertEqual(set(seen.values()), {1})
            self.assertFalse(active)
            self.assertLessEqual(peak, 8)
            print(
                f"archive jobs={total}, injected failures={failures}, peak={peak}, duplicates=0"
            )


if __name__ == "__main__":
    unittest.main()
