"""Black-box recovery checks for the local CLI on POSIX systems."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from collections import Counter
from pathlib import Path

PACKAGE_PARENT = Path(__file__).resolve().parents[1]
CLI = [sys.executable, "-B", "-m", "conductor_lite"]
INTERVAL = 0.2

# A single append records each real execution, including duplicate attempts.
# Workers can outlive the agent. They cooperate in cleanup and also self-expire.
PROBE = """\
import sys
import time
from pathlib import Path

name, code = sys.argv[1:]
events = Path("events")
gate = Path("release-" + name)
deadline = time.monotonic() + 45

def record(action):
    with events.open("ab", buffering=0) as stream:
        stream.write((action + " " + name + "\\n").encode("ascii"))

record("start")
while not gate.exists():
    if Path("cancel").exists() or time.monotonic() >= deadline:
        record("abort")
        sys.exit(99)
    time.sleep(0.025)
record("end")
sys.exit(int(code))
"""


def job(name, code=0):
    return {"id": name, "argv": [sys.executable, "-B", "probe.py", name, str(code)]}


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name)
        self.env = {
            "HOME": workspace.name,
            "TMPDIR": workspace.name,
            "PATH": os.pathsep.join((str(Path(sys.executable).parent), os.defpath)),
            "PYTHONPATH": str(PACKAGE_PARENT),
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONNOUSERSITE": "1",
            "PYTHONUTF8": "1",
        }
        self.agents = []
        self.addCleanup(self.cleanup_agents)
        (self.root / "probe.py").write_text(PROBE, encoding="utf-8")
        (self.root / "events").touch()
        self.cli("init", "--backend", "local")

    def cleanup_agents(self):
        (self.root / "cancel").touch()
        for process, _ in self.agents:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
        # Detached probes only receive a workspace-local stop request.
        deadline = time.monotonic() + 3
        while self.active() and time.monotonic() < deadline:
            time.sleep(0.05)

    def cli(self, *args, reject=False):
        result = subprocess.run(
            [*CLI, *args],
            cwd=self.root,
            env=self.env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=10,
            check=False,
        )
        if reject:
            self.assertGreater(result.returncode, 0, result)
        else:
            self.assertEqual(result.returncode, 0, result)
        return result.stdout

    def configure(self, slots):
        path = self.root / "config.json"
        config = json.loads(path.read_text(encoding="utf-8"))
        config.update(slots=slots, interval=INTERVAL, hub_url="")
        path.write_text(json.dumps(config), encoding="utf-8")

    def add(self, *jobs, reject=False):
        batch = self.root / "batch.jsonl"
        batch.write_text("".join(json.dumps(j) + "\n" for j in jobs), encoding="utf-8")
        self.cli("add", batch.name, reject=reject)

    def states(self):
        jobs = json.loads(self.cli("status", "--json"))["jobs"]
        result = {item["id"]: item["state"] for item in jobs}
        self.assertEqual(len(result), len(jobs), jobs)
        return result

    def drain(self):
        # Avoid pipe backpressure and inherited pipe handles across an agent crash.
        log = self.root / f"agent-{len(self.agents)}.log"
        with log.open("wb") as output:
            process = subprocess.Popen(
                [*CLI, "run", "--drain"],
                cwd=self.root,
                env=self.env,
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        self.agents.append((process, log))
        return process

    def diagnostics(self):
        return [
            (p.pid, p.poll(), log.read_text(errors="replace")[-1500:])
            for p, log in self.agents
        ], self.events()

    def finish(self, process, expected=0):
        try:
            code = process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.fail(f"drain timed out: {self.diagnostics()}")
        if code != expected:
            self.fail(f"expected exit {expected}, got {code}: {self.diagnostics()}")

    def release(self, *names):
        for name in names:
            (self.root / f"release-{name}").touch()

    def events(self):
        return (self.root / "events").read_text(encoding="ascii").splitlines()

    def active(self):
        counts = Counter()
        for event in self.events():
            kind, name = event.split()
            counts[name] += 1 if kind == "start" else -1
        return +counts

    def wait_for(self, process, condition):
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            if condition():
                return
            if process.poll() is not None:
                break
            time.sleep(0.05)
        self.fail(f"condition unmet: {self.diagnostics()}")

    def wait_running(self, process, name):
        self.wait_for(
            process,
            lambda: self.active()[name] and self.states().get(name) == "running",
        )

    def check_completed(self, *names, failed=(), slots=1):
        self.assertEqual(
            self.states(),
            {name: "failed" if name in failed else "succeeded" for name in names},
        )
        events = self.events()
        self.assertCountEqual(
            events, [f"{kind} {name}" for name in names for kind in ("start", "end")]
        )
        active = set()
        for event in events:
            kind, name = event.split()
            if kind == "start":
                active.add(name)
                self.assertLessEqual(len(active), slots, events)
            else:
                self.assertIn(name, active, events)
                active.remove(name)

    def test_agent_exclusion(self):
        self.configure(1)
        self.add(job("first"), job("second"))
        owner = self.drain()
        self.wait_for(owner, lambda: bool(self.active()))
        (running,) = self.active()
        self.wait_running(owner, running)
        # Keep the lock holder alive but unable to schedule the second job.
        # Both fail-fast and blocking locks are acceptable.
        owner.send_signal(signal.SIGSTOP)
        try:
            self.release(running)
            self.wait_for(owner, lambda: f"end {running}" in self.events())
            contender = self.drain()
            time.sleep(5 * INTERVAL)
            self.assertIsNone(owner.poll())
            self.assertEqual(self.events(), [f"start {running}", f"end {running}"])
            if contender.poll() is None:
                contender.kill()
                contender.wait(timeout=5)
            if contender.returncode != -signal.SIGKILL:
                self.assertGreaterEqual(contender.returncode, 0, self.diagnostics())
        finally:
            owner.send_signal(signal.SIGCONT)
        self.release("first", "second")
        self.finish(owner)
        self.check_completed("first", "second")

    def test_kill_and_restart_does_not_resubmit(self):
        self.configure(2)
        self.add(job("survivor"))
        owner = self.drain()
        self.wait_running(owner, "survivor")
        owner.kill()
        self.finish(owner, -signal.SIGKILL)
        self.add(job("next"))
        restarted = self.drain()
        # A fresh start in the spare slot proves the new agent made progress.
        self.wait_running(restarted, "next")
        self.add(job("last"))
        time.sleep(4 * INTERVAL)
        self.assertIsNone(restarted.poll(), self.diagnostics())
        self.assertEqual(self.events(), ["start survivor", "start next"])
        self.assertEqual(
            self.states(),
            {
                "survivor": "running",
                "next": "running",
                "last": "queued",
            },
        )
        self.release("survivor")
        self.wait_running(restarted, "last")
        self.release("next", "last")
        self.finish(restarted)
        self.check_completed("survivor", "next", "last", slots=2)

    def test_capacity_and_refill(self):
        self.configure(2)
        names = ("one", "two", "three", "four")
        self.add(*(job(name) for name in names))
        agent = self.drain()
        self.wait_for(agent, lambda: len(self.active()) >= 2)
        time.sleep(3 * INTERVAL)
        self.assertEqual(len(self.active()), 2, self.diagnostics())
        first, held = self.active()
        self.assertCountEqual(self.states().values(), ["running"] * 2 + ["queued"] * 2)
        self.release(first)
        self.wait_for(
            agent, lambda: len(self.active()) == 2 and first not in self.active()
        )
        self.assertIn(held, self.active())
        self.release(*names)
        self.finish(agent)
        self.check_completed(*names, slots=2)

    def test_failure_does_not_block_next_job_or_retry(self):
        self.configure(1)
        self.add(job("bad", 7))
        agent = self.drain()
        self.wait_running(agent, "bad")
        self.add(job("good"))
        self.release("bad", "good")
        self.finish(agent, 1)
        self.check_completed("bad", "good", failed=("bad",))
        self.finish(self.drain(), 1)
        self.check_completed("bad", "good", failed=("bad",))

    def test_pause_and_resume(self):
        self.configure(1)
        self.add(job("current"))
        agent = self.drain()
        self.wait_running(agent, "current")
        self.cli("pause")
        self.add(job("waiting"))
        self.release("current")
        self.wait_for(agent, lambda: "end current" in self.events())
        time.sleep(5 * INTERVAL)
        self.assertIsNone(agent.poll(), self.diagnostics())
        self.assertEqual(self.states()["waiting"], "queued")
        self.assertEqual(self.events(), ["start current", "end current"])
        self.cli("resume")
        self.wait_running(agent, "waiting")
        self.release("waiting")
        self.finish(agent)
        self.check_completed("current", "waiting")

    def test_conflicting_batch_rolls_back(self):
        self.configure(1)
        original = job("existing")
        self.add(original)
        self.add(original)
        before = {"existing": "queued"}
        self.assertEqual(self.states(), before)
        self.add(job("prefix"), job("existing", 7), job("suffix"), reject=True)
        self.assertEqual(self.states(), before)
        self.add(job("prefix"), job("new"), job("new", 7), reject=True)
        self.assertEqual(self.states(), before)
        self.release("existing")
        self.finish(self.drain())
        self.check_completed("existing")


if __name__ == "__main__":
    unittest.main()
