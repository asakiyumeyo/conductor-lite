"""Offline tests for the portable Slurm CLI adapter."""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from unittest import mock

from conductor_lite import slurm


class SlurmAdapterTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()
        self._old_path = os.environ.get("PATH", "")
        os.environ["PATH"] = str(self.bin_dir)
        self.addCleanup(self._restore_path)

    def _restore_path(self) -> None:
        os.environ["PATH"] = self._old_path

    def _install_cli(
        self,
        name: str,
        *,
        stdout: str = "",
        stderr: str = "",
        code: int = 0,
        sleep: float = 0.0,
        capture_stdin: bool = True,
    ) -> Path:
        capture = self.root / f"{name}.capture.jsonl"
        script = textwrap.dedent(
            f"""\
            #!{sys.executable}
            import json
            import os
            import sys
            import time

            CAPTURE = {str(capture)!r}
            STDOUT = {stdout!r}
            STDERR = {stderr!r}
            CODE = {code!r}
            SLEEP = {sleep!r}
            CAPTURE_STDIN = {capture_stdin!r}

            time.sleep(SLEEP)
            stdin_text = sys.stdin.read() if CAPTURE_STDIN else ""
            record = {{
                "argv": sys.argv[1:],
                "stdin": stdin_text,
                "cwd": os.getcwd(),
                "env": dict(os.environ),
            }}
            with open(CAPTURE, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(record, ensure_ascii=True) + "\\n")
            if STDOUT:
                sys.stdout.write(STDOUT)
            if STDERR:
                sys.stderr.write(STDERR)
            raise SystemExit(CODE)
            """
        )
        path = self.bin_dir / name
        path.write_text(script, encoding="utf-8")
        path.chmod(0o755)
        return path

    def _captures(self, name: str) -> list[dict]:
        capture = self.root / f"{name}.capture.jsonl"
        if not capture.exists():
            return []
        return [
            json.loads(line)
            for line in capture.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]

    def _clear_capture(self, name: str) -> None:
        capture = self.root / f"{name}.capture.jsonl"
        if capture.exists():
            capture.unlink()

    def _work_dir(self) -> Path:
        work = self.root / "job work"
        work.mkdir(exist_ok=True)
        return work

    def _valid_submit(self, **overrides):
        work = self._work_dir()
        values = {
            "token": "0123456789abcdef01234567",
            "argv": ["python3", "-c", "print('ok')"],
            "cwd": work,
            "out": work / "job.out",
            "err": work / "job.err",
            "args": ["--partition=cpu"],
        }
        values.update(overrides)
        return slurm.submit(**values)

    def test_validate_args_accepts_common_resource_options(self) -> None:
        args = [
            "--partition=cpu",
            "--account=project",
            "--time=00:10:00",
            "--mem=512M",
            "--cpus-per-task=2",
            "--qos=normal",
            "--gres=gpu:1",
            "--nodes=1",
            "--ntasks=1",
        ]
        before = list(args)
        self.assertIsNone(slurm.validate_args(args))
        self.assertEqual(args, before)
        self.assertIsNone(
            slurm.validate_args(
                [
                    "--mem-per-cpu=256M",
                    "--gpus-per-node=1",
                    "--ntasks-per-node=2",
                    "--constraint=feature",
                ]
            )
        )
        self.assertIsNone(slurm.validate_args([]))

    def test_validate_args_rejects_invalid_and_identity_or_log_options(self) -> None:
        invalid_cases = [
            "--partition",
            ["--partition", "cpu"],
            "-p=cpu",
            "--unknown=cpu",
            "--partition=",
            "--partition=cpu --time=1",
            "--partition=cpu\n",
            "--partition=cpu\r",
            "--partition=cpu\x00",
            "--output=/tmp/x",
            "--error=/tmp/x",
            "--job-name=other",
            "--chdir=/tmp",
            "--wrap=echo hi",
            "--array=1-2",
            "--export=ALL",
            "--parsable",
            "--format=%i",
            ["--partition=cpu", "--partition=gpu"],
            "--partition=a b",
            123,
        ]
        for case in invalid_cases:
            with self.subTest(case=case):
                args = case if isinstance(case, list) else [case]
                with self.assertRaises((TypeError, ValueError)):
                    slurm.validate_args(args)
        with self.assertRaises(TypeError):
            slurm.validate_args("--partition=cpu")
        with self.assertRaises(TypeError):
            slurm.validate_args(None)

    def test_submit_builds_batch_script_and_safe_arguments(self) -> None:
        self._install_cli("sbatch", stdout="12345\n")
        work = self._work_dir()
        out = work / "job out;touch-pwned.log"
        err = work / "job err.log"
        token = "abcdef0123456789abcdef01"
        argv = [
            sys.executable,
            "-c",
            "print('hello')\nprint('next')",
            "two words",
            "quote'and$dollar",
        ]
        args = [
            "--partition=cpu",
            "--account=project",
            "--time=00:10:00",
            "--mem=512M",
            "--cpus-per-task=1",
            "--qos=normal",
            "--gres=gpu:1",
            "--nodes=1",
            "--ntasks=1",
        ]
        env_overrides = {
            "SBATCH_PARTITION": "evil",
            "SBATCH_EXPORT": "ALL",
            "SLURM_FORMAT": "evil",
            "SQUEUE_FORMAT": "evil",
            "SACCT_FORMAT": "evil",
            "SLURM_SQUEUE_FORMAT": "evil",
            "SLURM_JSON": "1",
            "SLURM_PARSABLE2": "1",
            "KEEP_TEST_ENV": "kept",
        }
        with mock.patch.dict(os.environ, env_overrides, clear=False):
            native = slurm.submit(token, argv, work, out, err, args)
        self.assertEqual(native, "12345")

        captures = self._captures("sbatch")
        self.assertEqual(len(captures), 1)
        record = captures[0]
        self.assertEqual(
            record["argv"],
            [
                "--parsable",
                f"--job-name={token}",
                f"--chdir={work}",
                f"--output={out}",
                f"--error={err}",
                *args,
            ],
        )
        self.assertEqual(Path(record["cwd"]).resolve(), work.resolve())
        script = record["stdin"]
        self.assertTrue(script.startswith("#!/bin/sh\n"))
        self.assertEqual(script, "#!/bin/sh\nexec " + shlex.join(argv) + "\n")
        self.assertIn("\nexec ", script)
        syntax = subprocess.run(
            ["/bin/sh", "-n"],
            input=script,
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(syntax.returncode, 0, syntax.stderr)
        self.assertNotIn("SBATCH_PARTITION", record["env"])
        self.assertNotIn("SBATCH_EXPORT", record["env"])
        self.assertNotIn("SLURM_FORMAT", record["env"])
        self.assertNotIn("SQUEUE_FORMAT", record["env"])
        self.assertNotIn("SACCT_FORMAT", record["env"])
        self.assertNotIn("SLURM_SQUEUE_FORMAT", record["env"])
        self.assertNotIn("SLURM_JSON", record["env"])
        self.assertNotIn("SLURM_PARSABLE2", record["env"])
        self.assertEqual(record["env"].get("KEEP_TEST_ENV"), "kept")
        self.assertFalse(
            any(key.upper().startswith("SBATCH_") for key in record["env"])
        )
        self.assertFalse(any("FORMAT" in key.upper() for key in record["env"]))

    def test_submit_works_when_cwd_does_not_exist_for_cli_build(self) -> None:
        self._install_cli("sbatch", stdout="77\n")
        work = self._work_dir()
        missing = work / "not-created"
        native = self._valid_submit(
            cwd=missing,
            out=work / "out.log",
            err=work / "err.log",
        )
        self.assertEqual(native, "77")
        record = self._captures("sbatch")[0]
        self.assertIn(f"--chdir={missing}", record["argv"])

    def test_submit_rejects_invalid_config_before_running_cli(self) -> None:
        self._install_cli("sbatch", stdout="123\n")
        work = self._work_dir()
        base = {
            "token": "0123456789abcdef01234567",
            "argv": ["python3", "-c", "print(1)"],
            "cwd": work,
            "out": work / "out",
            "err": work / "err",
            "args": ["--partition=cpu"],
        }
        bad_overrides = [
            {"token": ""},
            {"token": "bad token"},
            {"token": "-option"},
            {"token": "a/b"},
            {"token": "a\nb"},
            {"token": "x" * 49},
            {"argv": []},
            {"argv": "python3"},
            {"argv": ["python3", 1]},
            {"argv": ["python3", "a\x00b"]},
            {"argv": [""]},
            {"cwd": Path("relative")},
            {"out": Path("relative.out")},
            {"err": Path("relative.err")},
            {"cwd": work / "a\nb"},
            {"out": work / "a\rb"},
            {"err": work / "a\x00b"},
            {"out": work / "%j.out"},
            {"err": work / "%A.err"},
            {"args": ["--output=/tmp/evil"]},
            {"args": ["--job-name=evil"]},
            {"args": ["--error=/tmp/evil"]},
            {"args": ["--partition"]},
            {"args": "--partition=cpu"},
        ]
        for override in bad_overrides:
            with self.subTest(override=override):
                values = dict(base)
                values.update(override)
                with self.assertRaises((ValueError, TypeError)):
                    slurm.submit(**values)
        self.assertEqual(self._captures("sbatch"), [])

    def test_submit_command_and_response_failures(self) -> None:
        work = self._work_dir()
        base = {
            "token": "0123456789abcdef01234567",
            "argv": ["python3", "-c", "print(1)"],
            "cwd": work,
            "out": work / "out",
            "err": work / "err",
            "args": [],
        }

        self._install_cli("sbatch", stderr="sbatch: error\n", code=1)
        with self.assertRaises(RuntimeError):
            slurm.submit(**base)

        for response in [
            "",
            "abc\n",
            "12 34\n",
            "123_1\n",
            "123;cluster\n",
            "123\n456\n",
            " 123\n",
            "123 \n",
            "123\n\n",
        ]:
            with self.subTest(response=response):
                self._install_cli("sbatch", stdout=response)
                with self.assertRaises(RuntimeError):
                    slurm.submit(**base)

        self._install_cli("sbatch", stdout="123\n", sleep=2.0)
        with (
            mock.patch.object(slurm, "_COMMAND_TIMEOUT_SECONDS", 0.2),
            self.assertRaises(RuntimeError),
        ):
            slurm.submit(**base)

        empty_bin = self.root / "empty-bin"
        empty_bin.mkdir()
        with (
            mock.patch.dict(os.environ, {"PATH": str(empty_bin)}, clear=False),
            self.assertRaises(RuntimeError),
        ):
            slurm.submit(**base)

    def test_probe_with_empty_ids_still_counts_all_user_jobs_and_arrays(self) -> None:
        self._install_cli(
            "squeue",
            stdout=(
                "JOBID|STATE\n"
                "100|RUNNING\n"
                "100_1|PENDING\n"
                "100_2|RUNNING\n"
                "200|PENDING\n"
                "300|RUNNING\n"
            ),
        )
        live, mapped = slurm.probe([])
        self.assertEqual(live, 5)
        self.assertEqual(mapped, {})
        records = self._captures("squeue")
        self.assertEqual(len(records), 1)
        argv = records[0]["argv"]
        self.assertIn("--noheader", argv)
        self.assertIn("--format=%i|%T", argv)
        self.assertTrue(any(arg.startswith("--user=") for arg in argv))
        self.assertFalse(any(arg.startswith("--jobs") or arg == "-j" for arg in argv))
        self.assertIn("--array", argv)
        self.assertEqual(self._captures("sacct"), [])

    def test_probe_maps_active_and_accounting_states(self) -> None:
        self._install_cli(
            "squeue",
            stdout="111|RUNNING\n900|PENDING\n901_3|CONFIGURING\n",
        )
        self._install_cli(
            "sacct",
            stdout=(
                "222|PENDING\n"
                "333|COMPLETED\n"
                "444|FAILED\n"
                "555|CANCELLED by 1000\n"
                "666|TIMEOUT\n"
                "777|OUT_OF_MEMORY\n"
                "888|NODE_FAIL\n"
                "999|PREEMPTED\n"
                "101|REQUEUED\n"
                "102|CONFIGURING\n"
                "103|COMPLETING\n"
                "104|WEIRD_STATE\n"
            ),
        )
        ids = [
            "111",
            "222",
            "333",
            "444",
            "555",
            "666",
            "777",
            "888",
            "999",
            "101",
            "102",
            "103",
            "104",
            "5555",
        ]
        live, mapped = slurm.probe(ids)
        self.assertEqual(live, 7)  # 3 visible + 4 additional active accounting rows
        self.assertEqual(
            mapped,
            {
                "111": "running",
                "222": "pending",
                "333": "succeeded",
                "444": "failed",
                "555": "failed",
                "666": "failed",
                "777": "failed",
                "888": "failed",
                "999": "failed",
                "101": "pending",
                "102": "running",
                "103": "running",
                "104": "unknown",
                "5555": "unknown",
            },
        )
        sacct_argv = self._captures("sacct")[0]["argv"]
        self.assertIn("-X", sacct_argv)
        self.assertIn("--noheader", sacct_argv)
        self.assertIn("--parsable2", sacct_argv)
        self.assertIn("--format=JobID,State", sacct_argv)
        jobs_arg = [arg for arg in sacct_argv if arg.startswith("--jobs=")]
        self.assertEqual(jobs_arg, ["--jobs=" + ",".join(ids[1:])])
        self.assertFalse(any(arg.startswith("--user") for arg in sacct_argv))
        self.assertFalse(any(arg == "--allusers" for arg in sacct_argv))

    def test_probe_accepts_whitespace_output_and_ignores_headers_and_steps(
        self,
    ) -> None:
        self._install_cli(
            "squeue",
            stdout="JOBID STATE\n100 RUNNING\n200 PD\n",
        )
        self._install_cli(
            "sacct",
            stdout=(
                "JobID State\n"
                "100 COMPLETED\n"
                "123 COMPLETED\n"
                "123.batch COMPLETED\n"
                "999 FAILED\n"
            ),
        )
        live, mapped = slurm.probe(["123"])
        self.assertEqual(live, 2)
        self.assertEqual(mapped, {"123": "succeeded"})

    def test_probe_keeps_ambiguous_queue_rows_even_when_accounting_claims_completion(
        self,
    ) -> None:
        self._install_cli("squeue", stdout="100\n100_1\n200\n")
        self._install_cli("sacct", stdout="100|RUNNING\n200|COMPLETED\n")
        live, mapped = slurm.probe(["100", "200", "300"])
        self.assertEqual(live, 3)
        self.assertEqual(
            mapped,
            {"100": "unknown", "200": "unknown", "300": "unknown"},
        )

    def test_probe_batches_sacct_and_only_queries_exact_ids(self) -> None:
        self._install_cli("squeue", stdout="900|RUNNING\n")
        self._install_cli("sacct", stdout="")
        ids = [str(number) for number in range(1, 206)]
        live, mapped = slurm.probe(ids)
        self.assertEqual(live, 1)
        self.assertEqual(len(mapped), 205)
        self.assertTrue(all(state == "unknown" for state in mapped.values()))
        records = self._captures("sacct")
        self.assertGreaterEqual(len(records), 3)
        seen: list[str] = []
        for record in records:
            argv = record["argv"]
            self.assertIn("-X", argv)
            jobs_arg = [arg for arg in argv if arg.startswith("--jobs=")]
            self.assertEqual(len(jobs_arg), 1)
            batch = jobs_arg[0][len("--jobs=") :].split(",")
            self.assertLessEqual(len(batch), 100)
            self.assertTrue(batch)
            seen.extend(batch)
        self.assertEqual(seen, ids)

    def test_probe_handles_duplicates_and_ambiguous_records_fail_closed(self) -> None:
        self._install_cli(
            "squeue",
            stdout=(
                "111|RUNNING\n111|RUNNING\n900|PENDING\n901_1|RUNNING\n901_2|RUNNING\n"
            ),
        )
        self._install_cli(
            "sacct",
            stdout=(
                "222|COMPLETED\n"
                "222|COMPLETED\n"
                "333|FAILED\n"
                "333|COMPLETED\n"
                "444|COMPLETED\n"
                "444.batch|COMPLETED\n"
                "555|COMPLETED\n"
            ),
        )
        live, mapped = slurm.probe(["111", "222", "333", "444", "555", "555"])
        self.assertEqual(live, 4)
        self.assertEqual(
            mapped,
            {
                "111": "unknown",
                "222": "unknown",
                "333": "unknown",
                "444": "succeeded",
                "555": "succeeded",
            },
        )
        jobs_arg = [
            arg
            for arg in self._captures("sacct")[0]["argv"]
            if arg.startswith("--jobs=")
        ]
        self.assertEqual(jobs_arg, ["--jobs=222,333,444,555"])

    def test_probe_missing_or_failing_sacct_returns_unknown_for_absent_ids(
        self,
    ) -> None:
        self._install_cli("squeue", stdout="111|RUNNING\n900|PENDING\n")
        live, mapped = slurm.probe(["111", "222", "333"])
        self.assertEqual(live, 2)
        self.assertEqual(
            mapped,
            {"111": "running", "222": "unknown", "333": "unknown"},
        )

        self._clear_capture("squeue")
        self._install_cli("sacct", stderr="accounting unavailable\n", code=1)
        live, mapped = slurm.probe(["111", "222"])
        self.assertEqual(live, 2)
        self.assertEqual(mapped, {"111": "running", "222": "unknown"})

        self._install_cli("sacct", stdout="JobID|State\n")
        live, mapped = slurm.probe(["111", "222"])
        self.assertEqual(live, 2)
        self.assertEqual(mapped, {"111": "running", "222": "unknown"})

    def test_probe_squeue_failure_is_command_error(self) -> None:
        self._install_cli("squeue", stderr="queue unavailable\n", code=1)
        with self.assertRaises(RuntimeError):
            slurm.probe(["123"])

        self._install_cli("squeue", stdout="not-a-job|RUNNING\n")
        with self.assertRaises(RuntimeError):
            slurm.probe(["123"])

        empty_bin = self.root / "empty-bin"
        empty_bin.mkdir()
        with (
            mock.patch.dict(os.environ, {"PATH": str(empty_bin)}, clear=False),
            self.assertRaises(RuntimeError),
        ):
            slurm.probe(["123"])

    def test_probe_rejects_nonsimple_ids_before_running_cli(self) -> None:
        self._install_cli("squeue", stdout="")
        invalid = [
            ["123_1"],
            ["123;cluster"],
            ["-1"],
            ["123 456"],
            ["abc"],
            ["123\n"],
            [""],
            [123],
            ["123", None],
            "123",
        ]
        for case in invalid:
            with (
                self.subTest(case=case),
                self.assertRaises(ValueError if isinstance(case, list) else TypeError),
            ):
                slurm.probe(case)
        self.assertEqual(self._captures("squeue"), [])


if __name__ == "__main__":
    unittest.main()
