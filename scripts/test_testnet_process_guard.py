"""Unit coverage for the no-signal, fail-closed Testnet process guard."""
from __future__ import annotations

import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import testnet_process_guard as guard


class ElapsedTimeTests(unittest.TestCase):
    def test_parses_supported_ps_elapsed_time_shapes(self):
        cases = {
            "03:09": 189,
            "01:02:03": 3723,
            "2-01:02:03": 176523,
            "0-00:00:00": 0,
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(guard.elapsed_seconds(value), expected)

    def test_rejects_malformed_or_ambiguous_elapsed_time(self):
        for value in (
            "", "3", "1:2:3:4", "1-02:03", "-1:02:03", "1--02:03:04",
            "1:60", "1:00:60", "x:00", "1:02:03extra", "1-2-3:4:5",
        ):
            with self.subTest(value=value), self.assertRaises(ValueError):
                guard.elapsed_seconds(value)


class ProcessGuardTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="apexes-process-guard-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.bin_dir = self.root / "target" / "release"
        self.bin_dir.mkdir(parents=True)
        self.paths = {}
        for name in guard.MANAGED_BINARIES:
            path = self.bin_dir / name
            path.write_text("fixture executable", encoding="utf-8")
            path.chmod(0o700)
            os.utime(path, (1000, 1000))
            self.paths[name] = path

    def row(self, pid, elapsed, name="apexes-market-data-gateway", *, directory=None):
        root = self.bin_dir if directory is None else Path(directory)
        return f"{pid} {elapsed} {root / name}"

    def test_detects_each_old_managed_binary_without_stopping_it(self):
        listing = "\n".join(
            self.row(101 + index, "00:25:00", name)
            for index, name in enumerate(guard.MANAGED_BINARIES)
        )
        stale = guard.inspect_processes(self.bin_dir, now=2000, process_listing=listing)
        self.assertEqual([(item.name, item.pid) for item in stale], [
            ("apexes-engine", 102),
            ("apexes-market-data-gateway", 103),
            ("apexes-operator", 101),
        ])
        self.assertTrue(all(item.binary_mtime == 1000 for item in stale))

    def test_process_started_after_binary_build_is_not_stale(self):
        stale = guard.inspect_processes(
            self.bin_dir, now=2000,
            process_listing=self.row(123, "00:00:05"),
        )
        self.assertEqual(stale, [])

    def test_two_second_start_time_tolerance_prevents_clock_granularity_false_positive(self):
        os.utime(self.paths["apexes-engine"], (1000, 1000))
        listing = self.row(124, "00:16:42", "apexes-engine")  # Started at 998.
        self.assertEqual(
            guard.inspect_processes(self.bin_dir, now=2000, process_listing=listing), []
        )

    def test_binary_rebuilt_after_process_start_is_stale_beyond_tolerance(self):
        listing = self.row(125, "00:16:43", "apexes-engine")  # Started at 997.
        stale = guard.inspect_processes(self.bin_dir, now=2000, process_listing=listing)
        self.assertEqual([(item.name, item.pid) for item in stale], [("apexes-engine", 125)])

    def test_unrelated_executables_and_other_release_directories_are_ignored(self):
        unrelated_dir = self.root / "another-install"
        unrelated_dir.mkdir()
        listing = "\n".join((
            self.row(201, "1-00:00:00", "apexes-market-data-gateway", directory=unrelated_dir),
            self.row(202, "1-00:00:00", "python3"),
            "not a process row",
            "203 1-00:00:00 /usr/local/bin/apexes-engine --version",
        ))
        self.assertEqual(
            guard.inspect_processes(self.bin_dir, now=200000, process_listing=listing), []
        )

    def test_managed_basename_without_executable_path_refuses_ambiguous_identity(self):
        for command in ("apexes-engine", "apexes-market-da"):
            with self.subTest(command=command), self.assertRaisesRegex(
                guard.GuardError, "exact executable path"
            ):
                guard.inspect_processes(
                    self.bin_dir, now=2000,
                    process_listing=f"411 00:20:00 {command}",
                )

    def test_managed_process_from_another_absolute_release_dir_is_ignored(self):
        other = self.root / "other" / "target" / "release"
        other.mkdir(parents=True)
        listing = self.row(412, "1-00:00:00", "apexes-engine", directory=other)
        self.assertEqual(
            guard.inspect_processes(self.bin_dir, now=200000, process_listing=listing), []
        )

    def test_duplicate_managed_processes_are_all_reported_in_stable_order(self):
        listing = "\n".join((
            self.row(304, "00:20:00"),
            self.row(302, "00:20:00"),
        ))
        stale = guard.inspect_processes(self.bin_dir, now=2000, process_listing=listing)
        self.assertEqual([item.pid for item in stale], [302, 304])

    def test_managed_process_with_unparseable_start_time_refuses_inspection(self):
        with self.assertRaisesRegex(guard.GuardError, "cannot determine start time"):
            guard.inspect_processes(
                self.bin_dir, now=2000,
                process_listing=self.row(321, "unknown"),
            )

    def test_missing_or_non_executable_release_binary_refuses_inspection(self):
        self.paths["apexes-engine"].chmod(0o600)
        with self.assertRaisesRegex(guard.GuardError, "not an executable"):
            guard.inspect_processes(self.bin_dir, now=2000, process_listing="")
        self.paths["apexes-engine"].unlink()
        with self.assertRaisesRegex(guard.GuardError, "cannot inspect freshly built"):
            guard.inspect_processes(self.bin_dir, now=2000, process_listing="")

    def test_process_listing_command_failure_refuses_inspection(self):
        failed = subprocess.CompletedProcess(args=["ps"], returncode=1, stdout="", stderr="denied")
        with patch.object(guard.subprocess, "run", return_value=failed) as run:
            with self.assertRaisesRegex(guard.GuardError, "process inspection failed"):
                guard.inspect_processes(self.bin_dir, now=2000)
        run.assert_called_once()
        self.assertEqual(run.call_args.args[0], ["ps", "-axo", "pid=,etime=,comm="])
        self.assertTrue(run.call_args.kwargs["check"] is False)
        self.assertEqual(run.call_args.kwargs["timeout"], guard.PROCESS_LIST_TIMEOUT_SECONDS)

    def test_undecodable_process_listing_refuses_inspection_cleanly(self):
        failure = UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid byte")
        with patch.object(guard.subprocess, "run", side_effect=failure):
            with self.assertRaisesRegex(guard.GuardError, "cannot inspect running processes"):
                guard.inspect_processes(self.bin_dir, now=2000)

    def test_process_listing_timeout_and_missing_ps_refuse_inspection(self):
        for failure in (subprocess.TimeoutExpired("ps", 5), FileNotFoundError("ps")):
            with self.subTest(failure=type(failure).__name__), patch.object(
                guard.subprocess, "run", side_effect=failure
            ):
                with self.assertRaisesRegex(guard.GuardError, "cannot inspect running processes"):
                    guard.inspect_processes(self.bin_dir, now=2000)

    def test_cli_reports_clean_release_process_state(self):
        from io import StringIO
        import contextlib
        with patch.object(guard, "inspect_processes", return_value=[]):
            output = StringIO()
            with contextlib.redirect_stdout(output):
                self.assertEqual(guard.main([str(self.bin_dir)]), 0)
            self.assertIn("no managed Apexes process", output.getvalue())

    def test_cli_reports_stale_without_signalling_process(self):
        listing = self.row(456, "00:25:00")
        with patch.object(guard, "inspect_processes", return_value=[
            guard.StaleProcess("apexes-market-data-gateway", 456, 500, 1000)
        ]):
            from io import StringIO
            import contextlib
            error = StringIO()
            with contextlib.redirect_stderr(error):
                self.assertEqual(guard.main([str(self.bin_dir)]), 1)
            self.assertIn("refusing to reuse", error.getvalue())
            self.assertIn("pid 456", error.getvalue())
            self.assertIn("Launcher", error.getvalue())
        self.assertIn("apexes-market-data-gateway", listing)


if __name__ == "__main__":
    unittest.main()
