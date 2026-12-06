"""Exercise real isolated subprocesses, bounded retention and failure cleanup."""
import argparse
import errno
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import depth_capture_process as stage
import acquire_depth_evidence as acquire
from test_acquire_depth_evidence import AcquisitionTests, FAKE


class ProcessTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.output = self.root / "stdout.json"
        self.stderr = self.root / "stdout.stderr"

    def run_stage(self, program, *, timeout=5, stdout_limit=8192,
                  stderr_limit=8192, env=None):
        stage.run([sys.executable, "-c", program], self.output, timeout,
                  {} if env is None else env, stdout_limit=stdout_limit,
                  stderr_limit=stderr_limit)

    def assert_output(self, stdout, stderr):
        self.assertEqual(self.output.read_bytes(), stdout)
        self.assertEqual(self.stderr.read_bytes(), stderr)
        for file in (self.output, self.stderr):
            self.assertEqual(stat.S_IMODE(file.stat().st_mode), 0o600)

    def test_success_retains_exact_binary_streams(self):
        self.run_stage("import os; os.write(1,b'abc\\x00\\xff'); os.write(2,b'log\\xff')")
        self.assert_output(b"abc\x00\xff", b"log\xff")

    def test_no_output_is_valid_process_result(self):
        self.run_stage("pass")
        self.assert_output(b"", b"")

    def test_stdin_is_closed(self):
        self.run_stage("import sys; assert sys.stdin.read() == ''; print('done')")
        self.assert_output(b"done\n", b"")

    def test_environment_is_exactly_supplied(self):
        self.run_stage("import os; print(os.environ['SELECTED']); "
                       "assert 'APEXES_CRED_SENTINEL' not in os.environ",
                       env={"SELECTED": "yes"})
        self.assert_output(b"yes\n", b"")

    def test_both_streams_exact_limit(self):
        self.run_stage("import os; os.write(1,b'a'*4096); os.write(2,b'b'*4096)",
                       stdout_limit=4096, stderr_limit=4096)
        self.assert_output(b"a" * 4096, b"b" * 4096)

    def test_concurrent_large_streams_without_pipe_deadlock(self):
        size = 1024 * 1024
        self.run_stage(
            "import os, threading\n"
            "def send(fd, b):\n"
            "    for _ in range(256): os.write(fd,b*4096)\n"
            "a=threading.Thread(target=send,args=(1,b'a'))\n"
            "b=threading.Thread(target=send,args=(2,b'b'))\n"
            "a.start(); b.start(); a.join(); b.join()",
            stdout_limit=size, stderr_limit=size)
        self.assert_output(b"a" * size, b"b" * size)

    def test_stdout_overflow_keeps_exact_prefix(self):
        with self.assertRaisesRegex(stage.StageError, "^stdout exceeded retained byte limit$"):
            self.run_stage("import os; os.write(1,b'a'*8193)", stdout_limit=8192)
        self.assertEqual(self.output.read_bytes(), b"a" * 8192)
        self.assertLessEqual(self.stderr.stat().st_size, 8192)

    def test_stderr_overflow_keeps_exact_prefix(self):
        with self.assertRaisesRegex(stage.StageError, "^stderr exceeded retained byte limit$"):
            self.run_stage("import os; os.write(2,b'b'*4097)", stderr_limit=4096)
        self.assertEqual(self.stderr.read_bytes(), b"b" * 4096)
        self.assertLessEqual(self.output.stat().st_size, 8192)

    def test_one_byte_limit(self):
        with self.assertRaises(stage.StageError):
            self.run_stage("import os; os.write(1,b'ab')", stdout_limit=1)
        self.assertEqual(self.output.read_bytes(), b"a")

    def test_overflow_after_multiple_blocks(self):
        limit = 2 * stage.BLOCK + 17
        with self.assertRaisesRegex(stage.StageError, "stdout exceeded"):
            self.run_stage("import os; os.write(1,b'a'*200000)", stdout_limit=limit)
        self.assertEqual(self.output.read_bytes(), b"a" * limit)

    def test_unbounded_writer_is_terminated_not_retried(self):
        marker = self.root / "launch"
        program = (
            "import os,pathlib\n"
            f"p=pathlib.Path({str(marker)!r}); p.write_bytes(b'once')\n"
            "while True: os.write(1,b'x'*8192)\n"
        )
        started = time.monotonic()
        with self.assertRaisesRegex(stage.StageError, "stdout exceeded"):
            self.run_stage(program, stdout_limit=2048)
        self.assertLess(time.monotonic() - started, 5)
        self.assertEqual(marker.read_bytes(), b"once")
        self.assertEqual(self.output.stat().st_size, 2048)

    def test_nonzero_exit_retains_diagnostic_without_disclosing_it(self):
        with self.assertRaisesRegex(stage.StageError, "^exited with status 17$") as error:
            self.run_stage("import sys; print('partial'); "
                           "print('SECRET_DIAGNOSTIC',file=sys.stderr); sys.exit(17)")
        self.assertNotIn("SECRET_DIAGNOSTIC", str(error.exception))
        self.assert_output(b"partial\n", b"SECRET_DIAGNOSTIC\n")

    def test_signal_exit_is_failure(self):
        with self.assertRaisesRegex(stage.StageError, "exited with status -"):
            self.run_stage("import os, signal; os.kill(os.getpid(),signal.SIGTERM)")

    def test_timeout_with_open_pipes_retains_prefix(self):
        with self.assertRaisesRegex(stage.StageError, "^timed out$"):
            self.run_stage("import os,time; os.write(1,b'partial'); "
                           "os.write(2,b'diagnostic'); time.sleep(60)", timeout=1)
        self.assert_output(b"partial", b"diagnostic")

    def test_timeout_after_both_pipes_closed(self):
        with self.assertRaisesRegex(stage.StageError, "^timed out$"):
            self.run_stage("import os,time; os.close(1); os.close(2); "
                           "time.sleep(60)", timeout=1)
        self.assert_output(b"", b"")

    def test_timeout_after_leader_exits_with_descendant_holding_pipes(self):
        marker = self.root / "descendant-survived"
        child = f"import time,pathlib; time.sleep(2); pathlib.Path({str(marker)!r}).touch()"
        program = ("import subprocess,sys; subprocess.Popen("
                   f"[sys.executable,'-c',{child!r}]); print('leader')")
        with self.assertRaisesRegex(stage.StageError, "^timed out$"):
            self.run_stage(program, timeout=1)
        time.sleep(1.3)
        self.assertFalse(marker.exists())
        self.assert_output(b"leader\n", b"")

    def test_overflow_kills_descendant_in_same_group(self):
        marker = self.root / "descendant-survived"
        child = f"import time,pathlib; time.sleep(1); pathlib.Path({str(marker)!r}).touch()"
        program = ("import subprocess,sys,os; subprocess.Popen("
                   f"[sys.executable,'-c',{child!r}]); os.write(1,b'x'*2000)")
        with self.assertRaisesRegex(stage.StageError, "stdout exceeded"):
            self.run_stage(program, stdout_limit=100)
        time.sleep(1.2)
        self.assertFalse(marker.exists())
        self.assertEqual(self.output.stat().st_size, 100)

    def test_nonzero_leader_exit_with_descendant_is_bounded(self):
        program = ("import subprocess,sys; subprocess.Popen("
                   "[sys.executable,'-c','import time; time.sleep(60)']); sys.exit(7)")
        started = time.monotonic()
        with self.assertRaisesRegex(stage.StageError, "timed out"):
            self.run_stage(program, timeout=1)
        self.assertLess(time.monotonic() - started, 5)

    def test_existing_stdout_never_overwritten_or_executed(self):
        self.output.write_bytes(b"preserve")
        with patch.object(stage.subprocess, "Popen") as launch:
            with self.assertRaises(FileExistsError):
                self.run_stage("pass")
            launch.assert_not_called()
        self.assertEqual(self.output.read_bytes(), b"preserve")
        self.assertFalse(self.stderr.exists())

    def test_existing_stderr_never_overwritten_or_executed(self):
        self.stderr.write_bytes(b"preserve")
        with patch.object(stage.subprocess, "Popen") as launch:
            with self.assertRaises(FileExistsError):
                self.run_stage("pass")
            launch.assert_not_called()
        self.assertEqual(self.stderr.read_bytes(), b"preserve")
        self.assertEqual(self.output.read_bytes(), b"")

    def test_symlink_stdout_refused(self):
        marker = self.root / "marker"
        marker.write_bytes(b"preserve")
        self.output.symlink_to(marker)
        with patch.object(stage.subprocess, "Popen") as launch:
            with self.assertRaises(OSError):
                self.run_stage("pass")
            launch.assert_not_called()
        self.assertEqual(marker.read_bytes(), b"preserve")

    def test_symlink_stderr_refused(self):
        marker = self.root / "marker"
        marker.write_bytes(b"preserve")
        self.stderr.symlink_to(marker)
        with patch.object(stage.subprocess, "Popen") as launch:
            with self.assertRaises(OSError):
                self.run_stage("pass")
            launch.assert_not_called()
        self.assertEqual(marker.read_bytes(), b"preserve")

    def test_invalid_limits_refused_before_creation_or_launch(self):
        for invalid in (True, False, 0, -1, 1.5, "1", None):
            for field in ("timeout", "stdout_limit", "stderr_limit"):
                args = {"timeout": 5, "stdout_limit": 8, "stderr_limit": 8}
                args[field] = invalid
                with self.subTest(field=field, invalid=invalid):
                    with patch.object(stage.subprocess, "Popen") as launch:
                        with self.assertRaises(ValueError):
                            self.run_stage("pass", **args)
                        launch.assert_not_called()
                    self.assertFalse(self.output.exists())
                    self.assertFalse(self.stderr.exists())

    def test_launch_failure_retains_private_diagnostics(self):
        with self.assertRaises(FileNotFoundError):
            stage.run([str(self.root / "missing")], self.output, 5, {},
                      stdout_limit=10)
        self.assert_output(b"", b"")

    def test_output_sync_failure_is_not_success(self):
        with patch.object(stage.os, "fsync", side_effect=OSError(errno.EIO, "sync")):
            with self.assertRaises(OSError):
                self.run_stage("print('result')")
        self.assertEqual(self.output.read_bytes(), b"result\n")

    def test_group_cleanup_timeout_reported_without_process_details(self):
        class Process:
            pid = 123
            def wait(self, *, timeout):
                raise subprocess.TimeoutExpired("SECRET_COMMAND", timeout)
        with patch.object(stage.os, "killpg") as kill:
            with self.assertRaisesRegex(stage.StageError, "^process group cleanup timed out$"):
                stage.stop_group(Process())
            kill.assert_called_once_with(123, signal.SIGKILL)

    def test_missing_process_group_is_already_stopped(self):
        class Process:
            pid = 123
            def wait(self, *, timeout):
                self.timeout = timeout
        process = Process()
        with patch.object(stage.os, "killpg", side_effect=ProcessLookupError):
            stage.stop_group(process)
        self.assertEqual(process.timeout, stage.STOP_TIMEOUT)

    def test_unexpected_drain_error_stops_process(self):
        with patch.object(stage, "drain", side_effect=OSError(errno.EIO, "drain")), \
                patch.object(stage, "stop_group", wraps=stage.stop_group) as stop:
            with self.assertRaises(OSError):
                self.run_stage("import time; time.sleep(60)")
            stop.assert_called_once()
            self.assertIsNotNone(stop.call_args.args[0].returncode)

    def test_no_process_descriptors_leaked(self):
        if not Path("/proc/self/fd").exists():
            self.skipTest("Linux descriptor inventory")
        before = len(os.listdir("/proc/self/fd"))
        for n in range(5):
            self.output = self.root / f"test-{n}.json"
            self.stderr = self.output.with_suffix(".stderr")
            with self.assertRaises(stage.StageError):
                self.run_stage("import os; os.write(1,b'ab')", stdout_limit=1)
        self.assertEqual(len(os.listdir("/proc/self/fd")), before)


class WorkflowTests(AcquisitionTests):
    # Reuse the existing real CLI fixtures and add failure injections without
    # replacing the subprocess implementation under test.
    def test_capture_stage_diagnostics_are_bounded_and_no_selection(self):
        for mode in ("overflow_completion", "overflow_stderr"):
            with self.subTest(mode=mode):
                result = self.run_capture(mode, output=mode)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("exceeded retained byte limit", result.stderr)
                self.assertNotIn("PRIVATE_LOG", result.stderr)
                root = self.root / mode
                self.assertFalse((root / "selection.json").exists())
                self.assertLessEqual((root / "completion.json").stat().st_size,
                                     acquire.MAX_INSTRUMENT_BYTES)
                self.assertLessEqual((root / "completion.stderr").stat().st_size,
                                     stage.MAX_STDERR)
                self.assertFalse((root / "qualified.json").exists())

    def test_later_stage_overflow_retains_predecessor_diagnostics(self):
        for mode, stage_name, previous, next_name in (
            ("overflow_qualify_stderr", "qualified", "completion", "replay.json"),
            ("overflow_replay_stderr", "replay", "qualified", "selection.json"),
        ):
            with self.subTest(mode=mode):
                result = self.run_capture(mode, output=mode)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(stage_name + " stderr exceeded", result.stderr)
                self.assertNotIn("PRIVATE_LOG", result.stderr)
                root = self.root / mode
                self.assertTrue((root / (previous + ".json")).is_file())
                self.assertEqual((root / (stage_name + ".stderr")).stat().st_size,
                                 stage.MAX_STDERR)
                self.assertFalse((root / next_name).exists())
                self.assertFalse((root / "selection.json").exists())

    def direct_capture(self, mode, name):
        tool = self.root / ("fixture-" + name)
        tool.write_text("#!" + sys.executable + "\n" +
                        FAKE.replace("MODE", repr(mode), 1))
        tool.chmod(0o700)
        args = argparse.Namespace(
            collector=tool, manifest=tool, instrument=self.instrument,
            output=self.root / name, symbol="BTCUSDT", market="spot",
            duration_seconds=1,
        )
        with patch.dict(os.environ, {"APEXES_CAPTURE_CLICKHOUSE_URL":
                                     "http://fixture.invalid"}):
            return acquire.acquire(args)

    def test_stage_specific_stdout_limits(self):
        with patch.object(stage, "run", wraps=stage.run) as run:
            marker = self.direct_capture("ok", "direct")
        self.assertTrue(marker.is_file())
        self.assertEqual([call.kwargs["stdout_limit"] for call in run.call_args_list],
                         [acquire.MAX_INSTRUMENT_BYTES, acquire.MAX_ARTIFACT_BYTES,
                          acquire.MAX_ARTIFACT_BYTES])
        self.assertEqual([call.args[2] for call in run.call_args_list],
                         [181, 120, 120])
        self.assertIn("APEXES_CAPTURE_CLICKHOUSE_URL", run.call_args_list[0].args[3])
        self.assertNotIn("APEXES_CAPTURE_CLICKHOUSE_URL", run.call_args_list[2].args[3])

    def test_replay_stdout_overflow_preserves_predecessors_but_no_marker(self):
        with patch.object(acquire, "MAX_ARTIFACT_BYTES", 4096):
            with self.assertRaisesRegex(acquire.AcquisitionError, "replay stdout exceeded"):
                self.direct_capture("overflow_replay_stdout", "replay-overflow")
        root = self.root / "replay-overflow"
        self.assertTrue((root / "completion.json").is_file())
        self.assertTrue((root / "qualified.json").is_file())
        self.assertEqual((root / "replay.json").stat().st_size, 4096)
        self.assertFalse((root / "selection.json").exists())

    def test_wrapper_does_not_disclose_subprocess_command_or_environment(self):
        target = self.root / "test.json"
        with self.assertRaisesRegex(acquire.AcquisitionError,
                                    "^test stderr exceeded retained byte limit; do not reuse the run$") as err:
            with patch.object(stage, "run", side_effect=stage.StageError(
                    "stderr exceeded retained byte limit")):
                acquire.run_stage(["PRIVATE_COMMAND"], target, 5,
                                  {"PRIVATE_ENV": "secret"}, stdout_limit=100)
        self.assertNotIn("PRIVATE", str(err.exception))

    def test_qualification_stdout_overflow_uses_bound_before_replay(self):
        # Inject the existing artifact cap to a small value; the actual
        # process runner must stop and preserve only that prefix.
        output = self.root / "qualified.json"
        with self.assertRaisesRegex(acquire.AcquisitionError, "qualified stdout exceeded"):
            acquire.run_stage([sys.executable, "-c", "print('x'*1000)"], output,
                              5, {}, stdout_limit=100)
        self.assertEqual(output.stat().st_size, 100)


if __name__ == "__main__":
    unittest.main()
