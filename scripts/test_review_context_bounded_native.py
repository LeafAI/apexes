"""Bounded process tests for both historical context native review paths."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

import bounded_native_review as bounded


class BoundedReviewTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def run_code(self, code, limit=1024, timeout=5):
        return bounded.run([sys.executable, "-B", "-c", code],
                           self.root, limit, timeout)

    def test_exact_boundary_and_empty_or_nonzero_refusal(self):
        self.assertEqual(self.run_code("print('x'*1023)"), b"x"*1023+b"\n")
        for source in ("pass", "print('{}'); raise SystemExit(7)"):
            with self.subTest(source=source), self.assertRaises(ValueError):
                self.run_code(source)

    def test_oversized_stream_is_refused_while_child_is_running(self):
        before = time.monotonic()
        with self.assertRaisesRegex(ValueError, "capacity"):
            self.run_code("import os,time\n"
                          "while True: os.write(1,b'x'*65536); time.sleep(.001)",
                          limit=1024, timeout=5)
        self.assertLess(time.monotonic()-before, 4)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_deadline_with_no_output_or_incremental_output(self):
        for source in ("import time; time.sleep(30)",
                       "import time,os\nwhile True: os.write(1,b'x'); time.sleep(.03)"):
            with self.subTest(source=source), self.assertRaises(subprocess.TimeoutExpired):
                self.run_code(source, timeout=.25)

    def test_deadline_when_stdout_closed_before_process_exit(self):
        with self.assertRaises(subprocess.TimeoutExpired):
            self.run_code("import os,time; os.close(1); time.sleep(30)", timeout=.25)

    def test_descendant_holding_pipe_cannot_extend_deadline(self):
        if not hasattr(os, "fork"):
            self.skipTest("requires POSIX fork")
        with self.assertRaises(subprocess.TimeoutExpired):
            self.run_code("import os,time\nif os.fork()==0: time.sleep(30)\n"
                          "else: os._exit(0)", timeout=.25)

    def test_environment_and_stdin_are_not_inherited(self):
        self.assertEqual(self.run_code(
            "import os,sys\n"
            "assert set(os.environ) <= {'PATH','LC_ALL','LC_CTYPE'}\n"
            "assert sys.stdin.read() == ''\n"
            "assert os.getcwd() == " + repr(str(self.root)) + "\n"
            "print('ok')"), b"ok\n")

    def test_invalid_capacity(self):
        for maximum in (0, -1, True, 1.5):
            with self.assertRaises(ValueError):
                self.run_code("print('x')", limit=maximum)
