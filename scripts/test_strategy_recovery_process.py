"""Bounded process capture tests using small synthetic Python children."""
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import strategy_recovery_process as process


class ProcessTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def run_child(self, source, **kwargs):
        return process.run_case([sys.executable, '-c', source], cwd=self.root,
                                env={'PATH': os.defpath}, **kwargs)

    def test_merges_output_and_preserves_nonzero_status(self):
        result = self.run_child('import sys; print("stdout", flush=True); print("stderr", file=sys.stderr); sys.exit(3)')
        self.assertEqual(result, process.CaseResult(3, 'stdout\nstderr\n'))

    def test_exact_output_capacity_and_overflow(self):
        self.assertEqual(self.run_child('import os; os.write(1,b"x"*64)', limit=64).stdout, 'x'*64)
        with self.assertRaisesRegex(RuntimeError, 'capacity'):
            self.run_child('import os; os.write(1,b"x"*65)', limit=64)

    def test_timeout_while_output_is_open(self):
        started = time.monotonic()
        with self.assertRaisesRegex(RuntimeError, 'deadline'):
            self.run_child('import time; time.sleep(60)', timeout=0.2)
        self.assertLess(time.monotonic() - started, 5)

    def test_timeout_after_stdout_and_stderr_close(self):
        with self.assertRaisesRegex(RuntimeError, 'deadline'):
            self.run_child('import os,time; os.close(1); os.close(2); time.sleep(60)', timeout=0.2)

    def test_descendant_retaining_pipe_is_stopped(self):
        marker = self.root / 'survived'
        source = ('import subprocess,sys; subprocess.Popen([sys.executable,"-c",'
                  '"import time,pathlib; time.sleep(1); pathlib.Path("+repr(sys.argv[1])+").touch()"]);')
        with self.assertRaisesRegex(RuntimeError, 'deadline'):
            process.run_case([sys.executable, '-c', source, str(marker)], cwd=self.root,
                             env={'PATH': os.defpath}, timeout=0.3)
        time.sleep(1.1)
        self.assertFalse(marker.exists())

    def test_invalid_encoding_refused(self):
        with self.assertRaises(UnicodeDecodeError):
            self.run_child('import os; os.write(1,b"\\xff")')

    def test_invalid_budget_does_not_spawn(self):
        for options in ({'timeout': 0}, {'timeout': process.CASE_TIMEOUT + 1},
                        {'limit': 0}, {'limit': process.MAX_OUTPUT + 1}):
            with patch.object(process.subprocess, 'Popen') as spawn, self.assertRaises(ValueError):
                self.run_child('pass', **options)
            spawn.assert_not_called()


if __name__ == '__main__':
    unittest.main()
