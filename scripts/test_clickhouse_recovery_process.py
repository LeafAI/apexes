"""Process limits without a Docker daemon or external service."""
import os
import sys
import unittest
from unittest.mock import patch

from clickhouse_recovery_process import capture


class ProcessTests(unittest.TestCase):
    def child(self, source, **options):
        return capture([sys.executable, '-c', source], env={'PATH': os.defpath},
                       timeout=options.pop('timeout', 5), **options)

    def test_binary_stdout_and_separate_stderr(self):
        result = self.child('import os; os.write(1,b"\\xff\\x00"); os.write(2,b"diagnostic"); raise SystemExit(3)')
        self.assertEqual((result.returncode, result.stdout, result.stderr), (3, b'\xff\x00', b'diagnostic'))

    def test_both_stream_limits(self):
        for stream, limit in ((1, 'stdout_limit'), (2, 'stderr_limit')):
            self.assertEqual(self.child(f'import os; os.write({stream},b"x"*64)', **{limit: 64}).returncode, 0)
            with self.assertRaisesRegex(RuntimeError, 'capacity'):
                self.child(f'import os; os.write({stream},b"x"*65)', **{limit: 64})

    def test_concurrent_streams_drained_without_deadlock(self):
        result = self.child('import os; os.write(2,b"e"*200000); os.write(1,b"o"*200000)')
        self.assertEqual(result.stderr, b'e'*200000)
        self.assertEqual(result.stdout, b'o'*200000)

    def test_deadline_open_or_closed_pipes(self):
        for source in ('import time; time.sleep(30)', 'import os,time; os.close(1); os.close(2); time.sleep(30)'):
            with self.assertRaisesRegex(RuntimeError, 'deadline'):
                self.child(source, timeout=0.1)

    def test_invalid_limits_refuse_before_spawn(self):
        for options in ({'timeout': 0}, {'stdout_limit': 0}, {'stderr_limit': 0}, {'timeout': 61}):
            with patch('clickhouse_recovery_process.subprocess.Popen') as spawn, self.assertRaises(ValueError):
                self.child('pass', **options)
            spawn.assert_not_called()


if __name__ == '__main__':
    unittest.main()
