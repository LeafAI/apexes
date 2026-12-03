"""Offline receipt tests; no database, Cargo or live credentials required."""
import hashlib
import json
import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest.mock import patch

import qualify_strategy_timer_recovery as recovery
import strategy_recovery_receipt as evidence


class ReceiptTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.path = self.root / 'receipt.json'
        self.expected = [(name, *recovery.test_target(name)) for name in recovery.TESTS]
        self.records = [evidence.case_record(name, package, target, f'test {name} ... ok\n')
                        for name, package, target in self.expected]

    def encode(self):
        return evidence.encode('timer', self.expected, self.records)

    def verify(self, digest):
        return evidence.verify(self.path, digest, 'timer', self.expected)

    def write(self, raw):
        self.path.write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def test_exclusive_private_receipt_and_deterministic_review(self):
        raw = self.encode()
        digest = evidence.retain(self.path, raw)
        self.assertEqual(digest, hashlib.sha256(raw).hexdigest())
        self.assertEqual(self.path.read_bytes(), raw)
        self.assertEqual(stat.S_IMODE(self.path.stat().st_mode), 0o600)
        result = self.verify(digest)
        self.assertEqual(result, self.verify(digest))
        self.assertEqual(result['case_count'], len(self.expected))
        self.assertTrue(result['receipt_schema_validated'])
        for key in ('case_outputs_verified', 'live_exchange_qualified', 'production_recovery_qualified', 'deployment_authorized'):
            self.assertIs(result[key], False)
        with self.assertRaises(FileExistsError):
            evidence.retain(self.path, b'other')
        self.assertEqual(self.path.read_bytes(), raw)

    def test_selected_case_order_scope_and_complete_schema(self):
        receipt = json.loads(self.encode())
        for cases in ([], self.records[:-1], self.records[::-1], [self.records[0]] * len(self.records)):
            with self.assertRaises(ValueError):
                evidence.encode('timer', self.expected, cases)
        for field, value in [('schema_version', True), ('suite', 'all'), ('kind', 'other'),
                             ('deployment_authorized', True), ('live_exchange_qualified', 0),
                             ('production_recovery_qualified', None), ('extra', True)]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                evidence.validate(dict(receipt, **{field: value}), 'timer', self.expected)
        for field, value in [('package', 'other'), ('target', 'other'), ('name', 'other'),
                             ('output_bytes', True), ('output_bytes', evidence.MAX_OUTPUT + 1),
                             ('output_sha256', 'X' * 64), ('exact_pass_observed', 1), ('extra', True)]:
            changed = [dict(self.records[0], **{field: value}), *self.records[1:]]
            with self.subTest(field=field), self.assertRaises(ValueError):
                evidence.encode('timer', self.expected, changed)

    def test_noncanonical_duplicate_and_invalid_json_refused(self):
        raw = self.encode()
        for changed in (raw + b' ', raw.replace(b'"schema_version":1', b'"schema_version":1,"schema_version":1'),
                        raw.replace(b'"schema_version":1', b'"schema_version":1.0'), b'\xff',
                        b'', b' ' * (evidence.MAX_RECEIPT + 1)):
            with self.subTest(changed=changed[:30]), self.assertRaises(ValueError):
                self.verify(self.write(changed))
        digest = self.write(raw)
        with self.assertRaises(ValueError):
            self.verify('0'*64)
        with self.assertRaises(ValueError):
            evidence.verify(self.path, digest, 'all', self.expected)

    def test_link_fifo_and_parent_symlink_refusal(self):
        digest = evidence.retain(self.path, self.encode())
        alias = self.root / 'alias'
        os.link(self.path, alias)
        with self.assertRaises(ValueError):
            self.verify(digest)
        alias.unlink()
        alias.symlink_to(self.path)
        with self.assertRaises(OSError):
            evidence.verify(alias, digest, 'timer', self.expected)
        alias.unlink()
        os.mkfifo(alias)
        with self.assertRaises(ValueError):
            evidence.verify(alias, digest, 'timer', self.expected)
        store = self.root / 'store'
        store.mkdir()
        linked = self.root / 'linked'
        linked.symlink_to(store, target_is_directory=True)
        with self.assertRaises(OSError):
            evidence.retain(linked / 'receipt', self.encode())
        self.assertEqual(list(store.iterdir()), [])

    def test_same_byte_replacement_during_validation_refused(self):
        raw = self.encode()
        digest = self.write(raw)
        original = evidence.validate
        def replaced(*args):
            result = original(*args)
            self.path.rename(self.root / 'old')
            self.path.write_bytes(raw)
            return result
        with patch.object(evidence, 'validate', side_effect=replaced), self.assertRaises(ValueError):
            self.verify(digest)

    def test_directory_sync_failure_preserves_ambiguous_receipt(self):
        raw = self.encode()
        original = os.fsync
        def failed(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError('fixture sync failure')
            original(fd)
        with patch.object(evidence.os, 'fsync', side_effect=failed), self.assertRaises(OSError):
            evidence.retain(self.path, raw)
        self.assertEqual(self.path.read_bytes(), raw)
        with self.assertRaises(FileExistsError):
            evidence.retain(self.path, raw)

    def test_cli_offline_mode_does_not_run_qualification(self):
        digest = self.write(self.encode())
        args = ['qualify', '--read-receipt', str(self.path), '--sha256', digest]
        with patch('sys.argv', args), patch.object(recovery, 'qualify') as qualify, patch('builtins.print') as output:
            recovery.main()
            qualify.assert_not_called()
            self.assertTrue(json.loads(output.call_args.args[0])['receipt_schema_validated'])
        for changed in (args + ['--pg-bindir', '/unused'], args[:-2], args + ['--receipt', '/unused']):
            with patch('sys.argv', changed), patch.object(recovery, 'qualify') as qualify, patch('sys.stderr'):
                with self.assertRaises(SystemExit):
                    recovery.main()
                qualify.assert_not_called()

    def test_receipt_only_written_after_complete_qualification(self):
        args = ['qualify', '--pg-bindir', '/unused', '--receipt', str(self.path)]
        with patch('sys.argv', args), patch.object(recovery, 'qualify', side_effect=RuntimeError('failure')):
            with self.assertRaises(RuntimeError):
                recovery.main()
            self.assertFalse(self.path.exists())
        with patch('sys.argv', args), patch.object(recovery, 'qualify', return_value=self.records[:-1]):
            with self.assertRaises(ValueError):
                recovery.main()
            self.assertFalse(self.path.exists())
        with patch('sys.argv', args), patch.object(recovery, 'qualify', return_value=self.records), patch('builtins.print'):
            recovery.main()
            self.assertTrue(self.verify(hashlib.sha256(self.path.read_bytes()).hexdigest())['receipt_schema_validated'])


if __name__ == '__main__':
    unittest.main()
