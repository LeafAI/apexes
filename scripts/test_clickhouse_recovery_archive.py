"""Synthetic archive identity, publication and offline review tests."""
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import clickhouse_recovery_archive as archive
import clickhouse_recovery_fixture as fixture
import verify_clickhouse_recovery_archive as review


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = self.root / 'source'
        self.source.mkdir()
        self.path = self.source / 'archive.zip'
        self.raw = b'synthetic archive bytes\x00\xff'
        self.path.write_bytes(self.raw)
        self.expected = (len(self.raw), hashlib.sha256(self.raw).hexdigest())
        self.output = self.root / 'output'
        self.output.mkdir()
        self.destination = self.output / 'archive.zip'
        self.receipt_path = self.output / 'receipt.json'
        self.receipt = {
            'kind': 'synthetic_clickhouse_native_recovery', 'clickhouse': '25.12.1.1',
            'local_image_id': 'sha256:' + 'a'*64,
            'archive_bytes': self.expected[0], 'archive_sha256': self.expected[1],
            'ddl_sha256': hashlib.sha256('\n'.join(fixture.schema().values()).encode()).hexdigest(),
            'rows': fixture.COUNTS, 'rowbinary_sha256': {table: 'b'*64 for table in fixture.COUNTS},
            'exact_schema_and_rows_restored': True, 'archive_transfer_verified': True,
            'fresh_network_isolated_servers': True, 'deployment_recovery_qualified': False,
        }

    def select(self, raw=None):
        raw = json.dumps(self.receipt).encode() if raw is None else raw
        self.receipt_path.write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def verify(self, digest):
        return review.verify(self.receipt_path, self.path, digest)

    def test_pinned_binary_copy_exclusive_and_private(self):
        with archive.pinned_archive(self.path) as selected:
            self.assertEqual(selected.digest(), self.expected)
            archive.retain_archive(selected, self.destination, self.expected)
            self.assertEqual(self.destination.read_bytes(), self.raw)
            self.assertEqual(stat.S_IMODE(self.destination.stat().st_mode), 0o600)
            with self.assertRaises(FileExistsError):
                archive.retain_archive(selected, self.destination, self.expected)
            with self.assertRaises(ValueError):
                archive.retain_archive(selected, self.source / 'other', self.expected)
        self.assertEqual(self.destination.read_bytes(), self.raw)

    def test_unsafe_leaf_and_immediate_parent(self):
        alias = self.source / 'alias'
        os.link(self.path, alias)
        with archive.pinned_archive(self.path) as selected, self.assertRaises(ValueError):
            selected.digest()
        alias.unlink()
        alias.symlink_to(self.path)
        with self.assertRaises(OSError), archive.pinned_archive(alias):
            pass
        alias.unlink()
        os.mkfifo(alias)
        with archive.pinned_archive(alias) as selected, self.assertRaises(ValueError):
            selected.digest()
        parent_link = self.root / 'linked'
        parent_link.symlink_to(self.source, target_is_directory=True)
        with self.assertRaises(OSError), archive.pinned_archive(parent_link / self.path.name):
            pass
        with archive.pinned_archive(self.path) as selected, self.assertRaises(OSError):
            archive.retain_archive(selected, parent_link / 'new', self.expected)

    def test_bounded_read_and_same_byte_replacement(self):
        with archive.pinned_archive(self.path) as selected, self.assertRaises(ValueError):
            selected.digest(limit=1)
        with self.assertRaises(ValueError), archive.pinned_archive(self.path) as selected:
            selected.digest()
            self.path.rename(self.source / 'old')
            self.path.write_bytes(self.raw)

    def test_observed_parent_replacement(self):
        with self.assertRaises(ValueError), archive.pinned_archive(self.path) as selected:
            selected.digest()
            self.source.rename(self.root / 'old-source')
            self.source.mkdir()
            self.path.write_bytes(self.raw)

    def test_publication_sync_failure_retains_ambiguous_bytes(self):
        sync = os.fsync
        def failed(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError('fixture sync failure')
            sync(fd)
        with archive.pinned_archive(self.path) as selected:
            with patch.object(archive.os, 'fsync', side_effect=failed), self.assertRaises(OSError):
                archive.retain_archive(selected, self.destination, self.expected)
            self.assertEqual(self.destination.read_bytes(), self.raw)
            with self.assertRaises(FileExistsError):
                archive.retain_archive(selected, self.destination, self.expected)

    def test_review_selected_receipt_and_archive_without_execution(self):
        digest = self.select()
        with patch('clickhouse_recovery_container.docker') as docker:
            result = self.verify(digest)
            docker.assert_not_called()
        self.assertEqual(result, self.verify(digest))
        self.assertEqual(result['archive_sha256'], self.expected[1])
        self.assertTrue(result['archive_bytes_verified'])
        for field in ('archive_contents_validated', 'restore_executed', 'deployment_recovery_qualified', 'retention_authorized'):
            self.assertIs(result[field], False)
        with self.assertRaises(ValueError):
            self.verify('0'*64)
        self.path.write_bytes(self.raw + b'x')
        with self.assertRaises(ValueError):
            self.verify(digest)

    def test_reselected_invalid_receipt_contract_refused(self):
        original = dict(self.receipt)
        for field, value in (('archive_bytes', True), ('archive_sha256', '0'*64),
                             ('ddl_sha256', '0'*64), ('exact_schema_and_rows_restored', False),
                             ('deployment_recovery_qualified', True), ('rows', {}), ('extra', True)):
            self.receipt = dict(original, **{field: value})
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.verify(self.select())
        for raw in (b'{"kind":1,"kind":2}', b'\xff', b' '*(65536+1)):
            with self.assertRaises(ValueError):
                self.verify(self.select(raw))

    def test_receipt_replacement_during_archive_digest_refused(self):
        digest = self.select()
        original = archive.Archive.digest
        def replaced(selected, *args):
            result = original(selected, *args)
            raw = self.receipt_path.read_bytes()
            self.receipt_path.rename(self.output / 'old')
            self.receipt_path.write_bytes(raw)
            return result
        with patch.object(archive.Archive, 'digest', replaced), self.assertRaises(ValueError):
            self.verify(digest)

    def test_cli_success_and_refusal_do_not_echo_paths(self):
        digest = self.select()
        args = [sys.executable, str(Path(review.__file__)), '--receipt', str(self.receipt_path),
                '--archive', str(self.path), '--sha256']
        result = subprocess.run(args + [digest], capture_output=True, check=True, timeout=5)
        self.assertTrue(json.loads(result.stdout)['archive_bytes_verified'])
        result = subprocess.run(args + ['0'*64], capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b'')
        self.assertNotIn(str(self.root).encode(), result.stderr)


if __name__ == '__main__':
    unittest.main()
