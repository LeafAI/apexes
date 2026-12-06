"""Offline depth evidence review against the existing synthetic acquisition tools."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import acquire_depth_evidence as acquisition
from test_acquire_depth_evidence import FAKE, RUN_ID, SCRIPT
import verify_depth_selection as review


class ReviewTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.template = Path(temporary.name)
        tool = cls.template / 'fixture'
        tool.write_text('#!' + sys.executable + '\n' + FAKE.replace('MODE', repr('ok'), 1))
        tool.chmod(0o700)
        instrument = cls.template / 'instrument.json'
        instrument.write_text('{"symbol":"BTCUSDT"}')
        cls.capture = cls.template / 'capture'
        result = subprocess.run([sys.executable, str(SCRIPT), '--collector', str(tool), '--manifest', str(tool),
                                 '--instrument', str(instrument), '--output', str(cls.capture), '--symbol', 'BTCUSDT',
                                 '--market', 'spot', '--duration-seconds', '1'],
                                env=dict(os.environ, APEXES_CAPTURE_CLICKHOUSE_URL='http://fixture.invalid'),
                                capture_output=True, text=True, timeout=20)
        if result.returncode:
            raise AssertionError('synthetic acquisition failed')

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name) / 'copied-capture'
        shutil.copytree(self.capture, self.root)
        self.marker = self.root / 'selection.json'
        self.selection = json.loads(self.marker.read_bytes())
        self.original_digest = hashlib.sha256(self.marker.read_bytes()).hexdigest()

    def select(self):
        raw = json.dumps(self.selection, sort_keys=True).encode()
        self.marker.write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def replace_artifact(self, name, change):
        path = self.root / name
        value = json.loads(path.read_bytes())
        change(value)
        raw = json.dumps(value).encode()
        path.write_bytes(raw)
        self.selection['sha256'][name] = hashlib.sha256(raw).hexdigest()
        return self.select()

    def test_success_after_relocation_and_no_store_access(self):
        with patch.object(acquisition.depth_capture_process.subprocess, 'Popen') as execute, patch.object(acquisition, 'read_bytes') as read:
            first = review.verify(self.root, self.original_digest)
            self.assertEqual(first, review.verify(self.root, self.original_digest))
            execute.assert_not_called()
            read.assert_not_called()
        self.assertEqual(first['event_count'], 1)
        self.assertEqual(first['run_id'], RUN_ID)
        self.assertTrue(first['artifact_bytes_verified'])
        self.assertTrue(first['retained_contract_verified'])
        for field in ('replay_executed', 'upstream_completeness_verified', 'independently_attested', 'deployment_authorized'):
            self.assertIs(first[field], False)

    def test_exact_selected_digest_and_each_artifact_digest(self):
        for digest in ('0'*64, self.original_digest.upper(), '', None):
            with self.subTest(digest=digest), self.assertRaises(ValueError):
                review.verify(self.root, digest)
        for name in self.selection['sha256']:
            path = self.root / name
            raw = path.read_bytes()
            with self.subTest(name=name):
                path.write_bytes(raw + b' ')
                with self.assertRaises(ValueError):
                    review.verify(self.root, self.original_digest)
                path.write_bytes(raw)

    def test_selection_schema_and_path_set(self):
        original = dict(self.selection)
        for field, value in [('schema_version', True), ('event_count', True), ('event_count', 0),
                             ('run_id', '../other'), ('symbol', 'btc'), ('market', 'other'),
                             ('source_id', 'other'), ('upstream_completeness_verified', True),
                             ('independently_attested', 0), ('extra', True)]:
            self.selection = dict(original, **{field: value})
            with self.subTest(field=field), self.assertRaises((ValueError, TypeError)):
                review.verify(self.root, self.select())
        for field in original:
            self.selection = dict(original)
            del self.selection[field]
            with self.subTest(missing=field), self.assertRaises(ValueError):
                review.verify(self.root, self.select())
        self.selection = dict(original)
        digests = dict(original['sha256'])
        del digests['instrument.json']
        for path in ('../instrument.json', '/etc/passwd', 'receipts/../instrument.json', 'instrument.json/'):
            self.selection['sha256'] = dict(digests, **{path: 'a'*64})
            with self.subTest(path=path), self.assertRaises(ValueError):
                review.verify(self.root, self.select())

    def test_reselected_invalid_completion_or_replay_contract_refused(self):
        for name, field, value in [('completion.json', 'stop_reason', 'interrupt'),
                                   ('completion.json', 'receipt_path', '/unrelated/file.jsonl'),
                                   ('completion.json', 'receipt_path', 'receipts/' + RUN_ID + '.jsonl'),
                                   ('completion.json', 'run_id', '00000000-0000-0000-0000-000000000001'),
                                   ('qualified.json', 'qualification_method', 'other'),
                                   ('replay.json', 'fills', 1), ('replay.json', 'fills', False),
                                   ('replay.json', 'events_observed', True)]:
            path = self.root / name
            original = path.read_bytes()
            with self.subTest(name=name, field=field, value=value):
                digest = self.replace_artifact(name, lambda obj: obj.update({field: value}))
                with self.assertRaises((ValueError, acquisition.AcquisitionError)):
                    review.verify(self.root, digest)
                path.write_bytes(original)
                self.selection['sha256'][name] = hashlib.sha256(original).hexdigest()
        self.selection['event_count'] = 2
        with self.assertRaises(ValueError):
            review.verify(self.root, self.select())

    def test_unsafe_leaf_types_and_directory_symlink(self):
        path = self.root / 'instrument.json'
        alias = path.with_name('alias')
        os.link(path, alias)
        with self.assertRaises(ValueError):
            review.verify(self.root, self.original_digest)
        alias.unlink()
        path.rename(alias)
        path.symlink_to(alias)
        with self.assertRaises(OSError):
            review.verify(self.root, self.original_digest)
        path.unlink()
        os.mkfifo(path)
        with self.assertRaises(ValueError):
            review.verify(self.root, self.original_digest)
        path.unlink()
        alias.rename(path)
        receipts = self.root / 'receipts'
        receipts.rename(self.root / 'saved')
        receipts.symlink_to(self.root / 'saved', target_is_directory=True)
        with self.assertRaises(OSError):
            review.verify(self.root, self.original_digest)

    def test_strict_json_and_size_bounds(self):
        for raw in (b'{"schema_version":1,"schema_version":1}', b'\xff', b'', b' '*(review.MAX_SELECTION+1)):
            self.marker.write_bytes(raw)
            with self.subTest(raw=raw[:30]), self.assertRaises((ValueError, acquisition.AcquisitionError)):
                review.verify(self.root, hashlib.sha256(raw).hexdigest())
        self.marker.write_bytes((self.capture / 'selection.json').read_bytes())
        with patch.object(review, 'MAX_ARTIFACT_BYTES', 1), self.assertRaises(ValueError):
            review.verify(self.root, self.original_digest)

    def test_late_same_byte_leaf_replacement_refused(self):
        original = review.validate_replay
        path = self.root / 'instrument.json'
        def replace(*args):
            original(*args)
            raw = path.read_bytes()
            path.rename(self.root / 'old-instrument')
            path.write_bytes(raw)
        with patch.object(review, 'validate_replay', side_effect=replace), self.assertRaises(ValueError):
            review.verify(self.root, self.original_digest)

    def test_late_receipt_directory_replacement_refused(self):
        original = review.validate_replay
        receipts = self.root / 'receipts'
        def replace(*args):
            original(*args)
            receipts.rename(self.root / 'old-receipts')
            shutil.copytree(self.root / 'old-receipts', receipts)
        with patch.object(review, 'validate_replay', side_effect=replace), self.assertRaises(ValueError):
            review.verify(self.root, self.original_digest)

    def test_late_root_replacement_refused(self):
        original = review.validate_replay
        def replace(*args):
            original(*args)
            saved = self.root.with_name('old-root')
            self.root.rename(saved)
            shutil.copytree(saved, self.root)
        with patch.object(review, 'validate_replay', side_effect=replace), self.assertRaises(ValueError):
            review.verify(self.root, self.original_digest)

    def test_cli_refuses_without_echoing_private_paths(self):
        command = [sys.executable, str(Path(review.__file__)), str(self.root), '--sha256']
        result = subprocess.run(command + [self.original_digest], capture_output=True, check=True, timeout=5)
        self.assertTrue(json.loads(result.stdout)['artifact_bytes_verified'])
        result = subprocess.run(command + ['0'*64], capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b'')
        self.assertNotIn(str(self.root).encode(), result.stderr)


class PublicationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def test_exclusive_marker_preserves_existing_output(self):
        marker = self.root / 'selection.json'
        marker.write_bytes(b'old')
        with self.assertRaises(FileExistsError):
            acquisition.publish_selection(self.root, {'sample': 1})
        self.assertEqual(marker.read_bytes(), b'old')
        self.assertTrue((self.root / '.selection.tmp').is_file())

    def test_marker_sync_failure_preserves_ambiguous_output(self):
        sync = os.fsync
        def fail(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError('sync failure')
            sync(fd)
        with patch.object(acquisition.os, 'fsync', side_effect=fail), self.assertRaises(OSError):
            acquisition.publish_selection(self.root, {'sample': 1})
        marker = self.root / 'selection.json'
        self.assertEqual(json.loads(marker.read_bytes()), {'sample': 1})
        self.assertEqual(stat.S_IMODE(marker.stat().st_mode), 0o600)

    def test_source_read_rejects_hardlink_fifo_and_parent_symlink(self):
        path = self.root / 'source'
        path.write_bytes(b'fixture')
        alias = self.root / 'alias'
        os.link(path, alias)
        with self.assertRaises(ValueError):
            acquisition.read_bytes(path, 100)
        alias.unlink()
        os.mkfifo(alias)
        with self.assertRaises(ValueError):
            acquisition.read_bytes(alias, 100)
        store = self.root / 'store'
        store.mkdir()
        path.rename(store / path.name)
        linked = self.root / 'linked'
        linked.symlink_to(store, target_is_directory=True)
        with self.assertRaises(OSError):
            acquisition.read_bytes(linked / path.name, 100)


if __name__ == '__main__':
    unittest.main()
