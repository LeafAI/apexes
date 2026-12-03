import copy
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import prepare_monitoring_dashboard as dashboard


class ProvisionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.source = dashboard.read_source(dashboard.SOURCE)

    def test_retains_queries_and_rewrites_datasource(self):
        result = json.loads(dashboard.prepare(self.source))
        self.assertNotIn('__inputs', result)
        self.assertEqual(result['uid'], self.source['uid'])
        for old, new in zip(self.source['panels'], result['panels'], strict=True):
            self.assertEqual(old['targets'], new['targets'])
            self.assertEqual(new['datasource']['uid'], dashboard.DATASOURCE_UID)
        self.assertEqual(dashboard.prepare(self.source), dashboard.prepare(self.source))

    def test_rejects_ambiguous_or_invalid_source(self):
        path = self.root / 'source.json'
        for raw in (b'{"a":1,"a":2}', b'{"a":NaN}', b'{"a":1e999}', b'\xff', b'', b' ' * (dashboard.MAX_SOURCE + 1)):
            path.write_bytes(raw)
            with self.subTest(raw=raw[:20]), self.assertRaises(ValueError):
                dashboard.read_source(path)
        path.write_text('{}')
        alias = self.root / 'alias'
        os.link(path, alias)
        with self.assertRaises(ValueError):
            dashboard.read_source(path)
        alias.unlink()
        alias.symlink_to(path)
        with self.assertRaises(OSError):
            dashboard.read_source(alias)
        alias.unlink()
        os.mkfifo(alias)
        with self.assertRaises(ValueError):
            dashboard.read_source(alias)

    def test_source_parent_replacement_refused(self):
        store = self.root / 'store'
        store.mkdir()
        path = store / 'source.json'
        path.write_text('{}')
        original = dashboard.read_regular
        def replaced(fd, limit, consume):
            original(fd, limit, consume)
            store.rename(self.root / 'old')
            store.mkdir()
            path.write_text('{}')
        with patch.object(dashboard, 'read_regular', side_effect=replaced), self.assertRaises(ValueError):
            dashboard.read_source(path)

    def test_rejects_invalid_contract(self):
        for mutation in (
            lambda x: x.update(uid='other'),
            lambda x: x['__inputs'][0].update(pluginId='other'),
            lambda x: x['panels'][1].update(id=x['panels'][0]['id']),
            lambda x: x['panels'][0].update(datasource={'uid': 'other'}),
            lambda x: x['panels'][0]['targets'][0].update(datasource={'uid': 'other'}),
            lambda x: x['panels'][0]['targets'][0].update(expr=''),
            lambda x: x.update(title='prefix ${DS_PROMETHEUS}'),
        ):
            source = copy.deepcopy(self.source)
            mutation(source)
            with self.assertRaises(ValueError):
                dashboard.prepare(source)

    def test_publication_exclusive_and_complete(self):
        path = self.root / 'output.json'
        data = dashboard.prepare(self.source)
        dashboard.publish(path, data)
        self.assertEqual(path.read_bytes(), data)
        self.assertEqual(path.stat().st_mode & 0o777, 0o644)
        with self.assertRaises(FileExistsError):
            dashboard.publish(path, b'other')
        self.assertEqual(path.read_bytes(), data)
        alias = self.root / 'alias'
        alias.symlink_to(path)
        with self.assertRaises(FileExistsError):
            dashboard.publish(alias, b'other')
        self.assertTrue(alias.is_symlink())
        self.assertEqual(set(self.root.iterdir()), {path, alias})

    def test_output_parent_symlink_refused(self):
        store = self.root / 'store'
        store.mkdir()
        alias = self.root / 'alias'
        alias.symlink_to(store, target_is_directory=True)
        with self.assertRaises(OSError):
            dashboard.publish(alias / 'output.json', b'fixture')
        self.assertEqual(list(store.iterdir()), [])

    def test_directory_sync_failure_retains_published_bytes(self):
        import stat
        path = self.root / 'output.json'
        original = os.fsync
        def failed(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError('directory sync failed')
            original(fd)
        with patch.object(dashboard.os, 'fsync', side_effect=failed), self.assertRaises(OSError):
            dashboard.publish(path, b'fixture')
        self.assertEqual(path.read_bytes(), b'fixture')
        self.assertEqual(list(self.root.iterdir()), [path])
        with self.assertRaises(FileExistsError):
            dashboard.publish(path, b'replacement')

    def test_output_replacement_during_sync_refused(self):
        import stat
        path = self.root / 'output.json'
        original = os.fsync
        def replaced(fd):
            original(fd)
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                path.rename(self.root / 'old')
                path.write_bytes(b'fixture')
        with patch.object(dashboard.os, 'fsync', side_effect=replaced), self.assertRaises(ValueError):
            dashboard.publish(path, b'fixture')
        self.assertEqual(path.read_bytes(), b'fixture')
        self.assertEqual((self.root / 'old').read_bytes(), b'fixture')

    def test_output_parent_replacement_refused(self):
        store = self.root / 'store'
        store.mkdir()
        path = store / 'output.json'
        original = os.link
        def replaced(*args, **kwargs):
            original(*args, **kwargs)
            store.rename(self.root / 'old')
            store.mkdir()
        with patch.object(dashboard.os, 'link', side_effect=replaced), self.assertRaises(ValueError):
            dashboard.publish(path, b'fixture')
        self.assertFalse(path.exists())
        self.assertEqual((self.root / 'old' / path.name).read_bytes(), b'fixture')

    def test_failed_sync_leaves_no_published_file(self):
        with patch.object(dashboard.os, 'fsync', side_effect=OSError('test failure')):
            with self.assertRaises(OSError):
                dashboard.publish(self.root / 'output.json', b'fixture')
        self.assertEqual(list(self.root.iterdir()), [])


if __name__ == '__main__':
    unittest.main()
