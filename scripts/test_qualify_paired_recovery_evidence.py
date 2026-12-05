import copy
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import qualify_paired_recovery_evidence as gate


class EvidenceTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.p, self.c = root / 'pg.json', root / 'ch.json'
        self.pg = dict(kind='synthetic_postgres_recovery', postgres='postgres (PostgreSQL) 17.5',
                       ddl_sha256=gate.digest((gate.pg.catalog_fixture()[0] + gate.pg.execution.schema()).encode()),
                       backup_sha256='a'*64, rows=gate.pg.ROW_COUNTS.copy(),
                       deployment_recovery_qualified=False, **dict.fromkeys(gate.PG_FLAGS, True))
        self.ch = dict(kind='synthetic_clickhouse_native_recovery', clickhouse='25.12.1.1',
                       local_image_id='sha256:'+'b'*64, archive_bytes=100, archive_sha256='c'*64,
                       ddl_sha256=gate.digest('\n'.join(gate.ch.schema().values()).encode()),
                       rows=gate.ch.COUNTS.copy(), rowbinary_sha256=dict.fromkeys(gate.ch.COUNTS, 'd'*64),
                       deployment_recovery_qualified=False, **dict.fromkeys(gate.CH_FLAGS, True))
        self.write()

    def write(self):
        self.p.write_text(json.dumps(self.pg))
        self.c.write_text(json.dumps(self.ch))

    def combine(self):
        return gate.combine(self.p, self.c, '123', 'e'*40)

    def test_deterministic_binding_and_no_production_claim(self):
        result = self.combine()
        self.assertEqual(result, self.combine())
        self.assertEqual(result['postgres_receipt_sha256'], gate.digest(self.p.read_bytes()))
        self.assertEqual(result['clickhouse_receipt_sha256'], gate.digest(self.c.read_bytes()))
        for flag in ('application_consistent_paired_restore_qualified',
                     'deployment_recovery_qualified', 'retention_authorized'):
            self.assertIs(result[flag], False)
        self.c.write_text(self.c.read_text()+'\n')
        self.assertNotEqual(result['clickhouse_receipt_sha256'], self.combine()['clickhouse_receipt_sha256'])

    def test_postgres_refusals(self):
        for key, value in [('exact_rows_restored', 1), ('orphan_config_refused', False),
                           ('ddl_sha256', 'f'*64), ('backup_sha256', 'bad'),
                           ('rows', {}), ('deployment_recovery_qualified', True),
                           ('oms_migration_ledger_verified', False),
                           ('ems_migration_ledger_verified', False),
                           ('duplicate_oms_migration_version_refused', False),
                           ('invalid_oms_migration_checksum_refused', False),
                           ('invalid_oms_migration_version_refused', False), ('extra', True)]:
            with self.subTest(key=key):
                bad = dict(self.pg, **{key: value})
                with self.assertRaises(ValueError):
                    gate.validate_postgres(bad)

    def test_clickhouse_refusals(self):
        for key, value in [('archive_bytes', True), ('archive_bytes', gate.MAX_ARCHIVE+1),
                           ('local_image_id', 'latest'), ('clickhouse', '25.11.1.1'),
                           ('rowbinary_sha256', {}), ('archive_transfer_verified', False)]:
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                gate.validate_clickhouse(dict(self.ch, **{key: value}))
        bad = copy.deepcopy(self.ch)
        bad['rows'][next(iter(bad['rows']))] = True
        with self.assertRaises(ValueError):
            gate.validate_clickhouse(bad)

    def test_missing_duplicate_and_oversized_files(self):
        self.p.unlink()
        with self.assertRaises(OSError):
            self.combine()
        self.p.write_text('{"a": 1, "a": 2}')
        with self.assertRaises(ValueError):
            self.combine()
        self.p.write_bytes(b'x'*(gate.MAX_RECEIPT+1))
        with self.assertRaises(ValueError):
            self.combine()

    def test_unsafe_receipt_leaf_and_json_numbers(self):
        original = self.p.read_bytes()
        alias = self.p.with_name('alias')
        os.link(self.p, alias)
        with self.assertRaises(ValueError):
            self.combine()
        alias.unlink()
        self.p.unlink()
        os.mkfifo(self.p)
        with self.assertRaises(ValueError):
            self.combine()
        self.p.unlink()
        self.p.mkdir()
        with self.assertRaises(ValueError):
            self.combine()
        self.p.rmdir()
        for raw in (b'{"a":NaN}', b'{"a":Infinity}', b'{"a":1.0}', b'\xff'):
            self.p.write_bytes(raw)
            with self.assertRaises(ValueError):
                self.combine()
        self.p.write_bytes(original)
        self.assertTrue(self.combine()['independent_receipts_validated'])

    def test_observed_receipt_replacement_refused(self):
        original = gate.read_regular
        def replace(fd, limit, consume):
            original(fd, limit, consume)
            self.p.rename(self.p.with_name('old.json'))
            self.p.write_bytes(self.p.with_name('old.json').read_bytes())
        with patch.object(gate, 'read_regular', side_effect=replace), self.assertRaises(ValueError):
            self.combine()

    def test_observed_parent_replacement_refused(self):
        root = self.p.parent
        store = root / 'receipts'
        store.mkdir()
        self.p.rename(store / self.p.name)
        path = store / self.p.name
        original = gate.read_regular
        def replace(fd, limit, consume):
            original(fd, limit, consume)
            store.rename(root / 'old')
            store.mkdir()
        with patch.object(gate, 'read_regular', side_effect=replace), self.assertRaises(ValueError):
            gate.read_receipt(path)

    def test_observed_mutation_during_second_receipt_validation(self):
        original = gate.validate_clickhouse
        def changed(receipt):
            original(receipt)
            self.p.write_bytes(self.p.read_bytes() + b' ')
        with patch.object(gate, 'validate_clickhouse', side_effect=changed), self.assertRaises(ValueError):
            self.combine()

    def test_same_receipt_path_refused_before_read(self):
        with patch.object(gate, 'read_regular') as reader, self.assertRaises(ValueError):
            gate.combine(self.p, self.p, '123', 'e'*40)
        reader.assert_not_called()

    def test_late_same_bytes_replacement_refused(self):
        original = gate.validate_clickhouse
        def replaced(receipt):
            original(receipt)
            self.p.rename(self.p.with_name('old-pg.json'))
            self.p.write_bytes(self.p.with_name('old-pg.json').read_bytes())
        with patch.object(gate, 'validate_clickhouse', side_effect=replaced), self.assertRaises(ValueError):
            self.combine()

    def test_late_second_receipt_mutation_refused(self):
        original = gate.validate_clickhouse
        def changed(receipt):
            original(receipt)
            self.c.write_bytes(self.c.read_bytes() + b' ')
        with patch.object(gate, 'validate_clickhouse', side_effect=changed), self.assertRaises(ValueError):
            self.combine()

    def test_distinct_parent_replacement_during_combination_refused(self):
        root = self.p.parent
        store = root / 'postgres'
        store.mkdir()
        self.p.rename(store / self.p.name)
        self.p = store / self.p.name
        original = gate.validate_clickhouse
        def replaced(receipt):
            original(receipt)
            raw = self.p.read_bytes()
            store.rename(root / 'old-postgres')
            store.mkdir()
            self.p.write_bytes(raw)
        with patch.object(gate, 'validate_clickhouse', side_effect=replaced), self.assertRaises(ValueError):
            self.combine()

    def test_pinned_descriptors_closed_on_success_and_validation_failure(self):
        original = os.open
        opened = []
        def tracked(*args, **kwargs):
            fd = original(*args, **kwargs)
            opened.append(fd)
            return fd
        for valid in (True, False):
            opened.clear()
            if not valid:
                self.ch['archive_transfer_verified'] = False
                self.write()
            with patch.object(gate.os, 'open', side_effect=tracked):
                if valid:
                    self.assertTrue(self.combine()['independent_receipts_validated'])
                else:
                    with self.assertRaises(ValueError):
                        self.combine()
            self.assertEqual(len(opened), 4)
            for fd in opened:
                with self.assertRaises(OSError):
                    os.fstat(fd)

    def test_symlink_and_wrong_ci_identity(self):
        for run, sha in [('0', 'e'*40), ('123', 'HEAD')]:
            with self.assertRaises(ValueError):
                gate.combine(self.p, self.c, run, sha)
        self.p.unlink()
        self.p.symlink_to(self.c)
        with self.assertRaises(OSError):
            self.combine()


if __name__ == '__main__':
    unittest.main()
