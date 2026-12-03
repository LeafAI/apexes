"""Synthetic raw observation and offline review tests; no external requests."""
import base64
import hashlib
import json
import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest.mock import patch

import eastmoney_observation_receipt as evidence
import probe_eastmoney_quotes as probe
from test_probe_eastmoney_quotes import body


class ReceiptTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.path = self.root / 'candidate.json'
        self.records = []
        for index, scope in enumerate(probe.SCOPES):
            for sample in range(2):
                offset = index * 2 + sample
                self.records.append(evidence.record(scope, sample, body(scope, stamp=1000+offset),
                                                    1001+6*offset, 6*offset, 6*offset+1))

    def encoded(self):
        return evidence.encode(2, self.records)

    def review(self, selected):
        return evidence.verify(self.path, selected, 2)

    def write(self, raw):
        self.path.write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def test_complete_exact_bytes_and_no_live_authorization(self):
        raw = self.encoded()
        selected = evidence.retain(self.path, raw)
        self.assertEqual(selected, hashlib.sha256(raw).hexdigest())
        self.assertEqual(stat.S_IMODE(self.path.stat().st_mode), 0o600)
        with patch.object(probe, 'fetch') as fetch, patch.object(probe, 'run') as run:
            result = self.review(selected)
            self.assertEqual(result, self.review(selected))
            fetch.assert_not_called()
            run.assert_not_called()
        self.assertTrue(result['original_body_bytes_verified'])
        self.assertTrue(result['recorded_observation_contract_verified'])
        for key in ('live_source_authenticated', 'market_event_qualified', 'reconnect_qualified', 'deployment_authorized'):
            self.assertIs(result[key], False)
        for item in json.loads(raw)['observations']:
            original = base64.b64decode(item['body_base64'])
            self.assertEqual(hashlib.sha256(original).hexdigest(), item['body_sha256'])
        with self.assertRaises(FileExistsError):
            evidence.retain(self.path, b'replacement')
        self.assertEqual(self.path.read_bytes(), raw)

    def test_exact_envelope_and_selected_policy(self):
        receipt = json.loads(self.encoded())
        for field, value in [('schema_version', True), ('kind', 'other'), ('endpoint', 'http://other'),
                             ('requested_fields', 'f43'), ('samples_per_scope', 2.0), ('min_interval_seconds', 4),
                             ('max_source_age_seconds', 61), ('market_event_qualified', True),
                             ('reconnect_qualified', 0), ('extra', True)]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                evidence.validate(dict(receipt, **{field: value}), 2)
        for field in receipt:
            changed = dict(receipt)
            del changed[field]
            with self.subTest(missing=field), self.assertRaises(ValueError):
                evidence.validate(changed, 2)
        for items in ([], self.records[:-1], self.records[::-1], [self.records[0]]*4):
            with self.assertRaises(ValueError):
                evidence.encode(2, items)
        with self.assertRaises(ValueError):
            evidence.validate(receipt, 3)

    def test_original_body_and_record_fields(self):
        for field, value in [('sample', True), ('scope', 'other'), ('body_base64', '????'),
                             ('body_base64', 'A'* (evidence.MAX_ENCODED_BODY+1)), ('body_sha256', '0'*64),
                             ('started_monotonic_seconds', -1), ('ended_monotonic_seconds', False),
                             ('received_unix_seconds', float('nan')), ('received_unix_seconds', float('inf')),
                             ('extra', 1)]:
            changed = [dict(self.records[0], **{field: value}), *self.records[1:]]
            with self.subTest(field=field), self.assertRaises(ValueError):
                evidence.encode(2, changed)
        for invalid in (b'', b'x'*(probe.MAX_BODY+1)):
            with self.assertRaises(ValueError):
                evidence.record(probe.SCOPES[0], 0, invalid, 1001, 0, 1)

    def test_cadence_and_clock_refusal_across_scope_boundary(self):
        for index, field, value in [(1, 'started_monotonic_seconds', 5.99),
                                    (2, 'started_monotonic_seconds', 11.99),
                                    (1, 'ended_monotonic_seconds', 5),
                                    (2, 'received_unix_seconds', 1000)]:
            changed = [dict(x) for x in self.records]
            changed[index][field] = value
            with self.subTest(index=index, field=field), self.assertRaises(ValueError):
                evidence.encode(2, changed)

    def test_recomputed_body_hash_does_not_bypass_source_contract(self):
        scope = probe.SCOPES[0]
        for invalid in (body(scope, stamp=999), body(scope, stamp=1000), body(scope, stamp=1000, f19=9),
                        body(scope, stamp=900), body(scope, stamp=1020), body(scope, stamp=1001, f57='000001'),
                        body(scope, stamp=1001, f59=True), b'{"rc":0,"rc":0}', b'\xff'):
            changed = [self.records[0], evidence.record(scope, 1, invalid, 1007, 6, 7), *self.records[2:]]
            with self.subTest(invalid=invalid[:40]), self.assertRaises(ValueError):
                evidence.encode(2, changed)

    def test_strict_digest_canonical_json_and_capacity(self):
        raw = self.encoded()
        selected = self.write(raw)
        for digest in ('0'*64, selected.upper(), '', None):
            with self.assertRaises(ValueError):
                self.review(digest)
        for malformed in (raw+b' ', raw.replace(b'"schema_version":1', b'"schema_version":1,"schema_version":1'),
                          raw.replace(b'"schema_version":1', b'"schema_version":1.0'), b'\xff', b'',
                          b' '*(evidence.MAX_RECEIPT+1)):
            with self.subTest(malformed=malformed[:30]), self.assertRaises(ValueError):
                self.review(self.write(malformed))

    def test_path_refusals(self):
        selected = evidence.retain(self.path, self.encoded())
        alias = self.root / 'alias'
        os.link(self.path, alias)
        with self.assertRaises(ValueError):
            self.review(selected)
        alias.unlink()
        alias.symlink_to(self.path)
        with self.assertRaises(OSError):
            evidence.verify(alias, selected, 2)
        alias.unlink()
        os.mkfifo(alias)
        with self.assertRaises(ValueError):
            evidence.verify(alias, selected, 2)
        store = self.root / 'store'
        store.mkdir()
        linked = self.root / 'linked'
        linked.symlink_to(store, target_is_directory=True)
        with self.assertRaises(OSError):
            evidence.retain(linked / 'receipt', self.encoded())
        self.assertFalse((store / 'receipt').exists())

    def test_observed_same_byte_replacement_refused(self):
        raw = self.encoded()
        selected = self.write(raw)
        original = evidence.validate
        def replace(*args):
            result = original(*args)
            self.path.rename(self.root / 'old')
            self.path.write_bytes(raw)
            return result
        with patch.object(evidence, 'validate', side_effect=replace), self.assertRaises(ValueError):
            self.review(selected)

    def test_directory_sync_failure_preserves_ambiguous_receipt(self):
        raw = self.encoded()
        sync = os.fsync
        def fail(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError('fixture sync failure')
            sync(fd)
        with patch.object(evidence.os, 'fsync', side_effect=fail), self.assertRaises(OSError):
            evidence.retain(self.path, raw)
        self.assertEqual(self.path.read_bytes(), raw)
        with self.assertRaises(FileExistsError):
            evidence.retain(self.path, raw)

    def test_live_probe_callback_retains_original_only_for_accepted_observations(self):
        items = []
        ticks = iter([0,1,6,7,12,13,18,19])
        walls = iter([1001,1007,1013,1019])
        responses = iter([base64.b64decode(r['body_base64']) for r in self.records])
        self.assertTrue(probe.run(2, lambda _: next(responses), lambda _: None, lambda: next(walls),
                                  lambda: next(ticks), lambda _: None,
                                  observation=lambda *args: items.append(evidence.record(*args))))
        self.assertEqual(items, self.records)
        self.assertEqual(evidence.encode(2, items), self.encoded())

    def test_cli_offline_and_failed_live_run_never_publish(self):
        selected = self.write(self.encoded())
        with patch('sys.argv', ['probe', '--samples', '2', '--read-receipt', str(self.path), '--sha256', selected]), \
             patch.object(probe, 'run') as run, patch.object(probe, 'emit') as output:
            probe.main()
            run.assert_not_called()
            self.assertTrue(output.call_args.args[0]['original_body_bytes_verified'])
        new = self.root / 'new.json'
        with patch('sys.argv', ['probe', '--samples', '2', '--receipt', str(new)]), \
             patch.object(probe, 'run', return_value=False), self.assertRaises(SystemExit) as error:
            probe.main()
        self.assertEqual(error.exception.code, 1)
        self.assertFalse(new.exists())


if __name__ == '__main__':
    unittest.main()
