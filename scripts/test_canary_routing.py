import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import canary_routing as routing
from canary_release import Journal, canonical, cohort, identity


class RoutingTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = self.root / 'policy.db'
        self.a = dict(commit='a'*40, artifact_sha256='a'*64, config_sha256='b'*64)
        self.b = dict(commit='b'*40, artifact_sha256='c'*64, config_sha256='d'*64)
        self.journal = Journal(self.db, self.a)
        self.path = self.root / 'manifest.json'

    def manifest(self):
        state = self.journal.read()
        return dict(schema_version=1, generation=state['generation'],
                    policy_state_sha256=routing.digest(canonical(state).encode()),
                    shadow_only=True, workloads=[f'fixture-{i}' for i in range(200)])

    def route(self, manifest=None):
        raw = canonical(self.manifest() if manifest is None else manifest).encode()
        self.path.write_bytes(raw)
        return routing.route(self.db, self.a, self.path, routing.digest(raw))

    def stage(self):
        self.journal.apply('stage', dict(kind='stage', generation=0, actor='operator',
                                        release=self.b, basis_points=1000), 100)

    def test_stable_and_deterministic_candidate_selection(self):
        result = self.route()
        self.assertEqual(result['stable_count'], 200)
        self.assertEqual(result['candidate_count'], 0)
        self.stage()
        manifest = self.manifest()
        result = self.route(manifest)
        self.assertGreater(result['candidate_count'], 0)
        self.assertEqual(result['candidate_count'] + result['stable_count'], 200)
        for item in result['assignments']:
            selected = cohort(self.b, item['workload_id'], 1000)
            self.assertEqual(item['release_id'], identity(self.b if selected else self.a))
        self.assertEqual(result, self.route(manifest))
        manifest['workloads'].reverse()
        self.assertEqual(result['assignments_sha256'], self.route(manifest)['assignments_sha256'])
        self.assertFalse(result['execution_authorized'])
        self.assertFalse(result['deployment_authorized'])

    def test_stale_manifest_and_rollback(self):
        old = self.manifest()
        self.stage()
        with self.assertRaises(ValueError):
            self.route(old)
        staged = self.manifest()
        self.journal.apply('abort', dict(kind='rollback', generation=1, actor='operator',
                           reviewer='reviewer', target=self.a), 101)
        with self.assertRaises(ValueError):
            self.route(staged)
        self.assertEqual(self.route()['candidate_count'], 0)

    def test_invalid_workload_and_binding(self):
        original = self.manifest()
        for key, value in [('generation', True), ('generation', 1), ('policy_state_sha256', '0'*64),
                           ('shadow_only', False), ('workloads', []), ('workloads', ['a','a']),
                           ('workloads', ['bad id']), ('schema_version', True)]:
            with self.subTest(key=key):
                changed = copy.deepcopy(original)
                changed[key] = value
                with self.assertRaises(ValueError):
                    self.route(changed)
        with patch.object(routing, 'MAX_WORKLOADS', 1), self.assertRaises(ValueError):
            self.route(original)

    def test_readonly_and_observed_head_change(self):
        before = self.db.read_bytes()
        self.route()
        self.assertEqual(self.db.read_bytes(), before)
        original = routing.assign
        def changed(state, manifest):
            result = original(state, manifest)
            self.stage()
            return result
        with patch.object(routing, 'assign', side_effect=changed), self.assertRaises(ValueError):
            self.route()

    def test_observed_manifest_replacement_or_mutation_refused(self):
        original = routing.assign
        for replace in (False, True):
            def changed(state, manifest):
                result = original(state, manifest)
                raw = self.path.read_bytes()
                if replace:
                    self.path.rename(self.root / 'old-manifest')
                    self.path.write_bytes(raw)
                else:
                    self.path.write_bytes(raw + b' ')
                return result
            with self.subTest(replace=replace), patch.object(routing, 'assign', side_effect=changed):
                with self.assertRaises(ValueError):
                    self.route()
        self.assertEqual(self.route()['stable_count'], 200)

    def test_observed_manifest_parent_replacement_refused(self):
        parent = self.root / 'inputs'
        parent.mkdir()
        self.path = parent / 'manifest.json'
        original = routing.assign
        def changed(state, manifest):
            result = original(state, manifest)
            raw = self.path.read_bytes()
            parent.rename(self.root / 'old-inputs')
            parent.mkdir()
            self.path.write_bytes(raw)
            return result
        with patch.object(routing, 'assign', side_effect=changed), self.assertRaises(ValueError):
            self.route()

    def test_manifest_unsafe_leaves_and_encoding(self):
        raw = canonical(self.manifest()).encode()
        self.path.write_bytes(raw)
        alias = self.root / 'alias'
        os.link(self.path, alias)
        with self.assertRaises(ValueError):
            routing.read_manifest(self.path, routing.digest(raw))
        alias.unlink()
        alias.symlink_to(self.path)
        with self.assertRaises(OSError):
            routing.read_manifest(alias, routing.digest(raw))
        alias.unlink()
        os.mkfifo(alias)
        with self.assertRaises(ValueError):
            routing.read_manifest(alias, routing.digest(raw))
        for invalid in (raw.decode().encode('utf-16'), b'{"generation":NaN}',
                        b'{"generation":1.0}', b'{"generation":1e999}', b'\xff'):
            self.path.write_bytes(invalid)
            with self.assertRaises(ValueError):
                routing.read_manifest(self.path, routing.digest(invalid))

    def test_cli_digest_and_duplicate_json_refusal(self):
        genesis = self.root / 'genesis.json'
        genesis.write_text(json.dumps(self.a))
        expected = self.route()['manifest_sha256']
        command = [sys.executable, str(Path(routing.__file__)), '--database', str(self.db),
                   '--genesis-release', str(genesis), '--manifest', str(self.path),
                   '--manifest-sha256', expected]
        result = subprocess.run(command, capture_output=True, check=True, timeout=5)
        self.assertFalse(json.loads(result.stdout)['execution_authorized'])
        self.path.write_bytes(b'{"schema_version":1,"schema_version":1}')
        result = subprocess.run(command, capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b'')
        command[-1] = routing.digest(self.path.read_bytes())
        result = subprocess.run(command, capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertNotIn(str(self.root).encode(), result.stderr)


if __name__ == '__main__':
    unittest.main()
