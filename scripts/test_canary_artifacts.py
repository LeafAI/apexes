import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import canary_artifacts as gate
from canary_release import Journal, canonical, identity


class ArtifactTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.store = self.root / 'releases'
        self.store.mkdir()
        self.database = self.root / 'policy.db'
        self.a = self.fixture('a')
        self.b = self.fixture('b')
        self.journal = Journal(self.database, self.a)

    def fixture(self, label):
        artifact = ('binary-' + label).encode()
        config = ('config-' + label).encode()
        value = dict(commit=label * 40,
                     artifact_sha256=hashlib.sha256(artifact).hexdigest(),
                     config_sha256=hashlib.sha256(config).hexdigest())
        directory = self.store / identity(value)
        directory.mkdir()
        (directory / 'artifact').write_bytes(artifact)
        (directory / 'config').write_bytes(config)
        return value

    def state_digest(self):
        return hashlib.sha256(canonical(self.journal.read()).encode()).hexdigest()

    def verify(self):
        return gate.verify_snapshot(self.database, self.a, self.store, self.state_digest())

    def stage(self):
        self.journal.apply('stage', dict(kind='stage', generation=0, actor='operator',
                                        release=self.b, basis_points=500), 100)

    def promote(self):
        self.journal.apply('promote', dict(kind='promote', generation=1, actor='operator',
            reviewer='reviewer', health=dict(release_id=identity(self.b), generation=1,
            start=100, end=140, samples=100, errors=0, p99_ms=100,
            feed_fresh=True, reconciled=True, shadow_only=True)), 141)

    def test_single_release_root_verification_pins_root_parent_and_leaves(self):
        result = gate.verify_release_root(self.store, self.a)
        self.assertEqual(result["release_id"], identity(self.a))
        self.assertEqual(result["artifact"]["sha256"], self.a["artifact_sha256"])
        self.assertEqual(result["config"]["sha256"], self.a["config_sha256"])

        alias = self.root / "release-root-alias"
        alias.symlink_to(self.store, target_is_directory=True)
        with self.assertRaises(OSError):
            gate.verify_release_root(alias, self.a)
        parent_alias = self.root / "release-parent-alias"
        parent_alias.symlink_to(self.store.parent, target_is_directory=True)
        with self.assertRaises(OSError):
            gate.verify_release_root(parent_alias / self.store.name, self.a)

    def test_single_release_root_verification_refuses_root_replacement(self):
        original = gate.verify_release

        def replace_root(fd, value, observed=None):
            result = original(fd, value, observed)
            self.store.rename(self.root / "moved-store")
            self.store.mkdir()
            return result

        with patch.object(gate, "verify_release", side_effect=replace_root), \
                self.assertRaises(ValueError):
            gate.verify_release_root(self.store, self.a)

    def test_single_release_root_verification_refuses_parent_replacement(self):
        original = gate.verify_release
        moved = self.root.parent / (self.root.name + "-moved")
        self.addCleanup(shutil.rmtree, moved, ignore_errors=True)

        def replace_parent(fd, value, observed=None):
            result = original(fd, value, observed)
            self.root.rename(moved)
            self.root.mkdir()
            (self.root / self.store.name).mkdir()
            return result

        with patch.object(gate, "verify_release", side_effect=replace_parent), \
                self.assertRaises(ValueError):
            gate.verify_release_root(self.store, self.a)

    def test_single_release_root_verification_rejects_changed_artifact_and_config_bytes(self):
        artifact = self.store / identity(self.a) / "artifact"
        original_artifact = artifact.read_bytes()
        artifact.write_bytes(original_artifact + b"tamper")
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            gate.verify_release_root(self.store, self.a)
        artifact.write_bytes(original_artifact)
        config = self.store / identity(self.a) / "config"
        original_config = config.read_bytes()
        config.write_bytes(original_config + b"tamper")
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            gate.verify_release_root(self.store, self.a)
        config.write_bytes(original_config)
        self.assertEqual(gate.verify_release_root(self.store, self.a)["release_id"],
                         identity(self.a))

    def test_single_release_root_verification_refuses_hardlinked_leaves(self):
        artifact = self.store / identity(self.a) / "artifact"
        alias = self.root / "artifact-alias"
        os.link(artifact, alias)
        with self.assertRaises(ValueError):
            gate.verify_release_root(self.store, self.a)

    def test_all_roles_across_promotion_and_rollback(self):
        self.assertEqual(self.verify()['selections']['stable']['release_id'], identity(self.a))
        self.stage()
        result = self.verify()
        self.assertEqual(result['selections']['candidate']['release_id'], identity(self.b))
        self.assertIsNone(result['selections']['previous'])
        self.promote()
        result = self.verify()
        self.assertEqual(result['selections']['previous']['release_id'], identity(self.a))
        self.assertEqual(result['selections']['stable']['release_id'], identity(self.b))
        self.assertFalse(result['deployment_authorized'])
        self.assertEqual(result, self.verify())
        self.journal.apply('rollback', dict(kind='rollback', generation=2, actor='operator',
                           reviewer='reviewer', target=self.a), 142)
        self.assertEqual(self.verify()['selections']['stable']['release_id'], identity(self.a))
        self.assertIsNone(self.verify()['selections']['previous'])

    def test_previous_artifact_required_and_wrong_config_refused(self):
        self.stage()
        self.promote()
        path = self.store / identity(self.a) / 'config'
        path.write_bytes(b'tampered')
        with self.assertRaises(ValueError):
            self.verify()
        path.unlink()
        with self.assertRaises(OSError):
            self.verify()
        self.assertEqual(self.journal.read()['generation'], 2)

    def test_symlink_empty_and_bounded_file_refusal(self):
        path = self.store / identity(self.a) / 'artifact'
        path.unlink()
        path.symlink_to(self.store / identity(self.b) / 'artifact')
        with self.assertRaises(OSError):
            self.verify()
        path.unlink()
        path.touch()
        with self.assertRaises(ValueError):
            self.verify()
        path.write_bytes(b'12345')
        with patch.object(gate, 'MAX_ARTIFACT', 4), self.assertRaises(ValueError):
            self.verify()
        directory = path.parent
        directory.rename(self.root / 'moved')
        directory.symlink_to(self.root / 'moved', target_is_directory=True)
        with self.assertRaises(OSError):
            self.verify()

    def test_readonly_missing_genesis_and_changed_head(self):
        missing = self.root / 'missing.db'
        with self.assertRaises(sqlite3.Error):
            Journal.inspect_existing(missing, self.a)
        self.assertFalse(missing.exists())
        before = self.database.read_bytes()
        self.verify()
        self.assertEqual(before, self.database.read_bytes())
        with self.assertRaises(ValueError):
            Journal.inspect_existing(self.database, self.b)
        original = gate.verify_release
        def change(fd, release, observed=None):
            result = original(fd, release, observed)
            self.stage()
            return result
        with patch.object(gate, 'verify_release', side_effect=change), self.assertRaises(ValueError):
            self.verify()

    def test_hardlink_fifo_and_directory_refused(self):
        path = self.store / identity(self.a) / 'artifact'
        alias = self.root / 'alias'
        os.link(path, alias)
        with self.assertRaises(ValueError):
            self.verify()
        alias.unlink()
        path.unlink()
        os.mkfifo(path)
        with self.assertRaises(ValueError):
            self.verify()
        path.unlink()
        path.mkdir()
        with self.assertRaises(ValueError):
            self.verify()

    def test_observed_directory_replacement_refused(self):
        original = gate.hash_leaf
        directory = self.store / identity(self.a)
        def replace(fd, name, limit, observed=None):
            result = original(fd, name, limit, observed)
            if name == 'config':
                directory.rename(self.root / 'moved')
                directory.mkdir()
            return result
        with patch.object(gate, 'hash_leaf', side_effect=replace), self.assertRaises(ValueError):
            self.verify()

    def test_late_artifact_mutation_during_candidate_hash_refused(self):
        self.stage()
        path = self.store / identity(self.a) / 'artifact'
        original = gate.verify_release
        def changed(fd, value, observed=None):
            result = original(fd, value, observed)
            if value == self.b:
                path.write_bytes(b'late mutation')
            return result
        with patch.object(gate, 'verify_release', side_effect=changed), self.assertRaises(ValueError):
            self.verify()

    def test_named_leaf_replacement_during_hash_refused(self):
        path = self.store / identity(self.a) / 'artifact'
        original = gate.read_regular
        def replaced(fd, limit, consume):
            original(fd, limit, consume)
            if limit == gate.MAX_ARTIFACT:
                data = path.read_bytes()
                path.rename(path.with_name('old-artifact'))
                path.write_bytes(data)
        with patch.object(gate, 'read_regular', side_effect=replaced), self.assertRaisesRegex(ValueError, 'release leaf identity changed'):
            self.verify()

    def test_mutation_during_final_policy_read_refused(self):
        expected = self.state_digest()
        path = self.store / identity(self.a) / 'config'
        original = Journal.inspect_existing
        calls = 0
        def changed(*args):
            nonlocal calls
            result = original(*args)
            calls += 1
            if calls == 2:
                path.write_bytes(b'changed during final policy read')
            return result
        with patch.object(Journal, 'inspect_existing', side_effect=changed), self.assertRaisesRegex(ValueError, 'previously verified release leaf changed'):
            gate.verify_snapshot(self.database, self.a, self.store, expected)
        self.assertEqual(calls, 2)

    def test_late_release_directory_replacement_refused(self):
        self.stage()
        directory = self.store / identity(self.a)
        original = gate.verify_release
        def changed(fd, value, observed=None):
            result = original(fd, value, observed)
            if value == self.b:
                saved = self.root / 'old-release'
                directory.rename(saved)
                directory.mkdir()
                for name in ('artifact', 'config'):
                    (directory / name).write_bytes((saved / name).read_bytes())
            return result
        with patch.object(gate, 'verify_release', side_effect=changed), self.assertRaises(ValueError):
            self.verify()

    def test_observed_root_replacement_refused(self):
        original = gate.verify_release
        def replace(fd, value, observed=None):
            result = original(fd, value, observed)
            self.store.rename(self.root / 'old-store')
            self.store.mkdir()
            return result
        with patch.object(gate, 'verify_release', side_effect=replace), self.assertRaises(ValueError):
            self.verify()

    def test_independent_state_digest_refuses_new_generation(self):
        digest = self.state_digest()
        self.stage()
        with self.assertRaises(ValueError):
            gate.verify_snapshot(self.database, self.a, self.store, digest)
        with self.assertRaises(ValueError):
            gate.verify_snapshot(self.database, self.a, self.store, 'bad')

    def test_cli_fail_closed_and_no_artifact_execution(self):
        genesis = self.root / 'genesis.json'
        genesis.write_text(json.dumps(self.a))
        cli = [sys.executable, str(Path(gate.__file__)), '--database', str(self.database),
               '--genesis-release', str(genesis), '--artifact-root', str(self.store),
               '--policy-state-sha256', self.state_digest()]
        result = subprocess.run(cli, capture_output=True, text=True, check=True)
        self.assertFalse(json.loads(result.stdout)['deployment_authorized'])
        genesis.write_text('{"commit":"a","commit":"b"}')
        result = subprocess.run(cli, capture_output=True, text=True)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, '')
        self.assertNotIn(str(self.root), result.stderr)


if __name__ == '__main__':
    unittest.main()
