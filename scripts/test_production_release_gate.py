import copy
import hashlib
import json
import os
import subprocess
import sys
from unittest.mock import patch
import tempfile
import unittest
from pathlib import Path

from production_release_gate import GATES, check, unique_pairs, verify_manifest
import production_release_gate as gate

COMMIT = "a" * 40
RELEASE = "b" * 64


class ReleaseGateTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        gates = {}
        for name, kind in GATES.items():
            content = f"fixture only: {name}".encode()
            path = self.root / (name + ".txt")
            path.write_bytes(content)
            gates[name] = {
                "kind": kind, "status": "passed", "reviewer": "fixture-reviewer",
                "evidence": path.name, "sha256": hashlib.sha256(content).hexdigest(),
            }
        self.manifest = {
            "schema_version": 1, "commit": COMMIT, "release_sha256": RELEASE,
            "gates": gates,
        }

    def check(self, manifest=None):
        return check(self.manifest if manifest is None else manifest,
                     self.root, COMMIT, RELEASE)

    def test_complete_dossier_never_authorizes_deployment(self):
        result = self.check()
        self.assertTrue(result["dossier_complete"])
        self.assertFalse(result["deployment_authorized"])
        self.assertEqual(result["failures"], [])

    def test_missing_extra_and_wrong_release_fail_closed(self):
        for field, value in [("commit", "c" * 40), ("release_sha256", "d" * 64),
                             ("schema_version", True)]:
            changed = copy.deepcopy(self.manifest)
            changed[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.check(changed)
        del self.manifest["gates"]["physical_gpu"]
        with self.assertRaises(ValueError):
            self.check()
        self.manifest["gates"]["unknown"] = {}
        with self.assertRaises(ValueError):
            self.check()

    def test_synthetic_or_unapproved_evidence_does_not_clear_gate(self):
        gate = self.manifest["gates"]["postgres_recovery"]
        gate["kind"] = "synthetic_postgres_recovery"
        self.manifest["gates"]["critical_defects"]["status"] = "blocked"
        self.manifest["gates"]["physical_gpu"]["reviewer"] = " "
        result = self.check()
        self.assertFalse(result["dossier_complete"])
        self.assertEqual({x["gate"] for x in result["failures"]},
                         {"postgres_recovery", "critical_defects", "physical_gpu"})

    def test_changed_deleted_and_reused_bytes_refused(self):
        gates = self.manifest["gates"]
        (self.root / gates["workspace_ci"]["evidence"]).write_text("changed")
        (self.root / gates["binance_testnet_halt"]["evidence"]).unlink()
        other = gates["binance_testnet_startup"]
        gates["binance_testnet_reconnect"].update(
            evidence=other["evidence"], sha256=other["sha256"])
        result = self.check()
        self.assertEqual({x["gate"] for x in result["failures"]},
                         {"workspace_ci", "binance_testnet_halt", "binance_testnet_reconnect"})

    def test_paths_must_stay_inside_dossier(self):
        gate = self.manifest["gates"]["workspace_ci"]
        for path in ["../outside", str(self.root / gate["evidence"])]:
            with self.subTest(path=path):
                changed = copy.deepcopy(self.manifest)
                changed["gates"]["workspace_ci"]["evidence"] = path
                self.assertFalse(self.check(changed)["dossier_complete"])
        (self.root / "link").symlink_to(self.root / gate["evidence"])
        gate["evidence"] = "link"
        self.assertFalse(self.check()["dossier_complete"])

    def test_nested_evidence_and_noncanonical_paths(self):
        entry = self.manifest["gates"]["workspace_ci"]
        original = self.root / entry["evidence"]
        nested = self.root / "nested"
        nested.mkdir()
        original.rename(nested / "evidence")
        entry["evidence"] = "nested/evidence"
        self.assertTrue(self.check()["dossier_complete"])
        (self.root / "alias").symlink_to(nested, target_is_directory=True)
        for path in ("alias/evidence", "nested//evidence", "nested/./evidence", "nested/../nested/evidence", "nested/evidence/", "nested/\x00"):
            with self.subTest(path=path):
                entry["evidence"] = path
                self.assertFalse(self.check()["dossier_complete"])

    def test_unsafe_leaf_and_size_refusal(self):
        entry = self.manifest["gates"]["workspace_ci"]
        original = self.root / entry["evidence"]
        alias = self.root / "alias"
        os.link(original, alias)
        self.assertFalse(self.check()["dossier_complete"])
        alias.unlink()
        self.assertTrue(self.check()["dossier_complete"])
        os.mkfifo(alias)
        entry["evidence"] = alias.name
        self.assertFalse(self.check()["dossier_complete"])
        entry["evidence"] = "."
        self.assertFalse(self.check()["dossier_complete"])
        entry["evidence"] = original.name
        with patch.object(gate, "MAX_EVIDENCE", 1):
            self.assertFalse(self.check()["dossier_complete"])

    def test_manifest_commitment_and_cli(self):
        path = self.root / "dossier.json"
        raw = json.dumps(self.manifest).encode()
        path.write_bytes(raw)
        expected = hashlib.sha256(raw).hexdigest()
        result = verify_manifest(path, COMMIT, RELEASE, expected)
        self.assertTrue(result["dossier_complete"])
        self.assertFalse(result["deployment_authorized"])
        self.assertEqual(result["manifest_sha256"], expected)
        command = [sys.executable, str(Path(gate.__file__)), str(path),
                   "--commit", COMMIT, "--release-sha256", RELEASE,
                   "--manifest-sha256", expected]
        completed = subprocess.run(command, capture_output=True, check=True, timeout=5)
        self.assertEqual(json.loads(completed.stdout), result)
        path.write_bytes(raw + b" ")
        completed = subprocess.run(command, capture_output=True, timeout=5)
        self.assertEqual(completed.returncode, 2)
        self.assertEqual(completed.stdout, b"")
        self.assertNotIn(str(path).encode(), completed.stderr)
        with self.assertRaises(ValueError):
            verify_manifest(path, COMMIT, RELEASE, expected)

    def test_manifest_unsafe_identity_and_size(self):
        path = self.root / "dossier.json"
        raw = json.dumps(self.manifest).encode()
        path.write_bytes(raw)
        expected = hashlib.sha256(raw).hexdigest()
        alias = self.root / "alias.json"
        alias.symlink_to(path)
        with self.assertRaises(OSError):
            verify_manifest(alias, COMMIT, RELEASE, expected)
        alias.unlink()
        os.link(path, alias)
        with self.assertRaises(ValueError):
            verify_manifest(path, COMMIT, RELEASE, expected)
        alias.unlink()
        with patch.object(gate, "MAX_MANIFEST", len(raw)-1), self.assertRaises(ValueError):
            verify_manifest(path, COMMIT, RELEASE, expected)

    def test_observed_evidence_change_refused(self):
        entry = self.manifest["gates"]["workspace_ci"]
        path = self.root / entry["evidence"]
        original = os.fstat
        target_inode = path.stat().st_ino
        calls = 0
        def changed(fd):
            nonlocal calls
            info = original(fd)
            if info.st_ino == target_inode:
                calls += 1
                if calls == 2:
                    path.write_bytes(b"changed during verification")
                    info = original(fd)
            return info
        with patch.object(gate.os, "fstat", side_effect=changed):
            result = self.check()
        self.assertFalse(result["dossier_complete"])
        self.assertEqual(result["failures"], [{"gate": "workspace_ci", "reason": "evidence leaf identity changed"}])

    def test_nested_leaf_and_directory_replacement_refused(self):
        entry = self.manifest["gates"]["workspace_ci"]
        nested = self.root / "nested"
        nested.mkdir()
        target = nested / "evidence"
        (self.root / entry["evidence"]).rename(target)
        entry["evidence"] = "nested/evidence"
        original = gate.read_regular
        def replace_leaf(fd, limit, consume):
            original(fd, limit, consume)
            if os.fstat(fd).st_ino == target.stat().st_ino:
                data = target.read_bytes()
                target.rename(nested / "old")
                target.write_bytes(data)
        with patch.object(gate, "read_regular", side_effect=replace_leaf):
            self.assertFalse(self.check()["dossier_complete"])
        def replace_directory(fd, limit, consume):
            original(fd, limit, consume)
            if os.fstat(fd).st_ino == target.stat().st_ino:
                data = target.read_bytes()
                nested.rename(self.root / "old-directory")
                nested.mkdir()
                target.write_bytes(data)
        with patch.object(gate, "read_regular", side_effect=replace_directory), self.assertRaises(ValueError):
            self.check()

    def test_earlier_evidence_mutation_during_later_gate_refused(self):
        target = self.root / self.manifest["gates"]["workspace_ci"]["evidence"]
        original = gate.digest_file
        def changed(fd, relative, observed=None):
            result = original(fd, relative, observed)
            if relative == self.manifest["gates"]["critical_defects"]["evidence"]:
                target.write_bytes(b"late mutation")
            return result
        with patch.object(gate, "digest_file", side_effect=changed):
            result = self.check()
        self.assertFalse(result["dossier_complete"])
        self.assertEqual(result["failures"], [{"gate": "workspace_ci", "reason": "previously reviewed evidence changed"}])

    def test_unencodable_evidence_path_has_fixed_failure(self):
        self.manifest["gates"]["workspace_ci"]["evidence"] = "private-\ud800-path"
        result = self.check()
        self.assertEqual(result["failures"], [{"gate": "workspace_ci", "reason": "cannot read evidence"}])

    def test_late_nested_directory_change_refused(self):
        entry = self.manifest["gates"]["workspace_ci"]
        nested = self.root / "nested"
        nested.mkdir()
        (self.root / entry["evidence"]).rename(nested / "evidence")
        entry["evidence"] = "nested/evidence"
        original = gate.digest_file
        def changed(fd, relative, observed=None):
            result = original(fd, relative, observed)
            if relative == self.manifest["gates"]["critical_defects"]["evidence"]:
                (nested / "extra").touch()
            return result
        with patch.object(gate, "digest_file", side_effect=changed):
            result = self.check()
        self.assertFalse(result["dossier_complete"])
        self.assertEqual(result["failures"], [{"gate": "workspace_ci", "reason": "previously reviewed evidence changed"}])

    def test_late_nested_symlink_refused_without_reading_target(self):
        entry = self.manifest["gates"]["workspace_ci"]
        nested = self.root / "nested"
        nested.mkdir()
        (self.root / entry["evidence"]).rename(nested / "evidence")
        entry["evidence"] = "nested/evidence"
        original = gate.digest_file
        def changed(fd, relative, observed=None):
            result = original(fd, relative, observed)
            if relative == self.manifest["gates"]["critical_defects"]["evidence"]:
                (nested / "evidence").rename(nested / "old")
                (nested / "evidence").symlink_to(nested / "old")
            return result
        with patch.object(gate, "digest_file", side_effect=changed):
            result = self.check()
        self.assertFalse(result["dossier_complete"])
        self.assertEqual(result["failures"], [{"gate": "workspace_ci", "reason": "previously reviewed evidence changed"}])

    def test_manifest_rejects_noninteger_numbers_before_gate_review(self):
        path = self.root / "dossier.json"
        for token in ("1.0", "NaN", "Infinity", "1e999"):
            raw = json.dumps(self.manifest).replace('"schema_version": 1', '"schema_version": ' + token).encode()
            path.write_bytes(raw)
            with self.subTest(token=token), patch.object(gate, "check_open") as review:
                with self.assertRaises(ValueError):
                    verify_manifest(path, COMMIT, RELEASE, hashlib.sha256(raw).hexdigest())
                review.assert_not_called()

    def test_manifest_replacement_and_non_utf8_refused(self):
        path = self.root / "dossier.json"
        raw = json.dumps(self.manifest).encode()
        path.write_bytes(raw)
        expected = hashlib.sha256(raw).hexdigest()
        original = gate.check_open
        def replace(*args):
            result = original(*args)
            path.rename(self.root / "old-manifest")
            path.write_bytes(raw)
            return result
        with patch.object(gate, "check_open", side_effect=replace), self.assertRaises(ValueError):
            verify_manifest(path, COMMIT, RELEASE, expected)
        invalid = json.dumps(self.manifest).encode("utf-16")
        path.write_bytes(invalid)
        with self.assertRaises(ValueError):
            verify_manifest(path, COMMIT, RELEASE, hashlib.sha256(invalid).hexdigest())

    def test_observed_root_rename_refused(self):
        parent = self.root
        self.root = parent / "dossier"
        self.root.mkdir()
        for entry in self.manifest["gates"].values():
            name = entry["evidence"]
            (parent / name).rename(self.root / name)
        original = gate.check_open
        def replace(*args):
            result = original(*args)
            self.root.rename(parent / "old")
            self.root.mkdir()
            return result
        with patch.object(gate, "check_open", side_effect=replace), self.assertRaises(ValueError):
            self.check()

    def test_duplicate_json_keys_refused(self):
        with self.assertRaises(ValueError):
            json.loads('{"status":"blocked","status":"passed"}',
                       object_pairs_hook=unique_pairs)

    def test_manifest_cannot_serve_as_gate_evidence(self):
        path = self.root / "dossier.json"
        self.manifest["gates"]["workspace_ci"]["evidence"] = "dossier.json"
        # First pin a placeholder digest to compute the manifest digest; then
        # verify the manifest path itself is refused even before digest match.
        raw = json.dumps(self.manifest).encode()
        path.write_bytes(raw)
        result = verify_manifest(path, COMMIT, RELEASE, hashlib.sha256(raw).hexdigest())
        self.assertFalse(result["dossier_complete"])
        self.assertEqual(
            result["failures"],
            [{"gate": "workspace_ci", "reason": "manifest cannot serve as gate evidence"}],
        )


if __name__ == "__main__":
    unittest.main()
