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

from initialize_production_dossier import initialize
import initialize_production_dossier as initializer
from production_release_gate import GATES, verify_manifest

COMMIT = "a" * 40
RELEASE = "b" * 64


class DossierInitializerTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.destination = self.root / "private-dossier"

    def test_private_complete_blocked_inventory(self):
        receipt = initialize(self.destination, COMMIT, RELEASE)
        self.assertFalse(receipt["deployment_authorized"])
        self.assertFalse(receipt["dossier_complete"])
        self.assertEqual(receipt["blocked_gates"], sorted(GATES))
        self.assertEqual(stat.S_IMODE(self.destination.stat().st_mode), 0o700)
        raw = (self.destination / "dossier.json").read_bytes()
        self.assertEqual(hashlib.sha256(raw).hexdigest(), receipt["manifest_sha256"])
        dossier = json.loads(raw)
        self.assertEqual(set(dossier["gates"]), set(GATES))
        for name, evidence in dossier["gates"].items():
            path = self.destination / evidence["evidence"]
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertEqual(evidence["status"], "blocked")
            self.assertEqual(evidence["kind"], GATES[name])
            self.assertEqual(evidence["sha256"], hashlib.sha256(path.read_bytes()).hexdigest())
        result = verify_manifest(self.destination / "dossier.json", COMMIT, RELEASE,
                                 receipt["manifest_sha256"])
        self.assertFalse(result["dossier_complete"])
        self.assertFalse(result["deployment_authorized"])
        self.assertEqual({f["gate"] for f in result["failures"]}, set(GATES))

    def test_existing_directory_and_symlink_refused(self):
        self.destination.mkdir()
        sentinel = self.destination / "dossier.json"
        sentinel.write_bytes(b"previous review")
        with self.assertRaises(FileExistsError):
            initialize(self.destination, COMMIT, RELEASE)
        self.assertEqual(sentinel.read_bytes(), b"previous review")
        alias = self.root / "alias"
        alias.symlink_to(self.destination, target_is_directory=True)
        with self.assertRaises(FileExistsError):
            initialize(alias, COMMIT, RELEASE)
        with self.assertRaises(OSError):
            initialize(alias / "new", COMMIT, RELEASE)
        self.assertFalse((self.destination / "new").exists())

    def test_invalid_identity_no_directory(self):
        for commit, release in [("a" * 39, RELEASE), (COMMIT, "B" * 64)]:
            with self.assertRaises(ValueError):
                initialize(self.destination, commit, release)
            self.assertFalse(self.destination.exists())

    def test_partial_write_cannot_create_passing_manifest(self):
        original = initializer.write_new
        def fail_manifest(root, name, data):
            if name == "dossier.json":
                raise OSError("fixture write failure")
            return original(root, name, data)
        with patch.object(initializer, "write_new", side_effect=fail_manifest):
            with self.assertRaises(OSError):
                initialize(self.destination, COMMIT, RELEASE)
        self.assertFalse((self.destination / "dossier.json").exists())
        with self.assertRaises(FileExistsError):
            initialize(self.destination, COMMIT, RELEASE)

    def test_output_mutation_and_extra_inventory_refused(self):
        original = initializer.write_new
        for mutation in ("content", "mode", "extra"):
            destination = self.root / mutation
            def changed(root, name, data):
                digest = original(root, name, data)
                if name == "dossier.json":
                    target = destination / (next(iter(GATES)) + ".txt")
                    if mutation == "content":
                        target.write_bytes(b"tampered")
                    elif mutation == "mode":
                        target.chmod(0o644)
                    else:
                        (destination / "extra").touch()
                return digest
            with self.subTest(mutation=mutation), patch.object(initializer, "write_new", side_effect=changed):
                with self.assertRaises(ValueError):
                    initialize(destination, COMMIT, RELEASE)
                self.assertTrue(destination.is_dir())

    def test_restrictive_umask_refused_without_acknowledgement(self):
        old = os.umask(0o777)
        try:
            with self.assertRaises((ValueError, OSError)):
                initialize(self.destination, COMMIT, RELEASE)
        finally:
            os.umask(old)
            if self.destination.exists():
                self.destination.chmod(0o700)

    def test_destination_replacement_preserves_both_directories(self):
        original = initializer.write_new
        old = self.root / "old"
        def replaced(root, name, data):
            digest = original(root, name, data)
            if name == "dossier.json":
                self.destination.rename(old)
                self.destination.mkdir(mode=0o700)
                (self.destination / "sentinel").write_bytes(b"unrelated")
            return digest
        with patch.object(initializer, "write_new", side_effect=replaced), self.assertRaises(ValueError):
            initialize(self.destination, COMMIT, RELEASE)
        self.assertEqual((self.destination / "sentinel").read_bytes(), b"unrelated")
        self.assertTrue((old / "dossier.json").exists())

    def test_directory_sync_failure_retains_evidence(self):
        original = os.fsync
        def sync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError("fixture directory sync failure")
            return original(fd)
        with patch.object(initializer.os, "fsync", side_effect=sync), self.assertRaises(OSError):
            initialize(self.destination, COMMIT, RELEASE)
        self.assertTrue((self.destination / "dossier.json").exists())
        with self.assertRaises(FileExistsError):
            initialize(self.destination, COMMIT, RELEASE)

    def test_cli_receipt_and_gate_exit_code(self):
        run = subprocess.run([sys.executable, initializer.__file__, str(self.destination),
                              "--commit", COMMIT, "--release-sha256", RELEASE],
                             capture_output=True, timeout=5, check=True)
        receipt = json.loads(run.stdout)
        checker = Path(initializer.__file__).with_name("production_release_gate.py")
        run = subprocess.run([sys.executable, str(checker), str(self.destination / "dossier.json"),
                              "--commit", COMMIT, "--release-sha256", RELEASE,
                              "--manifest-sha256", receipt["manifest_sha256"]],
                             capture_output=True, timeout=5)
        self.assertEqual(run.returncode, 1)
        self.assertFalse(json.loads(run.stdout)["deployment_authorized"])
        self.assertEqual(json.loads(run.stdout)["failures"],
                         [{"gate": name, "reason": "gate not passed"} for name in GATES])


if __name__ == "__main__":
    unittest.main()
