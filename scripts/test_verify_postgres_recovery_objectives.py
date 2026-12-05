"""Pinned deployment-recovery objective review tests; no database or network."""
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import verify_postgres_recovery_objectives as review

NOW = 2_000_000_000


class RecoveryObjectiveTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.policy = {
            "schema_version": 1, "policy_id": "prod-policy-v1",
            "deployment": "production-a", "reviewer": "storage-reviewer",
            "max_rpo_seconds": 300, "max_rto_seconds": 1800,
            "max_evidence_age_days": 90,
        }
        self.receipt = {
            "schema_version": 1, "deployment": "production-a",
            "drill_id": "drill-2026-12-01", "reviewer": "recovery-reviewer",
            "outcome": "passed", "incident_at": NOW - 3600,
            "recovery_point_at": NOW - 3720,
            "recovery_started_at": NOW - 3500,
            "service_restored_at": NOW - 3000,
            "database_identity_sha256": "a" * 64,
            "artifacts": {},
        }
        for kind, content in (("base_backup", b"base-backup"),
                              ("wal_archive", b"wal-segments"),
                              ("application_recovery", b"application-recovery-report")):
            name = kind + ".bin"
            (self.root / name).write_bytes(content)
            self.receipt["artifacts"][kind] = {
                "file": name, "bytes": len(content),
                "sha256": hashlib.sha256(content).hexdigest(),
            }

    def pinned(self, value, name):
        raw = (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()
        path = self.root / name
        path.write_bytes(raw)
        return path, hashlib.sha256(raw).hexdigest()

    def run_review(self, *, policy=None, receipt=None, as_of=NOW):
        policy_path, policy_digest = self.pinned(self.policy if policy is None else policy, "policy.json")
        receipt_path, receipt_digest = self.pinned(self.receipt if receipt is None else receipt, "receipt.json")
        return review.review(policy_path, policy_digest, receipt_path, receipt_digest, self.root, as_of)

    def test_exact_evidence_meets_explicit_objectives_without_authorizing_production(self):
        result = self.run_review()
        self.assertEqual(result["rpo_seconds"], 120)
        self.assertEqual(result["rto_seconds"], 600)
        self.assertTrue(result["objectives_met"])
        self.assertTrue(result["artifacts_verified"])
        for field in ("reviewer_authenticated", "production_qualified", "retention_authorized", "deletion_authorized"):
            self.assertIs(result[field], False)

    def test_rpo_rto_and_freshness_fail_independently(self):
        policy = dict(self.policy, max_rpo_seconds=60)
        self.assertFalse(self.run_review(policy=policy)["objectives_met"])
        policy = dict(self.policy, max_rto_seconds=300)
        self.assertFalse(self.run_review(policy=policy)["objectives_met"])
        self.assertFalse(self.run_review(as_of=NOW + 100 * 86400)["fresh"])
        self.assertFalse(self.run_review(as_of=NOW + 100 * 86400)["objectives_met"])

    def test_policy_requires_explicit_bounded_objectives(self):
        for field, value in (("max_rpo_seconds", -1), ("max_rto_seconds", 0),
                             ("max_evidence_age_days", 0), ("deployment", "other"),
                             ("reviewer", "../reviewer"), ("extra", True)):
            policy = dict(self.policy, **{field: value})
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.run_review(policy=policy)

    def test_receipt_rejects_nonmonotonic_times_and_unpassed_drills(self):
        for field, value in (("recovery_point_at", NOW - 100),
                             ("recovery_started_at", NOW - 4000),
                             ("service_restored_at", NOW + 1),
                             ("outcome", "unknown"), ("deployment", "other"),
                             ("database_identity_sha256", "bad")):
            receipt = copy.deepcopy(self.receipt)
            receipt[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.run_review(receipt=receipt)

    def test_receipt_requires_exact_artifact_set_and_distinct_files(self):
        receipt = copy.deepcopy(self.receipt)
        del receipt["artifacts"]["wal_archive"]
        with self.assertRaises(ValueError):
            self.run_review(receipt=receipt)
        receipt = copy.deepcopy(self.receipt)
        receipt["artifacts"]["wal_archive"]["file"] = "base_backup.bin"
        with self.assertRaises(ValueError):
            self.run_review(receipt=receipt)

    def test_artifact_digest_tampering_symlink_and_hardlink_refused(self):
        receipt = copy.deepcopy(self.receipt)
        (self.root / "base_backup.bin").write_bytes(b"tampered!!!")
        with self.assertRaises(ValueError):
            self.run_review(receipt=receipt)
        (self.root / "base_backup.bin").write_bytes(b"base-backup")
        (self.root / "alias.bin").hardlink_to(self.root / "base_backup.bin")
        receipt["artifacts"]["base_backup"]["file"] = "alias.bin"
        with self.assertRaises(ValueError):
            self.run_review(receipt=receipt)
        (self.root / "alias.bin").unlink()
        (self.root / "alias.bin").symlink_to(self.root / "base_backup.bin")
        with self.assertRaises(OSError):
            self.run_review(receipt=receipt)

    def test_cli_is_deterministic_and_does_not_mutate_inputs(self):
        policy_path, policy_digest = self.pinned(self.policy, "policy.json")
        receipt_path, receipt_digest = self.pinned(self.receipt, "receipt.json")
        command = [sys.executable, str(Path(review.__file__).resolve()),
                   "--policy", str(policy_path), "--policy-sha256", policy_digest,
                   "--receipt", str(receipt_path), "--receipt-sha256", receipt_digest,
                   "--artifact-root", str(self.root), "--as-of", str(NOW)]
        before = {path.name: path.read_bytes() for path in self.root.iterdir() if path.is_file()}
        first = subprocess.run(command, capture_output=True, check=True, timeout=5)
        second = subprocess.run(command, capture_output=True, check=True, timeout=5)
        self.assertEqual(first.stdout, second.stdout)
        self.assertEqual(before, {path.name: path.read_bytes() for path in self.root.iterdir() if path.is_file()})
        stale = subprocess.run(command[:-1] + [str(NOW + 100 * 86400)], capture_output=True, timeout=5)
        self.assertEqual(stale.returncode, 1)
        self.assertFalse(json.loads(stale.stdout)["fresh"])

    def test_pinned_policy_and_receipt_digests_are_mandatory(self):
        policy_path, policy_digest = self.pinned(self.policy, "policy.json")
        receipt_path, receipt_digest = self.pinned(self.receipt, "receipt.json")
        with self.assertRaises(ValueError):
            review.review(policy_path, "0" * 64, receipt_path, receipt_digest, self.root, NOW)
        with self.assertRaises(ValueError):
            review.review(policy_path, policy_digest, receipt_path, "0" * 64, self.root, NOW)

    def test_metadata_duplicate_keys_and_hardlinks_are_refused(self):
        policy_path = self.root / "policy.json"
        receipt_path = self.root / "receipt.json"
        policy_path.write_text('{"schema_version":1,"schema_version":1}')
        receipt_path.write_text('{}')
        with self.assertRaises(ValueError):
            review.review(policy_path, hashlib.sha256(policy_path.read_bytes()).hexdigest(),
                          receipt_path, hashlib.sha256(receipt_path.read_bytes()).hexdigest(),
                          self.root, NOW)
        policy_path.unlink()
        receipt_path.unlink()
        policy_path, policy_digest = self.pinned(self.policy, "policy.json")
        receipt_path, receipt_digest = self.pinned(self.receipt, "receipt.json")
        alias = self.root / "receipt-alias.json"
        os.link(receipt_path, alias)
        with self.assertRaises(ValueError):
            review.review(policy_path, policy_digest, alias, receipt_digest, self.root, NOW)

    def test_artifact_root_symlink_is_refused(self):
        policy_path, policy_digest = self.pinned(self.policy, "policy.json")
        receipt_path, receipt_digest = self.pinned(self.receipt, "receipt.json")
        alias = self.root / "artifact-alias"
        alias.symlink_to(self.root, target_is_directory=True)
        with self.assertRaises(OSError):
            review.review(policy_path, policy_digest, receipt_path, receipt_digest, alias, NOW)

    def test_cli_refuses_unpinned_metadata_without_echoing_private_paths(self):
        policy_path, policy_digest = self.pinned(self.policy, "policy.json")
        receipt_path, receipt_digest = self.pinned(self.receipt, "receipt.json")
        command = [sys.executable, str(Path(review.__file__).resolve()),
                   "--policy", str(policy_path), "--policy-sha256", "0" * 64,
                   "--receipt", str(receipt_path), "--receipt-sha256", receipt_digest,
                   "--artifact-root", str(self.root), "--as-of", str(NOW)]
        result = subprocess.run(command, capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, b"")
        self.assertNotIn(str(self.root).encode(), result.stderr)


if __name__ == "__main__":
    unittest.main()
