"""Adversarial offline tests for S3 Object Lock retention evidence."""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import subprocess
import unittest
from unittest.mock import patch

import verify_s3_object_lock_retention as review

NOW = 2_000_000_000


class ObjectLockReviewTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.policy = {
            "schema_version": 1,
            "policy_id": "prod-retention-v1",
            "deployment": "production-a",
            "reviewer": "ops-reviewer",
            "source_account_id": "111122223333",
            "source_region": "ap-northeast-1",
            "source_bucket_arn": "arn:aws:s3:::apexes-backup-primary",
            "replication_account_id": "444455556666",
            "replication_region": "us-west-2",
            "replication_bucket_arn": "arn:aws:s3:::apexes-backup-dr",
            "min_remaining_retention_seconds": 90 * 86400,
            "require_compliance_mode": True,
            "require_replication": True,
            "require_cross_account_replication": True,
            "require_cross_region_replication": True,
            "replication_destinations": ["apexes-backup-dr"],
        }
        self.inventory = {"schema_version": 1, "deployment": "production-a", "pairs": []}
        self.receipt = {
            "schema_version": 1,
            "deployment": "production-a",
            "inventory_sha256": "0" * 64,
            "captured_at": NOW - 100,
            "source_account_id": "111122223333",
            "source_region": "ap-northeast-1",
            "source_bucket": "apexes-backup-primary",
            "source_bucket_arn": "arn:aws:s3:::apexes-backup-primary",
            "versioning_status": "Enabled",
            "object_lock_enabled": True,
            "replication_status": "Enabled",
            "destination_account_id": "444455556666",
            "destination_region": "us-west-2",
            "destination_bucket": "apexes-backup-dr",
            "destination_bucket_arn": "arn:aws:s3:::apexes-backup-dr",
            "destination_versioning_status": "Enabled",
            "destination_object_lock_enabled": True,
            "objects": [],
        }
        for pair_id, captured in (("daily-001", NOW - 1000), ("daily-002", NOW - 500)):
            pair = {"id": pair_id}
            for engine in ("postgres", "clickhouse"):
                raw = f"{pair_id}:{engine}:backup".encode()
                artifact = {
                    "kind": "full", "captured_at": captured,
                    "file": f"{pair_id}-{engine}.backup",
                    "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
                }
                pair[engine] = artifact
                self.receipt["objects"].append({
                    "pair_id": pair_id,
                    "engine": engine,
                    "key": f"{pair_id}/{engine}.backup",
                    "version_id": f"version-{pair_id}-{engine}",
                    "bytes": len(raw),
                    "sha256": artifact["sha256"],
                    "captured_at": captured,
                    "retention_mode": "COMPLIANCE",
                    "retain_until": NOW + 120 * 86400,
                    "legal_hold": "OFF",
                    "replication_status": "COMPLETED",
                    "replicated_version_id": f"replica-{pair_id}-{engine}",
                    "replicated_bytes": len(raw),
                    "replicated_sha256": hashlib.sha256(raw).hexdigest(),
                    "replicated_retention_mode": "COMPLIANCE",
                    "replicated_retain_until": NOW + 120 * 86400,
                    "replicated_legal_hold": "OFF",
                })
            pair["restore_evidence"] = {"file": f"{pair_id}-restore.json", "bytes": 1, "sha256": "1" * 64}
            self.inventory["pairs"].append(pair)
        self.policy_path = self.root / "policy.json"
        self.inventory_path = self.root / "inventory.json"
        self.receipt_path = self.root / "receipt.json"
        self.write_inputs()

    @staticmethod
    def canonical(value):
        return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()

    def write_inputs(self):
        policy_raw = self.canonical(self.policy)
        inventory_raw = self.canonical(self.inventory)
        self.inventory_sha = hashlib.sha256(inventory_raw).hexdigest()
        self.receipt["inventory_sha256"] = self.inventory_sha
        receipt_raw = self.canonical(self.receipt)
        self.policy_path.write_bytes(policy_raw)
        self.inventory_path.write_bytes(inventory_raw)
        self.receipt_path.write_bytes(receipt_raw)
        self.policy_sha = hashlib.sha256(policy_raw).hexdigest()
        self.receipt_sha = hashlib.sha256(receipt_raw).hexdigest()

    def run_review(self):
        return review.review(self.policy_path, self.policy_sha,
                             self.inventory_path, self.inventory_sha,
                             self.receipt_path, self.receipt_sha, NOW)

    def mutate_receipt(self, change):
        receipt = copy.deepcopy(self.receipt)
        change(receipt)
        self.receipt = receipt
        self.write_inputs()

    def test_exact_pinned_inventory_and_compliance_replication_pass(self):
        result = self.run_review()
        self.assertTrue(result["retention_review_passed"])
        self.assertFalse(result["production_qualified"])
        self.assertFalse(result["deletion_authorized"])
        self.assertFalse(result["reviewer_authenticated"])
        evidence = result["evidence"]
        self.assertEqual(evidence["pair_count"], 2)
        self.assertEqual(evidence["object_count"], 4)
        self.assertTrue(evidence["compliance_mode_verified"])
        self.assertTrue(evidence["replication_verified"])
        self.assertEqual(evidence["source_bucket"], "apexes-backup-primary")

    def test_each_object_must_use_compliance_mode(self):
        self.mutate_receipt(lambda value: value["objects"][0].update(retention_mode="GOVERNANCE"))
        with self.assertRaisesRegex(ValueError, "COMPLIANCE"):
            self.run_review()

    def test_remaining_retention_must_meet_policy(self):
        self.mutate_receipt(lambda value: value["objects"][0].update(retain_until=NOW + 10))
        with self.assertRaisesRegex(ValueError, "insufficient remaining retention"):
            self.run_review()

    def test_unversioned_or_unlocked_bucket_refused(self):
        for field, value in (("versioning_status", "Suspended"), ("object_lock_enabled", False)):
            with self.subTest(field=field):
                self.mutate_receipt(lambda receipt: receipt.update({field: value}))
                with self.assertRaises(ValueError):
                    self.run_review()
                self.write_inputs()
                self.receipt["versioning_status"] = "Enabled"
                self.receipt["object_lock_enabled"] = True
                self.write_inputs()

    def test_replication_must_be_enabled_and_complete_for_every_version(self):
        self.mutate_receipt(lambda value: value.update(replication_status="Disabled"))
        with self.assertRaisesRegex(ValueError, "replication is not enabled"):
            self.run_review()
        self.mutate_receipt(lambda value: (value.update(replication_status="Enabled"),
                                           value["objects"][0].update(replication_status="PENDING")))
        with self.assertRaisesRegex(ValueError, "replication is not complete"):
            self.run_review()

    def test_offsite_replication_must_match_account_region_and_bucket_identity(self):
        changes = (
            lambda value: value.update(destination_account_id="111122223333"),
            lambda value: value.update(destination_region="ap-northeast-1"),
            lambda value: value.update(destination_bucket_arn="arn:aws:s3:::other-bucket"),
            lambda value: value.update(source_account_id="999988887777"),
        )
        for change in changes:
            with self.subTest(change=change):
                self.mutate_receipt(change)
                with self.assertRaisesRegex(ValueError, "identity mismatch"):
                    self.run_review()
                self.write_inputs()

    def test_policy_requires_cross_account_and_cross_region_offsite_targets(self):
        self.policy["replication_account_id"] = self.policy["source_account_id"]
        self.write_inputs()
        with self.assertRaisesRegex(ValueError, "not cross-account"):
            self.run_review()
        self.policy["replication_account_id"] = "444455556666"
        self.policy["replication_region"] = self.policy["source_region"]
        self.write_inputs()
        with self.assertRaisesRegex(ValueError, "not cross-region"):
            self.run_review()

    def test_replication_destination_must_be_allowlisted(self):
        self.mutate_receipt(lambda value: value.update(destination_bucket="attacker-bucket"))
        with self.assertRaisesRegex(ValueError, "not allowlisted"):
            self.run_review()
        self.mutate_receipt(lambda value: value.update(
            destination_bucket="apexes-backup-dr", destination_object_lock_enabled=False))
        with self.assertRaisesRegex(ValueError, "destination Object Lock"):
            self.run_review()

    def test_replica_must_match_source_and_have_its_own_compliance_retention(self):
        changes = (
            lambda obj: obj.update(replicated_sha256="a" * 64),
            lambda obj: obj.update(replicated_bytes=obj["bytes"] + 1),
            lambda obj: obj.update(replicated_retention_mode="GOVERNANCE"),
            lambda obj: obj.update(replicated_retain_until=NOW + 1),
        )
        for change in changes:
            with self.subTest(change=change):
                self.mutate_receipt(lambda value: change(value["objects"][0]))
                with self.assertRaises(ValueError):
                    self.run_review()
                self.write_inputs()

    def test_missing_or_extra_inventory_objects_refused(self):
        self.mutate_receipt(lambda value: value["objects"].pop())
        with self.assertRaisesRegex(ValueError, "both database engines"):
            self.run_review()
        self.mutate_receipt(lambda value: value["objects"].append(copy.deepcopy(value["objects"][0])))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            self.run_review()

    def test_object_digest_size_and_capture_time_bound_to_inventory(self):
        changes = (
            lambda obj: obj.update(sha256="a" * 64),
            lambda obj: obj.update(bytes=obj["bytes"] + 1),
            lambda obj: obj.update(captured_at=obj["captured_at"] + 1),
        )
        for change in changes:
            with self.subTest(change=change):
                self.mutate_receipt(lambda value: change(value["objects"][0]))
                with self.assertRaises(ValueError):
                    self.run_review()
                self.write_inputs()

    def test_object_version_and_key_must_be_immutable_and_unique(self):
        self.mutate_receipt(lambda value: value["objects"][0].update(version_id="null"))
        with self.assertRaisesRegex(ValueError, "version is not immutable"):
            self.run_review()
        self.mutate_receipt(lambda value: value["objects"][0].update(key="../escape"))
        with self.assertRaisesRegex(ValueError, "invalid object key"):
            self.run_review()

    def test_each_pair_requires_both_database_engines(self):
        self.mutate_receipt(lambda value: value["objects"].__setitem__(
            slice(None), [obj for obj in value["objects"] if obj["engine"] != "clickhouse"]))
        with self.assertRaises(ValueError):
            self.run_review()

    def test_receipt_must_pin_exact_inventory_digest(self):
        self.write_inputs()
        self.receipt["inventory_sha256"] = "f" * 64
        raw = self.canonical(self.receipt)
        self.receipt_path.write_bytes(raw)
        self.receipt_sha = hashlib.sha256(raw).hexdigest()
        with self.assertRaisesRegex(ValueError, "receipt inventory digest mismatch"):
            self.run_review()

    def test_policy_requires_compliance_and_bounded_destination_allowlist(self):
        self.policy["require_compliance_mode"] = False
        self.write_inputs()
        with self.assertRaisesRegex(ValueError, "COMPLIANCE mode must be required"):
            self.run_review()
        self.policy["require_compliance_mode"] = True
        self.policy["replication_destinations"] = ["one", "one"]
        self.write_inputs()
        with self.assertRaisesRegex(ValueError, "duplicate replication destination"):
            self.run_review()

    def test_valid_reviewer_signature_authenticates_exact_review_inputs(self):
        private = self.root / "reviewer-private.pem"
        public = self.root / "reviewer-public.pem"
        signature_file = self.root / "review.sig"
        subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519",
                        "-out", str(private)], check=True, capture_output=True, timeout=5)
        subprocess.run(["openssl", "pkey", "-in", str(private), "-pubout",
                        "-out", str(public)], check=True, capture_output=True, timeout=5)
        der = subprocess.run(["openssl", "pkey", "-pubin", "-in", str(public),
                              "-outform", "DER"], check=True, capture_output=True,
                             timeout=5).stdout
        key_sha = hashlib.sha256(der).hexdigest()
        message = __import__("recovery_review_signature").object_lock_review_message(
            self.policy_sha, self.receipt_sha, NOW)
        message_path = self.root / "message.bin"
        message_path.write_bytes(message)
        subprocess.run(["openssl", "pkeyutl", "-sign", "-inkey", str(private),
                        "-rawin", "-in", str(message_path), "-out", str(signature_file)],
                       check=True, capture_output=True, timeout=5)
        result = review.review(
            self.policy_path, self.policy_sha, self.inventory_path, self.inventory_sha,
            self.receipt_path, self.receipt_sha, NOW, public, key_sha, signature_file)
        self.assertTrue(result["reviewer_authenticated"])
        self.assertEqual(result["reviewer_key_sha256"], key_sha)
        self.assertTrue(result["reviewer_signature_sha256"])
        self.assertFalse(result["production_qualified"])
        self.assertFalse(result["deletion_authorized"])

    def test_signature_fields_are_all_or_none(self):
        with self.assertRaisesRegex(ValueError, "must be supplied together"):
            review.review(self.policy_path, self.policy_sha, self.inventory_path,
                          self.inventory_sha, self.receipt_path, self.receipt_sha,
                          NOW, reviewer_public_key=self.policy_path)

    def test_metadata_symlink_is_refused(self):
        alias = self.root / "policy-link.json"
        alias.symlink_to(self.policy_path)
        with self.assertRaises(OSError):
            review.review(alias, self.policy_sha, self.inventory_path,
                          self.inventory_sha, self.receipt_path, self.receipt_sha, NOW)


if __name__ == "__main__":
    unittest.main()
