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
import recovery_review_signature as review_signature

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
        self.private_key = self.root / "reviewer-private.pem"
        self.public_key = self.root / "reviewer-public.pem"
        subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519",
                        "-out", str(self.private_key)], check=True,
                       capture_output=True, timeout=5)
        subprocess.run(["openssl", "pkey", "-in", str(self.private_key),
                        "-pubout", "-out", str(self.public_key)], check=True,
                       capture_output=True, timeout=5)
        der = subprocess.run(["openssl", "pkey", "-pubin", "-in", str(self.public_key),
                              "-outform", "DER"], check=True, capture_output=True,
                             timeout=5).stdout
        self.public_key_sha256 = hashlib.sha256(der).hexdigest()

    def pinned(self, value, name):
        raw = (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()
        path = self.root / name
        path.write_bytes(raw)
        return path, hashlib.sha256(raw).hexdigest()

    def run_review(self, *, policy=None, receipt=None, as_of=NOW,
                   reviewer_public_key=None, reviewer_key_sha256=None,
                   reviewer_signature=None):
        policy_path, policy_digest = self.pinned(self.policy if policy is None else policy, "policy.json")
        receipt_path, receipt_digest = self.pinned(self.receipt if receipt is None else receipt, "receipt.json")
        return review.review(policy_path, policy_digest, receipt_path, receipt_digest,
                             self.root, as_of, reviewer_public_key,
                             reviewer_key_sha256, reviewer_signature)

    def application_report(self):
        return {
            "schema_version": 1,
            "deployment": "production-a",
            "drill_id": "drill-2026-12-01",
            "database_identity_sha256": "a" * 64,
            "outcome": "passed",
            "supervisor": {
                "session_id": "recovery-session-1",
                "started_at": NOW - 3450,
                "engine_ready_at": NOW - 3200,
                "stopped_at": NOW - 2900,
                "outcome": "passed",
            },
            "oms": {
                "journal_sequence": 100,
                "journal_sha256": "b" * 64,
                "replay_outcome": "passed",
                "evidence": {},
            },
            "ems": {
                "journal_sequence": 25,
                "journal_sha256": "c" * 64,
                "replay_outcome": "passed",
                "evidence": {},
            },
            "checkpoint": {
                "owner": "oms-checkpoint-owner",
                "epoch": 7,
                "sequence": 100,
                "sha256": "d" * 64,
                "restore_outcome": "passed",
                "evidence": {},
            },
            "account_reconciliation": {
                "account": "spot-main",
                "sequence": 50,
                "receipt_sha256": "e" * 64,
                "complete": True,
                "matched": True,
                "outcome": "passed",
                "evidence": {},
            },
        }

    def receipt_v2(self, application=None):
        receipt = copy.deepcopy(self.receipt)
        receipt["schema_version"] = 2
        report = self.application_report() if application is None else application
        component_evidence = {
            "oms": b"oms-portable-journal-evidence",
            "ems": b"ems-child-journal-evidence",
            "checkpoint": b"restored-checkpoint-evidence",
            "account_reconciliation": b"account-reconciliation-receipt",
        }
        for component, content in component_evidence.items():
            section = "account_reconciliation" if component == "account_reconciliation" else component
            name = component.replace("_", "-") + "-evidence.bin"
            path = self.root / name
            path.write_bytes(content)
            report[section]["evidence"] = {
                "file": name, "bytes": len(content),
                "sha256": hashlib.sha256(content).hexdigest(),
            }
            if component == "account_reconciliation":
                report[section]["receipt_sha256"] = report[section]["evidence"]["sha256"]
        raw = (json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n").encode()
        path = self.root / "application_recovery.bin"
        path.write_bytes(raw)
        receipt["artifacts"]["application_recovery"] = {
            "file": path.name,
            "bytes": len(raw),
            "sha256": hashlib.sha256(raw).hexdigest(),
        }
        return receipt

    def sign_receipt(self, receipt=None, policy=None):
        receipt_path, receipt_digest = self.pinned(
            self.receipt if receipt is None else receipt, "receipt.json")
        signature = self.root / "reviewer-approval.sig"
        _, policy_digest = self.pinned(self.policy if policy is None else policy,
                                       "policy.json")
        message = review_signature.recovery_objective_review_message(
            policy_digest, receipt_digest, NOW)
        message_path = self.root / "review-message.bin"
        message_path.write_bytes(message)
        subprocess.run(["openssl", "pkeyutl", "-sign", "-inkey", str(self.private_key),
                        "-rawin", "-in", str(message_path), "-out", str(signature)],
                       check=True, capture_output=True, timeout=5)
        return receipt_path, receipt_digest, signature

    def test_exact_evidence_meets_explicit_objectives_without_authorizing_production(self):
        result = self.run_review()
        self.assertEqual(result["rpo_seconds"], 120)
        self.assertEqual(result["rto_seconds"], 600)
        self.assertTrue(result["objectives_met"])
        self.assertTrue(result["artifacts_verified"])
        for field in ("reviewer_authenticated", "production_qualified", "retention_authorized", "deletion_authorized"):
            self.assertIs(result[field], False)

    def test_receipt_v2_requires_structured_application_recovery_attestation(self):
        receipt = self.receipt_v2()
        result = self.run_review(receipt=receipt)
        self.assertTrue(result["application_recovery_required"])
        self.assertTrue(result["application_recovery_verified"])
        self.assertEqual(result["application_recovery"]["oms_journal_sequence"], 100)
        self.assertEqual(result["application_recovery"]["ems_journal_sequence"], 25)
        self.assertEqual(result["application_recovery"]["checkpoint_epoch"], 7)
        self.assertEqual(result["application_recovery"]["reconciled_account"], "spot-main")
        self.assertEqual(set(result["application_recovery"]["evidence_files"]),
                         {"oms", "ems", "checkpoint", "account_reconciliation"})
        self.assertFalse(result["production_qualified"])

    def test_receipt_v2_rejects_unpassed_or_mismatched_component_evidence(self):
        mutations = [
            ("outcome", "failed"),
            ("deployment", "other"),
            ("database_identity_sha256", "f" * 64),
        ]
        for field, value in mutations:
            report = self.application_report()
            report[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.run_review(receipt=self.receipt_v2(report))
        for section, field, value in [
            ("supervisor", "outcome", "failed"),
            ("supervisor", "engine_ready_at", NOW - 3600),
            ("oms", "replay_outcome", "failed"),
            ("oms", "journal_sha256", "invalid"),
            ("ems", "replay_outcome", "failed"),
            ("checkpoint", "restore_outcome", "failed"),
            ("checkpoint", "epoch", 0),
            ("account_reconciliation", "complete", False),
            ("account_reconciliation", "matched", False),
        ]:
            report = self.application_report()
            report[section][field] = value
            with self.subTest(section=section, field=field), self.assertRaises(ValueError):
                self.run_review(receipt=self.receipt_v2(report))

    def test_receipt_v2_signature_binds_structured_application_recovery_evidence(self):
        receipt = self.receipt_v2()
        _, _, signature = self.sign_receipt(receipt=receipt)
        result = self.run_review(receipt=receipt, reviewer_public_key=self.public_key,
                                 reviewer_key_sha256=self.public_key_sha256,
                                 reviewer_signature=signature)
        self.assertTrue(result["application_recovery_verified"])
        self.assertTrue(result["reviewer_approval_valid"])
        changed = copy.deepcopy(receipt)
        report = self.application_report()
        report["oms"]["journal_sequence"] += 1
        changed = self.receipt_v2(report)
        with self.assertRaisesRegex(ValueError, "signature verification"):
            self.run_review(receipt=changed, reviewer_public_key=self.public_key,
                            reviewer_key_sha256=self.public_key_sha256,
                            reviewer_signature=signature)

    def test_receipt_v2_rejects_component_paths_reused_from_top_level_artifacts(self):
        receipt = self.receipt_v2()
        app_path = self.root / receipt["artifacts"]["application_recovery"]["file"]
        report = json.loads(app_path.read_bytes())
        report["oms"]["evidence"]["file"] = receipt["artifacts"]["base_backup"]["file"]
        report["oms"]["evidence"]["bytes"] = receipt["artifacts"]["base_backup"]["bytes"]
        report["oms"]["evidence"]["sha256"] = receipt["artifacts"]["base_backup"]["sha256"]
        raw = (json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n").encode()
        app_path.write_bytes(raw)
        receipt["artifacts"]["application_recovery"].update(
            bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        with self.assertRaisesRegex(ValueError, "path is reused"):
            self.run_review(receipt=receipt)

    def test_receipt_v2_rejects_duplicate_component_content(self):
        receipt = self.receipt_v2()
        report_path = self.root / receipt["artifacts"]["application_recovery"]["file"]
        report = json.loads(report_path.read_bytes())
        oms = report["oms"]["evidence"]
        ems = report["ems"]["evidence"]
        (self.root / ems["file"]).write_bytes((self.root / oms["file"]).read_bytes())
        ems.update(bytes=oms["bytes"], sha256=oms["sha256"])
        raw = (json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n").encode()
        report_path.write_bytes(raw)
        receipt["artifacts"]["application_recovery"].update(
            bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        with self.assertRaisesRegex(ValueError, "content is reused"):
            self.run_review(receipt=receipt)

    def test_receipt_v2_bounds_application_attestation_metadata(self):
        receipt = self.receipt_v2()
        app_path = self.root / receipt["artifacts"]["application_recovery"]["file"]
        raw = b" " * (review.inventory.MAX_METADATA + 1)
        app_path.write_bytes(raw)
        receipt["artifacts"]["application_recovery"].update(
            bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        with self.assertRaisesRegex(ValueError, "integer outside bounds"):
            self.run_review(receipt=receipt)

    def test_receipt_v2_requires_account_receipt_digest_to_match_component_file(self):
        receipt = self.receipt_v2()
        app_path = self.root / receipt["artifacts"]["application_recovery"]["file"]
        report = json.loads(app_path.read_bytes())
        report["account_reconciliation"]["receipt_sha256"] = "f" * 64
        raw = (json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n").encode()
        app_path.write_bytes(raw)
        receipt["artifacts"]["application_recovery"].update(
            bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        with self.assertRaisesRegex(ValueError, "receipt digest binding mismatch"):
            self.run_review(receipt=receipt)

    def test_receipt_v2_requires_exact_component_file_spec_fields(self):
        receipt = self.receipt_v2()
        app_path = self.root / receipt["artifacts"]["application_recovery"]["file"]
        report = json.loads(app_path.read_bytes())
        del report["oms"]["evidence"]
        raw = (json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n").encode()
        app_path.write_bytes(raw)
        receipt["artifacts"]["application_recovery"].update(
            bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        with self.assertRaises(ValueError):
            self.run_review(receipt=receipt)

        receipt = self.receipt_v2()
        app_path = self.root / receipt["artifacts"]["application_recovery"]["file"]
        report = json.loads(app_path.read_bytes())
        report["ems"]["evidence"]["extra"] = "not allowed"
        raw = (json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n").encode()
        app_path.write_bytes(raw)
        receipt["artifacts"]["application_recovery"].update(
            bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        with self.assertRaises(ValueError):
            self.run_review(receipt=receipt)

    def test_receipt_v2_requires_distinct_pinned_component_evidence_files(self):
        report = self.application_report()
        receipt = self.receipt_v2(report)
        oms_file = self.root / report["oms"]["evidence"]["file"]
        oms_file.write_bytes(b"changed-journal-evidence")
        with self.assertRaises(ValueError):
            self.run_review(receipt=receipt)

        receipt = self.receipt_v2()
        report_path = self.root / receipt["artifacts"]["application_recovery"]["file"]
        report = json.loads(report_path.read_bytes())
        report["ems"]["evidence"] = dict(report["oms"]["evidence"])
        raw = (json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n").encode()
        report_path.write_bytes(raw)
        receipt["artifacts"]["application_recovery"].update(
            bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        with self.assertRaisesRegex(ValueError, "path is reused"):
            self.run_review(receipt=receipt)

    def test_receipt_v2_component_evidence_refuses_symlinks_and_hardlinks(self):
        report = self.application_report()
        receipt = self.receipt_v2(report)
        spec = report["oms"]["evidence"]
        source = self.root / spec["file"]
        alias = self.root / "oms-alias.bin"
        os.link(source, alias)
        spec.update(file=alias.name)
        app_path = self.root / receipt["artifacts"]["application_recovery"]["file"]
        raw = (json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n").encode()
        app_path.write_bytes(raw)
        receipt["artifacts"]["application_recovery"].update(
            bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        with self.assertRaises(ValueError):
            self.run_review(receipt=receipt)

        report = self.application_report()
        receipt = self.receipt_v2(report)
        spec = report["ems"]["evidence"]
        source = self.root / spec["file"]
        alias = self.root / "ems-alias.bin"
        alias.symlink_to(source)
        spec.update(file=alias.name)
        app_path = self.root / receipt["artifacts"]["application_recovery"]["file"]
        raw = (json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n").encode()
        app_path.write_bytes(raw)
        receipt["artifacts"]["application_recovery"].update(
            bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        with self.assertRaises(ValueError):
            self.run_review(receipt=receipt)

    def test_receipt_v2_refuses_malformed_application_recovery_json(self):
        receipt = self.receipt_v2()
        path = self.root / receipt["artifacts"]["application_recovery"]["file"]
        raw = b'{"schema_version":1,"schema_version":1}'
        path.write_bytes(raw)
        receipt["artifacts"]["application_recovery"].update(
            bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        with self.assertRaises(ValueError):
            self.run_review(receipt=receipt)

    def test_legacy_receipt_v1_remains_explicitly_unverified_for_application_recovery(self):
        result = self.run_review()
        self.assertFalse(result["application_recovery_required"])
        self.assertFalse(result["application_recovery_verified"])
        self.assertIsNone(result["application_recovery"])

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


    def test_ed25519_approval_authenticates_the_policy_reviewer_without_authorizing_production(self):
        _, _, signature = self.sign_receipt()
        result = self.run_review(reviewer_public_key=self.public_key,
                                 reviewer_key_sha256=self.public_key_sha256,
                                 reviewer_signature=signature)
        self.assertTrue(result["reviewer_authenticated"])
        self.assertTrue(result["reviewer_approval_valid"])
        self.assertEqual(result["authenticated_reviewer"], self.policy["reviewer"])
        self.assertEqual(result["reviewer_key_sha256"], self.public_key_sha256)
        self.assertEqual(result["reviewer_signature_sha256"],
                         hashlib.sha256(signature.read_bytes()).hexdigest())
        self.assertFalse(result["production_qualified"])
        self.assertFalse(result["retention_authorized"])
        self.assertFalse(result["deletion_authorized"])

    def test_reviewer_key_pin_and_signature_are_both_required_to_match(self):
        _, _, signature = self.sign_receipt()
        with self.assertRaisesRegex(ValueError, "fingerprint"):
            self.run_review(reviewer_public_key=self.public_key,
                            reviewer_key_sha256="0" * 64,
                            reviewer_signature=signature)
        signature.write_bytes(b"x" * 64)
        with self.assertRaisesRegex(ValueError, "signature verification"):
            self.run_review(reviewer_public_key=self.public_key,
                            reviewer_key_sha256=self.public_key_sha256,
                            reviewer_signature=signature)

    def test_authenticated_reviewer_does_not_approve_missed_recovery_objectives(self):
        policy = dict(self.policy, max_rpo_seconds=60)
        _, _, signature = self.sign_receipt(policy=policy)
        result = self.run_review(policy=policy, reviewer_public_key=self.public_key,
                                 reviewer_key_sha256=self.public_key_sha256,
                                 reviewer_signature=signature)
        self.assertTrue(result["reviewer_authenticated"])
        self.assertFalse(result["reviewer_approval_valid"])
        self.assertFalse(result["production_qualified"])

    def test_partial_reviewer_approval_arguments_are_refused(self):
        with self.assertRaisesRegex(ValueError, "supplied together"):
            self.run_review(reviewer_public_key=self.public_key,
                            reviewer_key_sha256=self.public_key_sha256)

    def test_signature_must_have_exact_ed25519_length(self):
        _, _, signature = self.sign_receipt()
        signature.write_bytes(b"x" * 63)
        with self.assertRaisesRegex(ValueError, "signature size"):
            self.run_review(reviewer_public_key=self.public_key,
                            reviewer_key_sha256=self.public_key_sha256,
                            reviewer_signature=signature)

    def test_cli_verifies_signed_v2_application_recovery_component_evidence(self):
        receipt = self.receipt_v2()
        policy_path, policy_digest = self.pinned(self.policy, "policy.json")
        receipt_path, receipt_digest, signature = self.sign_receipt(receipt=receipt)
        command = [sys.executable, str(Path(review.__file__).resolve()),
                   "--policy", str(policy_path), "--policy-sha256", policy_digest,
                   "--receipt", str(receipt_path), "--receipt-sha256", receipt_digest,
                   "--artifact-root", str(self.root), "--as-of", str(NOW),
                   "--reviewer-public-key", str(self.public_key),
                   "--reviewer-key-sha256", self.public_key_sha256,
                   "--reviewer-signature", str(signature)]
        result = subprocess.run(command, capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        output = json.loads(result.stdout)
        self.assertTrue(output["reviewer_approval_valid"])
        self.assertTrue(output["application_recovery_verified"])
        self.assertEqual(output["application_recovery"]["reconciled_account"], "spot-main")
        self.assertEqual(len(output["application_recovery"]["evidence_files"]), 4)
        self.assertFalse(output["production_qualified"])

    def test_cli_reports_pinned_signed_approval(self):
        policy_path, policy_digest = self.pinned(self.policy, "policy.json")
        receipt_path, receipt_digest, signature = self.sign_receipt()
        command = [sys.executable, str(Path(review.__file__).resolve()),
                   "--policy", str(policy_path), "--policy-sha256", policy_digest,
                   "--receipt", str(receipt_path), "--receipt-sha256", receipt_digest,
                   "--artifact-root", str(self.root), "--as-of", str(NOW),
                   "--reviewer-public-key", str(self.public_key),
                   "--reviewer-key-sha256", self.public_key_sha256,
                   "--reviewer-signature", str(signature)]
        result = subprocess.run(command, capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        output = json.loads(result.stdout)
        self.assertTrue(output["reviewer_authenticated"])
        self.assertEqual(output["authenticated_reviewer"], self.policy["reviewer"])
        self.assertFalse(output["production_qualified"])

    def test_reviewer_key_and_signature_must_be_regular_private_evidence_files(self):
        _, _, signature = self.sign_receipt()
        key_alias = self.root / "reviewer-key-alias.pem"
        os.link(self.public_key, key_alias)
        with self.assertRaises(ValueError):
            self.run_review(reviewer_public_key=key_alias,
                            reviewer_key_sha256=self.public_key_sha256,
                            reviewer_signature=signature)
        key_alias.unlink()
        sig_alias = self.root / "reviewer-signature-alias.sig"
        sig_alias.symlink_to(signature)
        with self.assertRaises(OSError):
            self.run_review(reviewer_public_key=self.public_key,
                            reviewer_key_sha256=self.public_key_sha256,
                            reviewer_signature=sig_alias)

    def test_non_ed25519_reviewer_key_is_refused(self):
        private = self.root / "rsa-private.pem"
        public = self.root / "rsa-public.pem"
        subprocess.run(["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt",
                        "rsa_keygen_bits:2048", "-out", str(private)],
                       check=True, capture_output=True, timeout=10)
        subprocess.run(["openssl", "pkey", "-in", str(private), "-pubout",
                        "-out", str(public)], check=True, capture_output=True, timeout=5)
        _, _, signature = self.sign_receipt()
        with self.assertRaisesRegex(ValueError, "must be Ed25519"):
            self.run_review(reviewer_public_key=public,
                            reviewer_key_sha256=self.public_key_sha256,
                            reviewer_signature=signature)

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
