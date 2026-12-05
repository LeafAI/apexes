"""Adversarial tests for replayable, signed canary journal audit snapshots."""
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import canary_audit as audit
import canary_release as policy


class CanaryAuditTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.database = self.root / "canary.db"
        self.stable = {"commit": "a" * 40, "artifact_sha256": "a" * 64,
                       "config_sha256": "b" * 64}
        self.candidate = {"commit": "c" * 40, "artifact_sha256": "c" * 64,
                          "config_sha256": "d" * 64}
        self.journal = policy.Journal(self.database, self.stable)
        self.journal.apply_intent("stage-1", {
            "kind": "stage", "actor": "operator-a", "release": self.candidate,
            "basis_points": 100,
        }, 100)
        health = {
            "release_id": policy.identity(self.candidate), "generation": 1,
            "start": 100, "end": 200, "samples": 100, "errors": 0,
            "p99_ms": 50, "feed_fresh": True, "reconciled": True,
            "shadow_only": True,
        }
        self.journal.apply_intent("promote-2", {
            "kind": "promote", "actor": "operator-a", "reviewer": "operator-b",
            "health": health,
        }, 200)
        self.journal.apply_intent("rollback-3", {
            "kind": "rollback", "actor": "operator-a", "reviewer": "operator-b",
        }, 300)
        self.snapshot = audit.audit_snapshot(self.database, self.stable, 400)
        self.snapshot_bytes = audit.canonical(self.snapshot)
        self.snapshot_sha = hashlib.sha256(self.snapshot_bytes).hexdigest()
        self.snapshot_path = self.root / "snapshot.json"
        self.snapshot_path.write_bytes(self.snapshot_bytes)

    def test_snapshot_replays_all_transitions_and_hash_chain(self):
        verified = audit.validate_snapshot(self.snapshot)
        self.assertEqual(verified["event_count"], 3)
        self.assertEqual(verified["head_generation"], 3)
        self.assertEqual(verified["head_state"]["stable"], self.stable)
        self.assertEqual(verified["head_state"]["candidate"], None)
        self.assertEqual(verified["head_state"]["previous"], None)
        self.assertEqual(verified["events"][0]["command"]["kind"], "stage")
        self.assertEqual(verified["events"][1]["command"]["kind"], "promote")
        self.assertEqual(verified["events"][2]["command"]["kind"], "rollback")
        self.assertEqual(audit.audit_snapshot(self.database, self.stable, 400), self.snapshot)

    def test_snapshot_digest_and_timestamp_are_bound_to_signature_message(self):
        first = audit.signature_message(self.snapshot_sha, 400)
        self.assertIn(self.snapshot_sha.encode(), first)
        self.assertIn(b"400", first)
        self.assertNotEqual(first, audit.signature_message("f" * 64, 400))
        self.assertNotEqual(first, audit.signature_message(self.snapshot_sha, 401))
        with self.assertRaises(ValueError):
            audit.signature_message("bad", 400)

    def test_tampered_event_state_digest_or_chain_is_refused(self):
        changes = (
            lambda value: value["events"][0]["command"].update(actor="attacker"),
            lambda value: value["events"][0]["state"].update(generation=99),
            lambda value: value["events"][1].update(event_sha256="f" * 64),
            lambda value: value["events"][2].update(chain_sha256="e" * 64),
            lambda value: value.update(chain_head_sha256="d" * 64),
            lambda value: value.update(head_generation=99),
        )
        for change in changes:
            with self.subTest(change=change):
                tampered = copy.deepcopy(self.snapshot)
                change(tampered)
                with self.assertRaises(ValueError):
                    audit.validate_snapshot(tampered)

    def test_duplicate_sequence_and_invalid_operation_are_refused(self):
        tampered = copy.deepcopy(self.snapshot)
        tampered["events"][1]["sequence"] = 1
        with self.assertRaisesRegex(ValueError, "event identity"):
            audit.validate_snapshot(tampered)
        tampered = copy.deepcopy(self.snapshot)
        tampered["events"][0]["operation"] = "../escape"
        with self.assertRaisesRegex(ValueError, "event identity"):
            audit.validate_snapshot(tampered)

    def test_duplicate_operation_ids_are_refused_even_with_rebuilt_chain(self):
        tampered = copy.deepcopy(self.snapshot)
        tampered["events"][1]["operation"] = tampered["events"][0]["operation"]
        payload = audit.event_payload(
            2, tampered["events"][1]["operation"], tampered["events"][1]["command"],
            tampered["events"][1]["observed_at"], tampered["events"][1]["state"])
        encoded = audit.canonical(payload)
        tampered["events"][1]["event_sha256"] = hashlib.sha256(encoded).hexdigest()
        prior = bytes.fromhex(tampered["events"][0]["chain_sha256"])
        chain = hashlib.sha256(prior + encoded).hexdigest()
        tampered["events"][1]["chain_sha256"] = chain
        tail = tampered["events"][2]
        tail_payload = audit.event_payload(3, tail["operation"], tail["command"],
                                           tail["observed_at"], tail["state"])
        tail_encoded = audit.canonical(tail_payload)
        tail["event_sha256"] = hashlib.sha256(tail_encoded).hexdigest()
        tail["chain_sha256"] = hashlib.sha256(bytes.fromhex(chain) + tail_encoded).hexdigest()
        tampered["chain_head_sha256"] = tail["chain_sha256"]
        with self.assertRaisesRegex(ValueError, "event identity"):
            audit.validate_snapshot(tampered)

    def test_wrong_genesis_and_capture_time_are_refused(self):
        with self.assertRaisesRegex(ValueError, "genesis mismatch"):
            audit.audit_snapshot(self.database, self.candidate, 400)
        with self.assertRaisesRegex(ValueError, "precedes journal head"):
            audit.audit_snapshot(self.database, self.stable, 250)

    def test_database_symlink_and_hardlink_are_refused(self):
        alias = self.root / "alias.db"
        alias.symlink_to(self.database)
        with self.assertRaises(OSError):
            audit.audit_snapshot(alias, self.stable, 400)
        linked = self.root / "linked.db"
        os.link(self.database, linked)
        with self.assertRaisesRegex(ValueError, "singly linked"):
            audit.audit_snapshot(linked, self.stable, 400)

    def test_journal_replacement_during_snapshot_is_refused(self):
        with self.assertRaisesRegex(ValueError, "journal identity changed"):
            with audit.pinned_database(self.database):
                replacement = self.root / "replacement.db"
                replacement.write_bytes(b"not a database")
                os.replace(replacement, self.database)

    def test_read_only_export_does_not_mutate_journal(self):
        before = audit.file_identity(self.database.stat())
        first = audit.audit_snapshot(self.database, self.stable, 400)
        second = audit.audit_snapshot(self.database, self.stable, 400)
        after = audit.file_identity(self.database.stat())
        self.assertEqual(before, after)
        self.assertEqual(first, second)

    def test_output_is_exclusive_and_existing_evidence_is_never_removed(self):
        output = self.root / "already-there.json"
        output.write_bytes(b"independent evidence")
        with self.assertRaises(FileExistsError):
            audit.write_exclusive(output, b"replacement")
        self.assertEqual(output.read_bytes(), b"independent evidence")

    def test_output_refuses_symlinked_parent_and_leaf(self):
        real = self.root / "real"
        real.mkdir()
        alias = self.root / "alias"
        alias.symlink_to(real, target_is_directory=True)
        with self.assertRaises(OSError):
            audit.write_exclusive(alias / "snapshot.json", self.snapshot_bytes)
        leaf = real / "leaf.json"
        leaf.symlink_to(self.snapshot_path)
        with self.assertRaises(FileExistsError):
            audit.write_exclusive(leaf, b"replacement")
        self.assertEqual(self.snapshot_path.read_bytes(), self.snapshot_bytes)

    def test_pinned_snapshot_refuses_digest_mismatch_and_symlink(self):
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            with audit.pinned_regular(self.snapshot_path, audit.MAX_SNAPSHOT, "f" * 64):
                pass
        alias = self.root / "snapshot-link.json"
        alias.symlink_to(self.snapshot_path)
        with self.assertRaises(OSError):
            with audit.pinned_regular(alias, audit.MAX_SNAPSHOT):
                pass

    def test_valid_signed_snapshot_verifies_and_reports_scope_boundary(self):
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
        message = audit.signature_message(self.snapshot_sha, 400)
        message_file = self.root / "message.bin"
        message_file.write_bytes(message)
        subprocess.run(["openssl", "pkeyutl", "-sign", "-inkey", str(private),
                        "-rawin", "-in", str(message_file), "-out", str(signature_file)],
                       check=True, capture_output=True, timeout=5)
        result = audit.verify_command(type("Args", (), {
            "snapshot": self.snapshot_path, "snapshot_sha256": self.snapshot_sha,
            "public_key": public, "reviewer_key_sha256": key_sha,
            "signature": signature_file,
        })())
        self.assertTrue(result["audit_snapshot_verified"])
        self.assertTrue(result["reviewer_authenticated"])
        self.assertFalse(result["external_durability_verified"])
        self.assertFalse(result["deployment_authorized"])
        self.assertFalse(result["production_qualified"])

    def test_invalid_signature_or_wrong_key_fingerprint_is_refused(self):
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
        with self.assertRaisesRegex(ValueError, "fingerprint mismatch"):
            audit.verify_signature(audit.signature_message(self.snapshot_sha, 400),
                                   public.read_bytes(), b"x" * 64, "f" * 64)
        with self.assertRaisesRegex(ValueError, "invalid Ed25519 signature size"):
            audit.verify_signature(audit.signature_message(self.snapshot_sha, 400),
                                   public.read_bytes(), b"x", key_sha)

    def test_cli_export_and_signature_message_are_deterministic_and_exclusive(self):
        output = self.root / "export.json"
        message = self.root / "message.bin"
        result = audit.main(["export", "--database", str(self.database),
                             "--genesis-release", self.release_path(),
                             "--captured-at", "400", "--output", str(output)])
        self.assertEqual(result, 0)
        exported = output.read_bytes()
        digest = hashlib.sha256(exported).hexdigest()
        result = audit.main(["signature-message", "--snapshot", str(output),
                             "--snapshot-sha256", digest, "--output", str(message)])
        self.assertEqual(result, 0)
        self.assertEqual(message.read_bytes(), audit.signature_message(digest, 400))
        with self.assertRaises(FileExistsError):
            audit.write_exclusive(output, b"overwrite")
        self.assertEqual(output.read_bytes(), exported)

    def release_path(self):
        path = self.root / "genesis.json"
        path.write_text(json.dumps(self.stable, sort_keys=True, separators=(",", ":")))
        return str(path)


if __name__ == "__main__":
    unittest.main()
