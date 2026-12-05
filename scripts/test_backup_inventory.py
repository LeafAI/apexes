"""Synthetic offline inventory fixtures; no real databases or deletion."""
import copy
import json
import os
from pathlib import Path
import tempfile
import subprocess
import sys
import unittest
from unittest.mock import patch

import backup_inventory as b
import recovery_review_signature as signature

NOW = 200 * b.DAY


class InventoryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.policy = {
            "schema_version": 1, "policy_id": "policy-1", "deployment": "fixture",
            "reviewer": "reviewer", "min_pairs": 2, "min_age_days": 7,
            "max_latest_age_hours": 48, "max_restore_age_days": 30,
            "max_pair_skew_seconds": 10, "holds": ["hold"],
        }
        self.inventory = {"schema_version": 1, "deployment": "fixture", "pairs": [
            self.pair("old", 20), self.pair("new", 1), self.pair("second", 5),
            self.pair("hold", 40), self.pair("stale", 60, restore_age=31),
        ]}

    def file(self, name, data):
        (self.root / name).write_bytes(data)
        return {"file": name, "bytes": len(data), "sha256": b.digest(data)}

    def pair(self, key, age, restore_age=0):
        pair = {"id": key}
        for engine in b.ENGINES:
            pair[engine] = {
                "kind": "full", "captured_at": NOW - age * b.DAY,
                **self.file(key + "-" + engine, (key + engine).encode()),
            }
        evidence = {"schema_version": 1, "deployment": "fixture", "pair_id": key,
                    "artifacts": {engine: pair[engine]["sha256"] for engine in b.ENGINES},
                    "restored_at": NOW - restore_age * b.DAY,
                    "reviewer": "restore-reviewer", "result": "passed"}
        pair["restore_evidence"] = self.file(key + "-receipt.json", b.canonical(evidence))
        return pair

    def check(self):
        policy = b.validate_policy(self.policy, NOW)
        return b.plan(b.validate_inventory(self.inventory, policy, NOW, self.root), policy, NOW)

    def test_stable_conservative_review(self):
        result = self.check()
        self.assertTrue(result["inventory_ready"])
        self.assertFalse(result["deletion_authorized"])
        self.assertFalse(result["production_qualified"])
        decisions = {row["id"]: row for row in result["decisions"]}
        self.assertEqual(decisions["old"]["disposition"], "manual_review_candidate")
        self.assertEqual(decisions["hold"]["reasons"], ["explicit_hold"])
        self.assertIn("minimum_verified_generations", decisions["new"]["reasons"])
        self.assertIn("minimum_verified_generations", decisions["second"]["reasons"])
        self.assertIn("restore_evidence_stale", decisions["stale"]["reasons"])
        self.inventory["pairs"].reverse()
        self.assertEqual(result, self.check())

    def test_readiness_failure_retains_everything(self):
        self.policy["max_latest_age_hours"] = 1
        result = self.check()
        self.assertFalse(result["inventory_ready"])
        self.assertTrue(all(x["disposition"] == "retain" for x in result["decisions"]))
        self.policy["max_latest_age_hours"] = 48
        self.policy["min_pairs"] = 5
        self.assertFalse(self.check()["inventory_ready"])

    def test_policy_validation(self):
        original = copy.deepcopy(self.policy)
        for key, value in (("min_pairs", 1), ("min_age_days", True),
                           ("holds", ["hold", "hold"]), ("holds", ["missing"]),
                           ("max_pair_skew_seconds", -1), ("deployment", "another")):
            with self.subTest(key=key, value=value):
                self.policy = copy.deepcopy(original)
                self.policy[key] = value
                with self.assertRaises(ValueError):
                    self.check()

    def test_artifact_tamper_and_symlink(self):
        path = self.root / "old-postgres"
        original = path.read_bytes()
        path.write_bytes(b"x" * len(original))
        with self.assertRaises(ValueError):
            self.check()
        path.unlink()
        target = self.root / "target"
        target.write_bytes(original)
        path.symlink_to(target)
        with self.assertRaises(OSError):
            self.check()

    def test_unsafe_artifact_and_metadata_leaves(self):
        path = self.root / "old-postgres"
        alias = self.root / "alias"
        os.link(path, alias)
        with self.assertRaises(ValueError):
            self.check()
        with self.assertRaises(ValueError):
            b.read_metadata(alias, b.digest(path.read_bytes()))
        alias.unlink()
        original = path.read_bytes()
        path.unlink()
        os.mkfifo(path)
        with self.assertRaises(ValueError):
            self.check()
        path.unlink()
        path.mkdir()
        with self.assertRaises(ValueError):
            self.check()
        path.rmdir()
        path.write_bytes(original)
        self.assertTrue(self.check()["inventory_ready"])

    def test_observed_leaf_replacement_refused(self):
        path = self.root / "old-postgres"
        original = b.os.fstat
        calls = 0
        def replace(fd):
            nonlocal calls
            info = original(fd)
            if info.st_ino == path.stat().st_ino:
                calls += 1
                if calls == 2:
                    data = path.read_bytes()
                    path.rename(self.root / "old-inode")
                    path.write_bytes(data)
            return info
        with patch.object(b.os, "fstat", side_effect=replace), self.assertRaises(ValueError):
            self.check()

    def test_observed_root_replacement_refused(self):
        original = b.validate_inventory_fd
        moved = self.root / "moved"
        # Rename a dedicated artifact directory, keeping the descriptor valid.
        store = self.root / "store"
        store.mkdir()
        for path in list(self.root.iterdir()):
            if path != store:
                path.rename(store / path.name)
        def replace(inventory, policy, as_of, fd):
            result = original(inventory, policy, as_of, fd)
            store.rename(moved)
            store.mkdir()
            return result
        with patch.object(b, "validate_inventory_fd", side_effect=replace), self.assertRaises(ValueError):
            b.validate_inventory(self.inventory, self.policy, NOW, store)

    def test_pair_identity_and_capture_skew(self):
        original = copy.deepcopy(self.inventory)
        for key, value in (("kind", "incremental"), ("captured_at", NOW + 1),
                           ("captured_at", NOW - 19 * b.DAY),
                           ("file", "../old-postgres")):
            with self.subTest(key=key, value=value):
                self.inventory = copy.deepcopy(original)
                self.inventory["pairs"][0]["postgres"][key] = value
                with self.assertRaises(ValueError):
                    self.check()
        self.inventory = original
        self.inventory["pairs"].append(copy.deepcopy(self.inventory["pairs"][0]))
        with self.assertRaises(ValueError):
            self.check()

    def test_receipt_must_bind_exact_artifacts_and_times(self):
        pair = self.inventory["pairs"][0]
        path = self.root / pair["restore_evidence"]["file"]
        original = json.loads(path.read_bytes())
        for key, value in (("pair_id", "wrong"), ("result", "failed"),
                           ("artifacts", {}), ("restored_at", NOW + 1),
                           ("restored_at", NOW - 21 * b.DAY)):
            with self.subTest(key=key):
                receipt = dict(original, **{key: value})
                pair["restore_evidence"] = self.file(path.name, b.canonical(receipt))
                with self.assertRaises(ValueError):
                    self.check()

    def test_duplicate_capture_time_not_counted_as_generation(self):
        self.inventory["pairs"].append(self.pair("same-time", 1))
        with self.assertRaises(ValueError):
            self.check()

    def test_duplicate_component_capture_does_not_count_as_separate_generation(self):
        first = self.inventory["pairs"][1]
        pair = self.pair("overlap", 1)
        pair["postgres"]["captured_at"] -= 1
        self.assertNotEqual(min(pair[e]["captured_at"] for e in b.ENGINES),
                            min(first[e]["captured_at"] for e in b.ENGINES))
        self.inventory["pairs"].append(pair)
        with self.assertRaisesRegex(ValueError, "duplicate engine capture time"):
            self.check()

    def test_cli_pinned_metadata_and_no_file_mutation(self):
        policy = b.canonical(self.policy)
        inventory = b.canonical(self.inventory)
        self.file("policy.json", policy)
        self.file("inventory.json", inventory)
        command = [sys.executable, str(Path(b.__file__).resolve()),
                   "--policy", str(self.root / "policy.json"),
                   "--policy-sha256", b.digest(policy),
                   "--inventory", str(self.root / "inventory.json"),
                   "--inventory-sha256", b.digest(inventory),
                   "--artifact-root", str(self.root), "--as-of", str(NOW)]
        before = {p.name: p.read_bytes() for p in self.root.iterdir()}
        first = subprocess.run(command, capture_output=True, timeout=5, check=True)
        second = subprocess.run(command, capture_output=True, timeout=5, check=True)
        self.assertEqual(first.stdout, second.stdout)
        self.assertFalse(json.loads(first.stdout)["deletion_authorized"])
        self.assertEqual(before, {p.name: p.read_bytes() for p in self.root.iterdir()})
        (self.root / "policy.json").write_bytes(policy + b" ")
        refused = subprocess.run(command, capture_output=True, timeout=5)
        self.assertEqual(refused.returncode, 2)
        self.assertEqual(refused.stdout, b"")
        self.assertNotIn(str(self.root).encode(), refused.stderr)
        self.policy["min_pairs"] = 10
        policy = b.canonical(self.policy)
        self.file("policy.json", policy)
        command[command.index("--policy-sha256") + 1] = b.digest(policy)
        blocked = subprocess.run(command, capture_output=True, timeout=5)
        self.assertEqual(blocked.returncode, 1)
        self.assertFalse(json.loads(blocked.stdout)["inventory_ready"])

    def review(self, **approval):
        policy = b.canonical(self.policy)
        inventory = b.canonical(self.inventory)
        self.file("policy.json", policy)
        self.file("inventory.json", inventory)
        return b.review(self.root / "policy.json", b.digest(policy),
                        self.root / "inventory.json", b.digest(inventory), self.root, NOW,
                        **approval)

    def signed_review_inputs(self, policy=None):
        policy = b.canonical(self.policy if policy is None else policy)
        inventory = b.canonical(self.inventory)
        policy_sha = b.digest(policy)
        inventory_sha = b.digest(inventory)
        self.file("policy.json", policy)
        self.file("inventory.json", inventory)
        private = self.root / "retention-reviewer-private.pem"
        public = self.root / "retention-reviewer-public.pem"
        subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", str(private)],
                       check=True, capture_output=True, timeout=5)
        subprocess.run(["openssl", "pkey", "-in", str(private), "-pubout", "-out", str(public)],
                       check=True, capture_output=True, timeout=5)
        der = subprocess.run(["openssl", "pkey", "-pubin", "-in", str(public), "-outform", "DER"],
                             check=True, capture_output=True, timeout=5).stdout
        key_sha = b.digest(der)
        message = signature.retention_review_message(policy_sha, inventory_sha, NOW)
        message_path = self.root / "retention-review-message.bin"
        message_path.write_bytes(message)
        approval_path = self.root / "retention-review.sig"
        subprocess.run(["openssl", "pkeyutl", "-sign", "-inkey", str(private), "-rawin",
                        "-in", str(message_path), "-out", str(approval_path)],
                       check=True, capture_output=True, timeout=5)
        return {
            "reviewer_public_key": public,
            "reviewer_key_sha256": key_sha,
            "reviewer_signature": approval_path,
            "policy_sha256": policy_sha,
            "inventory_sha256": inventory_sha,
        }


    def test_signed_retention_review_authenticates_policy_reviewer_without_authorizing_deletion(self):
        inputs = self.signed_review_inputs()
        result = self.review(reviewer_public_key=inputs["reviewer_public_key"],
                             reviewer_key_sha256=inputs["reviewer_key_sha256"],
                             reviewer_signature=inputs["reviewer_signature"])
        self.assertTrue(result["reviewer_authenticated"])
        self.assertEqual(result["authenticated_reviewer"], self.policy["reviewer"])
        self.assertEqual(result["reviewer_key_sha256"], inputs["reviewer_key_sha256"])
        self.assertTrue(result["reviewer_approval_valid"])
        self.assertFalse(result["deletion_authorized"])
        self.assertFalse(result["production_qualified"])

    def test_authenticated_retention_reviewer_does_not_approve_an_unready_inventory(self):
        policy = dict(self.policy, max_latest_age_hours=1)
        inputs = self.signed_review_inputs(policy=policy)
        self.policy = policy
        result = self.review(reviewer_public_key=inputs["reviewer_public_key"],
                             reviewer_key_sha256=inputs["reviewer_key_sha256"],
                             reviewer_signature=inputs["reviewer_signature"])
        self.assertTrue(result["reviewer_authenticated"])
        self.assertFalse(result["reviewer_approval_valid"])
        self.assertFalse(result["deletion_authorized"])

    def test_signed_retention_review_binds_both_exact_input_digests(self):
        inputs = self.signed_review_inputs()
        self.inventory["pairs"].reverse()
        with self.assertRaisesRegex(ValueError, "signature verification"):
            self.review(reviewer_public_key=inputs["reviewer_public_key"],
                        reviewer_key_sha256=inputs["reviewer_key_sha256"],
                        reviewer_signature=inputs["reviewer_signature"])

    def test_signed_retention_review_requires_the_independently_pinned_key(self):
        inputs = self.signed_review_inputs()
        with self.assertRaisesRegex(ValueError, "fingerprint"):
            self.review(reviewer_public_key=inputs["reviewer_public_key"],
                        reviewer_key_sha256="0" * 64,
                        reviewer_signature=inputs["reviewer_signature"])
        with self.assertRaisesRegex(ValueError, "supplied together"):
            self.review(reviewer_public_key=inputs["reviewer_public_key"])

    def test_cli_accepts_signed_retention_approval(self):
        inputs = self.signed_review_inputs()
        command = [sys.executable, str(Path(b.__file__).resolve()),
                   "--policy", str(self.root / "policy.json"),
                   "--policy-sha256", inputs["policy_sha256"],
                   "--inventory", str(self.root / "inventory.json"),
                   "--inventory-sha256", inputs["inventory_sha256"],
                   "--artifact-root", str(self.root), "--as-of", str(NOW),
                   "--reviewer-public-key", str(inputs["reviewer_public_key"]),
                   "--reviewer-key-sha256", inputs["reviewer_key_sha256"],
                   "--reviewer-signature", str(inputs["reviewer_signature"])]
        result = subprocess.run(command, capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        output = json.loads(result.stdout)
        self.assertTrue(output["reviewer_authenticated"])
        self.assertFalse(output["deletion_authorized"])

    def test_policy_and_inventory_remain_pinned_during_artifact_review(self):
        original = b.validate_inventory
        for name in ("policy.json", "inventory.json"):
            def changed(*args):
                result = original(*args)
                path = self.root / name
                raw = path.read_bytes()
                path.rename(self.root / (name + ".old"))
                path.write_bytes(raw)
                return result
            with self.subTest(name=name), patch.object(b, "validate_inventory", side_effect=changed):
                with self.assertRaises(ValueError):
                    self.review()
        self.assertTrue(self.review()["inventory_ready"])

    def test_previously_checked_artifact_mutation_refused(self):
        original = b.checked_file
        path = self.root / "old-postgres"
        def changed(root, spec, used, **kwargs):
            data = original(root, spec, used, **kwargs)
            if spec["file"] == "new-postgres":
                path.write_bytes(b"changed after earlier read")
            return data
        with patch.object(b, "checked_file", side_effect=changed), self.assertRaises(ValueError):
            self.check()

    def test_metadata_parent_replacement_and_same_path_refused(self):
        parent = self.root / "metadata"
        parent.mkdir()
        raw = b.canonical(self.policy)
        path = parent / "policy.json"
        path.write_bytes(raw)
        with self.assertRaises(ValueError):
            b.review(path, b.digest(raw), path, b.digest(raw), self.root, NOW)
        with self.assertRaises(ValueError):
            with b.pinned_metadata(path, b.digest(raw)):
                parent.rename(self.root / "old-metadata")
                parent.mkdir()
                path.write_bytes(raw)

    def test_strict_metadata_and_reused_content(self):
        for raw in (b'{"a":1,"a":2}', b'{"a":NaN}', b'{"a":1.5}', '{"a":1}'.encode('utf-16'), b'\xff'):
            with self.assertRaises(ValueError):
                b.parse(raw)
        pair = self.inventory["pairs"][0]
        other = self.inventory["pairs"][1]
        other["postgres"].update(self.file("another-copy", (self.root / pair["postgres"]["file"]).read_bytes()))
        with self.assertRaises(ValueError):
            self.check()


if __name__ == "__main__":
    unittest.main()
