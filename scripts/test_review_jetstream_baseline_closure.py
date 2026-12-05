"""Selected baseline/recovery closure and cross-component lifetime regressions."""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import review_jetstream_baseline_closure as closure
import review_jetstream_baseline as baseline
import review_jetstream_qualification_index as index
import test_review_jetstream_qualification_index as fixtures
from test_review_jetstream_baseline import fixture
from jetstream_example_contract import ROOT, NETWORKS

SCRIPT = Path(__file__).with_name("review_jetstream_baseline_closure.py")
write = fixtures.write
sha = fixtures.sha


class ClosureTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.builder = fixtures.IndexTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)
        self.builder.root = self.root / "qualification"
        self.builder.root.mkdir()
        self.builder.synthetic_dir = self.builder.root / index.SYNTHETIC_DIR
        self.builder.synthetic_dir.mkdir()
        self.receipts = self.root / "baseline"
        self.receipts.mkdir()
        self.examples = self.root / "examples"
        self.examples.mkdir()
        for network in NETWORKS:
            (self.examples / network).mkdir()
        self.example_digests = {}
        for name in baseline.EXAMPLE_NAMES:
            raw = (ROOT / name).read_bytes()
            self.example(name).write_bytes(raw)
            self.example_digests[name] = sha(raw)
        self.values = {role: fixture(role, self.example_digests)
                       for role in baseline.ROLES}
        self.manifest = {}

    def example(self, name):
        if name == "accounts.conf":
            return self.examples / name
        return self.examples / name.split("-", 1)[0] / name

    def publish(self):
        digest = self.builder.write_selection()
        self.manifest = {
            "schema_version": 1,
            "kind": "selected_jetstream_baseline_closure",
            "qualification_sha256": digest,
            "baseline_sha256": {role: write(self.receipts / (role+".json"), value)
                                for role, value in self.values.items()},
            "example_sha256": dict(self.example_digests),
        }
        return self.rewrite()

    def rewrite(self):
        return write(self.root / closure.MANIFEST, self.manifest)

    def review(self):
        return closure.selected(self.root, self.publish())

    def reject(self, digest, pattern=None):
        errors = (ValueError, OSError, TypeError, KeyError)
        if pattern:
            with self.assertRaisesRegex(errors, pattern):
                closure.selected(self.root, digest)
        else:
            with self.assertRaises(errors):
                closure.selected(self.root, digest)

    def test_minimum_and_maximum_closure(self):
        self.builder.roles = index.suite.REQUIRED
        result = self.review()
        self.assertEqual(result["selected_file_count"], 27)
        self.assertEqual(result["baseline"]["selected_receipt_count"], 4)
        self.assertEqual(result["baseline"]["selected_example_count"], 9)
        self.assertEqual(result["baseline"]["expected_acl_denials"], 100)
        self.assertEqual(result["baseline"]["recorded_replay_lengths"],
                         {"baseline": 3, "replicas": 3})
        self.builder.roles = index.suite.ROLES
        from test_review_jetstream_failover_campaign import records
        self.builder.external = [records(i+1, i//2, (i//2+1+i%2)%3,
                                         (i//2+2-i%2)%3) for i in range(6)]
        result = self.review()
        self.assertEqual(result["selected_file_count"], 40)
        self.assertEqual(result["recovery"]["selected_file_count"], 26)

    def test_existing_index_output_preserved(self):
        result = self.review()
        self.assertEqual(result["recovery"], index.selected(
            self.builder.root, self.manifest["qualification_sha256"]))

    def test_claim_ceiling_and_redaction(self):
        result = self.review()
        for name in closure.CLAIMS:
            self.assertIs(result[name], False)
        self.assertFalse(result["selection_is_execution_order"])
        self.assertFalse(result["raw_server_ids_emitted"])
        self.assertFalse(result["raw_broker_addresses_emitted"])
        encoded = json.dumps(result)
        for rows in self.builder.external:
            for address in rows[0]["nodes"].values():
                self.assertNotIn(address, encoded)
            for identifier in rows[1]["broker_ids"].values():
                self.assertNotIn(identifier, encoded)
        self.assertNotIn("accounts.conf contents", encoded)

    def test_deterministic_review(self):
        digest = self.publish()
        self.assertEqual(closure.selected(self.root, digest),
                         closure.selected(self.root, digest))

    def test_wrong_outer_digest(self):
        self.publish()
        self.reject("0"*64, "digest mismatch")

    def test_manifest_shape_and_strict_numbers(self):
        self.publish()
        original = deepcopy(self.manifest)
        for key, value in (("schema_version", True), ("schema_version", 2),
                           ("kind", "other"), ("extra", 1),
                           ("qualification_sha256", "A"*64),
                           ("baseline_sha256", []), ("example_sha256", {})):
            with self.subTest(key=key, value=value):
                self.manifest = dict(original, **{key: value})
                self.reject(self.rewrite())
        for raw in (b'{"schema_version":1,"schema_version":1}',
                    b'{"schema_version":1.0}', b'{"x":NaN}', b'\xff',
                    b" "*(closure.MAX_MANIFEST+1)):
            (self.root / closure.MANIFEST).write_bytes(raw)
            self.reject(sha(raw))

    def test_missing_or_unknown_role(self):
        self.publish()
        for name in baseline.ROLES:
            original = self.manifest["baseline_sha256"].copy()
            del self.manifest["baseline_sha256"][name]
            self.reject(self.rewrite())
            self.manifest["baseline_sha256"] = original
        self.manifest["baseline_sha256"]["../unknown"] = "1"*64
        self.reject(self.rewrite())

    def test_duplicate_outer_digest(self):
        self.publish()
        self.manifest["baseline_sha256"]["acl"] = self.manifest["qualification_sha256"]
        self.reject(self.rewrite(), "repeated closure digest")

    def test_duplicate_nested_digest_before_review(self):
        self.publish()
        selected = json.loads((self.builder.synthetic_dir / index.suite.MANIFEST).read_bytes())
        self.manifest["baseline_sha256"]["baseline"] = selected["sha256"]["partition"]
        with patch.object(closure, "review_baseline", side_effect=AssertionError("reviewed early")):
            self.reject(self.rewrite(), "reused selected digest")

    def test_each_selected_example_digest_required(self):
        self.publish()
        for name in baseline.EXAMPLE_NAMES:
            path = self.example(name)
            old = path.read_bytes()
            path.write_bytes(old+b"\n")
            self.reject(self.rewrite(), "digest mismatch")
            path.write_bytes(old)

    def test_inconsistent_receipt_example_selection(self):
        self.values["acl"]["example_sha256"]["accounts.conf"] = "a"*64
        self.reject(self.publish(), "example selection mismatch")

    def test_rehashed_wrong_scope_refused(self):
        name = "mainnet-stream.json"
        path = self.example(name)
        value = json.loads(path.read_bytes())
        value["num_replicas"] = 3
        self.example_digests[name] = write(path, value)
        for role in ("scopes", "acl"):
            self.values[role]["example_sha256"] = dict(self.example_digests)
        self.reject(self.publish(), "unexpected stream field")

    def test_rehashed_wrong_acl_count_refused(self):
        self.values["acl"]["confirmed_denials"] = 99
        self.reject(self.publish(), "incomplete ACL denial count")

    def test_rehashed_bad_account_bytes(self):
        for raw in (b"\xff", b"test\x00data"):
            self.example("accounts.conf").write_bytes(raw)
            self.example_digests["accounts.conf"] = sha(raw)
            for role in ("scopes", "acl"):
                self.values[role]["example_sha256"] = dict(self.example_digests)
            self.reject(self.publish())

    def test_symlink_hardlink_fifo_refusal(self):
        digest = self.publish()
        path = self.receipts / "acl.json"
        raw = path.read_bytes()
        target = self.receipts / "unselected"
        target.write_bytes(raw)
        for mode in ("symlink", "hardlink", "fifo"):
            path.unlink()
            if mode == "symlink":
                path.symlink_to(target)
            elif mode == "hardlink":
                os.link(target, path)
            else:
                os.mkfifo(path)
            self.reject(digest)
            path.unlink()
            path.write_bytes(raw)

    def test_selected_directory_symlink_refused(self):
        digest = self.publish()
        original = self.root / "original"
        self.receipts.rename(original)
        self.receipts.symlink_to(original, target_is_directory=True)
        self.reject(digest)

    def test_all_leaves_pinned_before_first_receipt_review(self):
        digest = self.publish()
        (self.builder.synthetic_dir / index.suite.FILES["partition"]).unlink()
        with patch.object(closure, "review_baseline", side_effect=AssertionError("parsed early")):
            self.reject(digest)

    def test_same_bytes_replacement_during_recovery_refused(self):
        digest = self.publish()
        actual = index.review_selection
        def mutate(*args):
            result = actual(*args)
            target = self.example("testnet-stream.json")
            replacement = target.with_name("replacement")
            replacement.write_bytes(target.read_bytes())
            os.replace(replacement, target)
            return result
        with patch.object(index, "review_selection", side_effect=mutate):
            self.reject(digest, "changed")

    def test_recovery_mutation_during_baseline_refused(self):
        digest = self.publish()
        actual = closure.review_baseline
        def mutate(*args):
            result = actual(*args)
            path = self.builder.synthetic_dir / index.suite.FILES["partition"]
            path.write_bytes(path.read_bytes()+b" ")
            return result
        with patch.object(closure, "review_baseline", side_effect=mutate):
            self.reject(digest)

    def test_unselected_leaves_ignored(self):
        digest = self.publish()
        (self.receipts / "extra").symlink_to("/does-not-exist")
        self.assertTrue(closure.selected(self.root, digest)["all_selected_contracts_verified"])

    def test_cli_success_and_generic_refusal(self):
        digest = self.publish()
        command = [sys.executable, "-B", str(SCRIPT), "--root", str(self.root), "--sha256"]
        good = subprocess.run(command+[digest], capture_output=True, check=True)
        self.assertEqual(json.loads(good.stdout), closure.selected(self.root, digest))
        bad = subprocess.run(command+["0"*64], capture_output=True)
        self.assertEqual(bad.returncode, 1)
        self.assertEqual(bad.stdout, b"")
        self.assertNotIn(str(self.root).encode(), bad.stderr)


if __name__ == "__main__":
    unittest.main()
