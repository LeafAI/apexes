"""Regression coverage for the selected synthetic recovery suite."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import review_jetstream_recovery_suite as suite
from test_review_jetstream_drills import fixture as drill_fixture
from test_jetstream_crash import fixture as crash_fixture
from test_jetstream_cluster_outage import receipt as outage_fixture

SCRIPT = Path(__file__).with_name("review_jetstream_recovery_suite.py")


def encode(value):
    return (json.dumps(value, sort_keys=True) + "\n").encode()


def fixture():
    values = {role: drill_fixture(role) for role in suite.ROLES[:3]}
    values["crash"] = crash_fixture()
    values["outage"] = outage_fixture()
    return values


class SelectedSuite(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.values = fixture()

    def write(self, roles=suite.ROLES):
        selection = {}
        for role in roles:
            raw = encode(self.values[role])
            (self.root / suite.FILES[role]).write_bytes(raw)
            selection[role] = suite.drills.sha(raw)
        return self.manifest(selection)

    def manifest(self, selection):
        raw = encode({"schema_version": 1,
                      "kind": "selected_synthetic_jetstream_recovery_suite",
                      "sha256": selection})
        (self.root / suite.MANIFEST).write_bytes(raw)
        return suite.drills.sha(raw)

    def reject(self, digest, pattern=None):
        if pattern:
            with self.assertRaisesRegex((ValueError, OSError), pattern):
                suite.selected(self.root, digest)
        else:
            with self.assertRaises((ValueError, OSError)):
                suite.selected(self.root, digest)

    def test_complete_suite(self):
        result = suite.selected(self.root, self.write())
        self.assertEqual(result["selected_receipt_count"], 5)
        self.assertEqual(set(result["selected_sha256"]), set(suite.ROLES))
        self.assertTrue(result["all_selected_contracts_verified"])
        self.assertTrue(result["selected_receipt_bytes_verified"])
        for claim in suite.CLAIMS:
            self.assertIs(result[claim], False)
        coverage = result["recorded_coverage"]
        self.assertEqual(coverage["replay_lengths_by_role"],
                         {"partition": 3, "python_tls": 3, "rust_tls": 3,
                          "crash": 5, "outage": 4})
        self.assertEqual(coverage["named_isolation_counts"],
                         {"node-0": 0, "node-1": 3, "node-2": 0})
        self.assertEqual(coverage["named_tls_isolation_counts"],
                         {"node-0": 0, "node-1": 2, "node-2": 0})
        self.assertEqual(coverage["unobserved_named_isolation_targets"],
                         ["node-0", "node-2"])
        self.assertEqual(coverage["unobserved_named_tls_targets"],
                         ["node-0", "node-2"])
        self.assertEqual(coverage["tls_budget_margin_ms_by_role"],
                         {"python_tls": 54000, "rust_tls": 54000})
        for name in ("recorded_process_restart", "recorded_complete_cluster_restart",
                     "recorded_backpressure_refusal", "recorded_duplicate_suppression",
                     "recorded_unacked_redelivery",
                     "recorded_cross_account_denial_after_tls_reconnect"):
            self.assertIs(coverage[name], True)
        self.assertIs(coverage["sequence_numbers_are_shared_across_roles"], False)
        self.assertIs(coverage["named_nodes_are_shared_physical_hosts"], False)

    def test_required_roles_without_rust(self):
        digest = self.write(suite.REQUIRED)
        # Unselected files are not discovered or opened.
        (self.root / suite.FILES["rust_tls"]).symlink_to("/does-not-exist")
        result = suite.selected(self.root, digest)
        self.assertEqual(result["selected_receipt_count"], 4)
        coverage = result["recorded_coverage"]
        self.assertFalse(coverage["rust_tls_selected"])
        self.assertEqual(coverage["tls_client_roles_selected"], ["python_tls"])
        self.assertNotIn("rust_tls", result["recorded_observations"])

    def test_distinct_named_targets_and_exact_budget_boundary(self):
        self.values["partition"]["isolated_leader"] = "node-0"
        self.values["rust_tls"]["isolated_leader"] = "node-2"
        self.values["rust_tls"]["heal_convergence_ms"] = 60000
        self.values["python_tls"]["heal_convergence_ms"] = 0
        coverage = suite.selected(self.root, self.write())["recorded_coverage"]
        self.assertEqual(coverage["named_isolation_counts"],
                         dict.fromkeys(suite.drills.NODES, 1))
        self.assertEqual(coverage["unobserved_named_isolation_targets"], [])
        self.assertEqual(coverage["unobserved_named_tls_targets"], ["node-0"])
        self.assertEqual(coverage["tls_budget_margin_ms_by_role"],
                         {"python_tls": 60000, "rust_tls": 0})

    def test_distinct_recovery_observations(self):
        result = suite.selected(self.root, self.write())["recorded_observations"]
        self.assertEqual(result["crash"]["crash_count"], 2)
        self.assertEqual(result["crash"]["duplicate_publish_sequences"], [1, 3, 2, 5])
        self.assertEqual(result["outage"]["duplicate_publish_sequences"], [1, 3])
        self.assertEqual(result["outage"]["terminated_nodes"], list(suite.drills.NODES))
        self.assertEqual(result["crash"]["redelivered_sequence"], 3)
        self.assertEqual(result["outage"]["redelivered_sequence"], 3)
        self.assertNotIn("server_id", json.dumps(result))

    def test_each_required_role_cannot_be_omitted(self):
        for role in suite.REQUIRED:
            with self.subTest(role=role):
                self.reject(self.write(tuple(r for r in suite.ROLES if r != role)),
                            "unexpected selected roles")

    def test_extra_role_and_invalid_digest_refused(self):
        self.write()
        selection = {role: suite.drills.sha(encode(self.values[role]))
                     for role in suite.ROLES}
        for bad in (None, True, [], "A" * 64, "a" * 63, "g" * 64):
            with self.subTest(digest=bad):
                self.reject(self.manifest(dict(selection, crash=bad)), "invalid receipt digest")
        self.reject(self.manifest({**selection, "../other": "a" * 64}),
                    "unexpected selected roles")
        self.reject(self.manifest(dict(selection, outage=selection["crash"])),
                    "reused receipt digest")

    def test_manifest_schema_refusals(self):
        digest = self.write()
        base = json.loads((self.root / suite.MANIFEST).read_bytes())
        for key, value in (("schema_version", True), ("schema_version", 2),
                           ("kind", "other"), ("sha256", []), ("extra", 1)):
            with self.subTest(key=key, value=value):
                raw = encode(dict(base, **{key: value}))
                (self.root / suite.MANIFEST).write_bytes(raw)
                self.reject(suite.drills.sha(raw))
        self.reject(digest)

    def test_duplicate_json_keys_and_noninteger_manifest(self):
        for raw in (b'{"schema_version":1,"schema_version":1}',
                    b'{"schema_version":1.0}', b'{"schema_version":NaN}',
                    b'\xff'):
            with self.subTest(raw=raw):
                (self.root / suite.MANIFEST).write_bytes(raw)
                self.reject(suite.drills.sha(raw))

    def test_contracts_cannot_mask_invalid_member(self):
        changes = (("partition", "minority_publish_not_acknowledged", False),
                   ("python_tls", "cross_account_denied_after_reconnect", False),
                   ("rust_tls", "rust_adapter", False),
                   ("crash", "power_loss_qualified", True),
                   ("outage", "physical_multi_host_qualified", True))
        for role, key, value in changes:
            with self.subTest(role=role):
                self.values = fixture()
                self.values[role][key] = value
                self.reject(self.write())

    def test_roles_not_interchangeable(self):
        self.values["python_tls"], self.values["rust_tls"] = (
            self.values["rust_tls"], self.values["python_tls"])
        self.reject(self.write())

    def test_missing_and_tampered_selected_files(self):
        for role in suite.ROLES:
            with self.subTest(role=role):
                digest = self.write()
                path = self.root / suite.FILES[role]
                path.write_bytes(path.read_bytes() + b" ")
                self.reject(digest, "digest mismatch")
                path.unlink()
                self.reject(digest)

    def test_symlinks_and_hardlinks(self):
        for role in (*suite.ROLES, "manifest"):
            with self.subTest(role=role):
                digest = self.write()
                path = self.root / (suite.MANIFEST if role == "manifest" else suite.FILES[role])
                target = self.root / "other"
                path.rename(target)
                path.symlink_to(target)
                self.reject(digest)
                path.unlink()
                os.link(target, path)
                self.reject(digest)
                target.unlink()

    def test_fifo_refused_without_blocking(self):
        digest = self.write()
        path = self.root / suite.FILES["crash"]
        path.unlink()
        os.mkfifo(path)
        self.reject(digest)

    def test_bounds_and_empty_leaves(self):
        for role in suite.ROLES:
            for raw in (b"", b"x" * (suite.LIMITS[role] + 1)):
                with self.subTest(role=role, size=len(raw)):
                    self.write()
                    selection = {r: suite.drills.sha(encode(self.values[r]))
                                 for r in suite.ROLES}
                    (self.root / suite.FILES[role]).write_bytes(raw)
                    selection[role] = suite.drills.sha(raw)
                    self.reject(self.manifest(selection))
        raw = b"x" * (suite.MAX_MANIFEST + 1)
        (self.root / suite.MANIFEST).write_bytes(raw)
        self.reject(suite.drills.sha(raw))

    def test_every_leaf_pinned_before_parsing(self):
        digest = self.write()
        original = suite.parse_receipt
        path = self.root / suite.FILES["outage"]

        def mutate(role, raw, expected):
            if role == "partition":
                content = path.read_bytes()
                path.unlink()
                path.write_bytes(content)
            return original(role, raw, expected)

        with patch.object(suite, "parse_receipt", side_effect=mutate):
            self.reject(digest, "changed")

    def test_already_parsed_leaf_rechecked_at_exit(self):
        digest = self.write()
        original = suite.coverage

        def mutate(observed):
            path = self.root / suite.FILES["partition"]
            path.write_bytes(path.read_bytes() + b" ")
            return original(observed)

        with patch.object(suite, "coverage", side_effect=mutate):
            self.reject(digest, "changed")

    def test_manifest_rechecked_at_exit(self):
        digest = self.write()
        original = suite.coverage

        def mutate(observed):
            path = self.root / suite.MANIFEST
            path.write_bytes(path.read_bytes() + b" ")
            return original(observed)

        with patch.object(suite, "coverage", side_effect=mutate):
            self.reject(digest, "changed")

    def test_cli_success_and_refusal_are_separate(self):
        digest = self.write()
        command = [sys.executable, "-B", str(SCRIPT), "--root", str(self.root), "--sha256"]
        result = subprocess.run(command + [digest], capture_output=True, text=True, check=True)
        self.assertEqual(json.loads(result.stdout)["selected_receipt_count"], 5)
        self.assertEqual(result.stderr, "")
        result = subprocess.run(command + ["0" * 64], capture_output=True, text=True)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, "")
        self.assertEqual(result.stderr, "Selected synthetic JetStream recovery suite review refused\n")


if __name__ == "__main__":
    unittest.main()
