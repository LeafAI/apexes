"""Offline contract and adversarial tests for the combined evidence index."""
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import review_jetstream_qualification_index as index
import review_jetstream_recovery_suite as suite
import review_jetstream_failover_campaign as campaign
from test_review_jetstream_recovery_suite import fixture as synthetic_fixture
from test_review_jetstream_failover_campaign import records as external_records

SCRIPT = Path(__file__).with_name("review_jetstream_qualification_index.py")


def encode(value):
    return (json.dumps(value, sort_keys=True) + "\n").encode()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def write(path, value):
    raw = encode(value)
    path.write_bytes(raw)
    return sha(raw)


class IndexTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.synthetic_dir = self.root / index.SYNTHETIC_DIR
        self.synthetic_dir.mkdir()
        self.synthetic = synthetic_fixture()
        self.external = [external_records(1, 0, 1, 2),
                         external_records(2, 1, 2, 0)]
        self.roles = suite.ROLES
        self.index_value = None

    def write_selection(self):
        synthetic_digests = {
            role: write(self.synthetic_dir / suite.FILES[role], self.synthetic[role])
            for role in self.roles
        }
        synth_digest = write(self.synthetic_dir / suite.MANIFEST, {
            "schema_version": 1,
            "kind": "selected_synthetic_jetstream_recovery_suite",
            "sha256": synthetic_digests,
        })
        entries = []
        for ordinal, rows in enumerate(self.external, 1):
            directory = self.root / f"batch-{(ordinal-1)//3+1:02d}" / f"run-{ordinal:02d}"
            directory.mkdir(parents=True, exist_ok=True)
            digests = {name: write(directory / name, row)
                       for name, row in zip(campaign.external.RECORDS, rows)}
            entries.append({"ordinal": ordinal, "sha256": digests})
        ext_digest = write(self.root / campaign.MANIFEST, {
            "schema_version": 1,
            "kind": "selected_external_jetstream_campaign",
            "runs": entries,
        })
        self.index_value = {
            "schema_version": 1,
            "kind": "selected_jetstream_qualification_index",
            "sha256": {"synthetic_suite": synth_digest, "external_campaign": ext_digest},
        }
        return write(self.root / index.MANIFEST, self.index_value)

    def run_index(self):
        return index.selected(self.root, self.write_selection())

    def refuse(self, expected, pattern=None):
        errors = (OSError, ValueError, TypeError, KeyError)
        if pattern:
            with self.assertRaisesRegex(errors, pattern):
                index.selected(self.root, expected)
        else:
            with self.assertRaises(errors):
                index.selected(self.root, expected)

    def rewrite_index(self):
        return write(self.root / index.MANIFEST, self.index_value)

    def update_campaign(self, change):
        path = self.root / campaign.MANIFEST
        data = json.loads(path.read_bytes())
        change(data)
        self.index_value["sha256"]["external_campaign"] = write(path, data)
        return self.rewrite_index()

    def update_suite(self, change):
        path = self.synthetic_dir / suite.MANIFEST
        data = json.loads(path.read_bytes())
        change(data)
        self.index_value["sha256"]["synthetic_suite"] = write(path, data)
        return self.rewrite_index()

    def test_combined_selected_contracts(self):
        result = self.run_index()
        self.assertTrue(result["all_selected_record_bytes_verified"])
        self.assertTrue(result["all_selected_contracts_verified"])
        self.assertEqual(result["selected_file_count"], 14)
        self.assertEqual(result["selected_components"], self.index_value["sha256"])
        self.assertEqual(len(result["selected_synthetic_receipts"]), 5)
        self.assertEqual(len(result["selected_external_runs"]), 2)
        for claim in index.CLAIMS:
            self.assertIs(result[claim], False)
        data = result["recorded_coverage"]
        self.assertEqual(data["synthetic"]["replay_lengths_by_role"],
                         {"partition": 3, "python_tls": 3, "rust_tls": 3,
                          "crash": 5, "outage": 4})
        self.assertEqual(data["external"]["replay_lengths_by_selected_run"], [3, 3])
        self.assertTrue(data["synthetic"]["recorded_backpressure_refusal"])
        self.assertTrue(data["synthetic"]["recorded_complete_cluster_restart"])
        self.assertFalse(data["named_node_labels_are_cross_source_identity"])
        self.assertFalse(data["replay_sequences_are_shared_across_sources"])
        self.assertFalse(data["selection_is_execution_order"])

    def test_named_labels_are_not_merged_counts(self):
        rows = self.run_index()["recorded_coverage"]["named_target_coverage_by_source"]
        self.assertEqual(rows, [
            {"named_node": "node-0", "synthetic_isolation_count": 0,
             "synthetic_tls_isolation_count": 0, "external_restart_count": 1,
             "external_consumer_leader_restart_count": 1,
             "observed_in_both_source_classes": False},
            {"named_node": "node-1", "synthetic_isolation_count": 3,
             "synthetic_tls_isolation_count": 2, "external_restart_count": 1,
             "external_consumer_leader_restart_count": 1,
             "observed_in_both_source_classes": True},
            {"named_node": "node-2", "synthetic_isolation_count": 0,
             "synthetic_tls_isolation_count": 0, "external_restart_count": 0,
             "external_consumer_leader_restart_count": 0,
             "observed_in_both_source_classes": False},
        ])

    def test_missing_targets_remain_source_specific(self):
        gaps = self.run_index()["recorded_coverage"]["gap_inventory"]
        self.assertEqual(gaps["named_targets_without_synthetic_isolation"], ["node-0", "node-2"])
        self.assertEqual(gaps["named_targets_without_synthetic_tls_isolation"], ["node-0", "node-2"])
        self.assertEqual(gaps["named_targets_without_external_restart"], ["node-2"])
        self.assertEqual(gaps["named_targets_without_external_consumer_leader_restart"], ["node-2"])
        self.assertNotIn("synthetic_rust_tls_receipt_missing", gaps["selected_coverage_gaps"])
        self.assertIn("external_authenticated_tls_recovery", gaps["outside_selected_contracts"])

    def test_maximum_campaign_and_all_external_pairs(self):
        self.external = [external_records(i, target, survivor, survivor)
                         for i, (target, survivor) in enumerate(
                             ((0, 1), (0, 2), (1, 0), (1, 2), (2, 0), (2, 1)), 1)]
        result = self.run_index()
        self.assertEqual(result["selected_file_count"], 26)
        gaps = result["recorded_coverage"]["gap_inventory"]
        self.assertEqual(gaps["named_targets_without_external_restart"], [])
        self.assertEqual(gaps["external_unobserved_target_survivor_pairs"],
                         {"stream": [], "consumer": []})
        self.assertIn("synthetic_named_isolation_targets_missing", gaps["selected_coverage_gaps"])
        self.assertFalse(result["physical_multi_host_qualified"])

    def test_optional_rust_receipt_is_not_discovered(self):
        self.roles = suite.REQUIRED
        path = self.synthetic_dir / suite.FILES["rust_tls"]
        path.symlink_to("/nonexistent")
        result = self.run_index()
        self.assertEqual(result["selected_file_count"], 13)
        self.assertIn("synthetic_rust_tls_receipt_missing",
                      result["recorded_coverage"]["gap_inventory"]["selected_coverage_gaps"])

    def test_no_raw_identity_or_address_output(self):
        result = self.run_index()
        encoded = json.dumps(result)
        for manifest, before, after in self.external:
            for address in manifest["nodes"].values():
                self.assertNotIn(address, encoded)
            for identifier in before["broker_ids"].values():
                self.assertNotIn(identifier, encoded)
            for identifier in after["broker_ids_after"].values():
                self.assertNotIn(identifier, encoded)
        self.assertFalse(result["raw_server_ids_emitted"])
        self.assertFalse(result["raw_broker_addresses_emitted"])

    def test_wrong_index_hash(self):
        self.write_selection()
        self.refuse("a" * 64, "digest mismatch")
        self.refuse("not-a-digest", "invalid campaign digest")

    def test_index_schema_and_types(self):
        self.write_selection()
        original = deepcopy(self.index_value)
        for field, value in (("schema_version", True), ("schema_version", 2),
                             ("kind", "untrusted_summary"), ("extra", True)):
            with self.subTest(field=field, value=value):
                self.index_value = deepcopy(original)
                self.index_value[field] = value
                self.refuse(self.rewrite_index())
        for selection in ({}, {"synthetic_suite": "a"*64},
                          {"synthetic_suite": "a"*64, "external_campaign": "a"*64},
                          {"synthetic_suite": "A"*64, "external_campaign": "b"*64}):
            with self.subTest(selection=selection):
                self.index_value = deepcopy(original)
                self.index_value["sha256"] = selection
                self.refuse(self.rewrite_index())

    def test_duplicate_json_and_noninteger_refused(self):
        for raw in (b'{"schema_version":1,"schema_version":1}',
                    b'{"schema_version":1.0}', b'{"schema_version":NaN}',
                    b'\xff', b' ' * (index.MAX_MANIFEST + 1)):
            with self.subTest(raw=raw[:50]):
                (self.root / index.MANIFEST).write_bytes(raw)
                self.refuse(sha(raw))

    def test_component_manifest_digest_mismatch(self):
        expected = self.write_selection()
        (self.root / campaign.MANIFEST).write_bytes(b"{}")
        self.refuse(expected, "digest mismatch")

    def test_receipt_digest_mismatch_on_each_source(self):
        for path in (self.synthetic_dir / "partition.json",
                     self.root / "batch-01/run-01/qualification-evidence.json"):
            with self.subTest(path=path):
                expected = self.write_selection()
                path.write_bytes(b"{}")
                self.refuse(expected, "digest mismatch")

    def test_cross_source_duplicate_digest_refused_before_review(self):
        self.write_selection()
        synth = json.loads((self.synthetic_dir / suite.MANIFEST).read_bytes())
        expected = self.update_campaign(
            lambda data: data["runs"][0]["sha256"].update(
                {"qualification-evidence.json": synth["sha256"]["partition"]}))
        with patch.object(suite, "review_selection", side_effect=AssertionError("parsed early")):
            self.refuse(expected, "reused selected digest")

    def test_repeated_campaign_manifest_as_receipt_refused(self):
        self.write_selection()
        previous = self.index_value["sha256"]["external_campaign"]
        expected = self.update_suite(lambda data: data["sha256"].update({"partition": previous}))
        self.refuse(expected, "reused selected digest")

    def test_symlink_and_hardlink_refused(self):
        for method in ("symlink", "hardlink"):
            with self.subTest(method=method):
                expected = self.write_selection()
                path = self.synthetic_dir / "partition.json"
                alias = self.root / "alias"
                path.rename(alias)
                if method == "symlink":
                    path.symlink_to(alias)
                else:
                    os.link(alias, path)
                self.refuse(expected)
                path.unlink()
                alias.unlink()

    def test_fifo_refused_without_blocking(self):
        expected = self.write_selection()
        path = self.synthetic_dir / "partition.json"
        path.unlink()
        os.mkfifo(path)
        self.refuse(expected, "regular evidence")

    def test_selected_directory_symlink_refused(self):
        expected = self.write_selection()
        moved = self.root / "moved"
        self.synthetic_dir.rename(moved)
        self.synthetic_dir.symlink_to(moved, target_is_directory=True)
        self.refuse(expected)

    def test_external_leaves_pinned_before_synthetic_review(self):
        expected = self.write_selection()
        path = self.root / "batch-01/run-02/qualification-evidence.json"
        path.unlink()
        with patch.object(suite, "review_selection", side_effect=AssertionError("parsed early")):
            self.refuse(expected)

    def test_cross_source_mutation_detected_after_first_review(self):
        expected = self.write_selection()
        original = campaign.review_selection

        def mutate(*args):
            result = original(*args)
            path = self.synthetic_dir / "partition.json"
            path.write_bytes(path.read_bytes() + b" ")
            return result

        with patch.object(campaign, "review_selection", side_effect=mutate):
            self.refuse(expected, "changed")

    def test_cross_source_mutation_before_external_review(self):
        expected = self.write_selection()
        original = suite.review_selection

        def mutate(*args):
            result = original(*args)
            path = self.root / "batch-01/run-01/qualification-evidence.json"
            path.write_bytes(path.read_bytes() + b" ")
            return result

        with patch.object(suite, "review_selection", side_effect=mutate):
            self.refuse(expected, "changed")

    def test_malformed_component_contract_not_accepted_even_if_digest_matches(self):
        self.synthetic["partition"]["replayed_sequences"] = [1, 3]
        self.refuse(self.write_selection())
        self.synthetic = synthetic_fixture()
        self.external[0][2]["rust_worker_passed"] = False
        self.refuse(self.write_selection())

    def test_cli_refusal_is_no_partial_json_or_raw_error(self):
        expected = self.write_selection()
        args = [sys.executable, "-B", str(SCRIPT), "--root", str(self.root), "--sha256", expected]
        good = subprocess.run(args, capture_output=True, text=True, check=True)
        self.assertTrue(json.loads(good.stdout)["all_selected_contracts_verified"])
        self.assertEqual(good.stderr, "")
        (self.synthetic_dir / "partition.json").write_bytes(b"malformed")
        bad = subprocess.run(args, capture_output=True, text=True)
        self.assertEqual(bad.returncode, 1)
        self.assertEqual(bad.stdout, "")
        self.assertEqual(bad.stderr, "Selected JetStream qualification index review refused\n")

    def test_unselected_paths_ignored(self):
        (self.root / "unselected.json").symlink_to("/nonexistent")
        (self.synthetic_dir / "unselected.json").symlink_to("/nonexistent")
        self.assertTrue(self.run_index()["all_selected_contracts_verified"])

    def test_target_accounting_rejects_impossible_counts(self):
        expected = self.write_selection()
        original = campaign.review_selection

        def malformed(*args):
            result = original(*args)
            result["recorded_failover_coverage"]["restarted_node_counts"]["node-0"] = True
            return result

        with patch.object(campaign, "review_selection", side_effect=malformed):
            self.refuse(expected, "invalid recorded node count")


if __name__ == "__main__":
    unittest.main()
