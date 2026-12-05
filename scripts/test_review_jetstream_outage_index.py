"""Adversarial tests for versioned, cross-component outage qualification."""
from copy import deepcopy
import itertools
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import jetstream_outage_index_coverage as coverage
import review_jetstream_qualification_index as index
import review_jetstream_baseline_closure as closure
import review_jetstream_outage_campaign as campaign
import test_review_jetstream_qualification_index as old
import test_review_jetstream_baseline_closure as old_closure
from test_jetstream_outage_campaign import distinct_receipt

SCRIPT = Path(index.__file__)
NODES = coverage.NODES


def change_leader(state, role, leader):
    state[role]["leader"] = leader
    state[role]["followers"] = [node for node in NODES if node != leader]


def varied_receipt(n):
    row = distinct_receipt(n)
    for role, source, target in (
        ("stream", NODES[(n-1) % 3], NODES[n % 3]),
        ("consumer", NODES[n % 3], NODES[(n+1) % 3]),
    ):
        change_leader(row["before"]["state"], role, source)
        change_leader(row["after"]["recovered"], role, target)
        change_leader(row["after"]["final"], role, target)
    row["after"]["redelivered"]["deliveries"] = n + 1
    return row


def write_campaign(directory, rows):
    directory.mkdir(exist_ok=True)
    entries = [{"run": n, "sha256": old.write(directory / f"run-{n}.json", row)}
               for n, row in enumerate(rows, 1)]
    return old.write(directory / campaign.MANIFEST, {
        "schema_version": 1, "kind": "selected_jetstream_outage_campaign",
        "receipts": entries,
    })


def enable_v2(root, rows):
    path = root / index.MANIFEST
    value = json.loads(path.read_bytes())
    value["schema_version"] = 2
    value["sha256"]["outage_campaign"] = write_campaign(root / index.OUTAGE_DIR, rows)
    return old.write(path, value)


class V2Tests(unittest.TestCase):
    def setUp(self):
        self.builder = old.IndexTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)
        self.root = self.builder.root
        self.directory = self.root / index.OUTAGE_DIR
        self.builder.write_selection()
        self.rows = [varied_receipt(1), varied_receipt(2)]

    def publish(self):
        return enable_v2(self.root, self.rows)

    def read(self):
        return index.selected(self.root, self.publish())

    def reject(self, expected, pattern=None):
        errors = (OSError, ValueError, TypeError, KeyError)
        if pattern:
            with self.assertRaisesRegex(errors, pattern):
                index.selected(self.root, expected)
        else:
            with self.assertRaises(errors):
                index.selected(self.root, expected)

    def modify_manifest(self, change):
        path = self.root / index.MANIFEST
        value = json.loads(path.read_bytes())
        change(value)
        return old.write(path, value)

    def test_v1_unchanged_with_unselected_campaign(self):
        expected = self.builder.write_selection()
        write_campaign(self.directory, self.rows)
        # The unselected directory must not even be opened.
        (self.directory / "run-1.json").unlink()
        result = index.selected(self.root, expected)
        self.assertEqual(result["schema_version"], 1)
        self.assertEqual(result["selected_file_count"], 14)
        self.assertNotIn("selected_outage_receipts", result)
        self.assertNotIn("outage_campaign", result["recorded_coverage"])
        self.assertTrue(all(name not in result for name in coverage.CLAIMS))

    def test_v2_minimum_inventory_and_source_separation(self):
        result = self.read()
        self.assertEqual(result["schema_version"], 2)
        self.assertEqual(result["selected_file_count"], 17)
        self.assertEqual(len(result["selected_outage_receipts"]), 2)
        self.assertEqual(len(result["selected_synthetic_receipts"]), 5)
        self.assertEqual(len(result["selected_external_runs"]), 2)
        info = result["recorded_coverage"]["outage_campaign"]
        self.assertEqual(info["stream"]["before_named_leader_counts"],
                         dict(zip(NODES, (1, 1, 0))))
        self.assertEqual(info["stream"]["recovered_named_leader_counts"],
                         dict(zip(NODES, (0, 1, 1))))
        self.assertEqual(info["stream"]["recorded_named_leader_changes"], 2)
        self.assertEqual(info["stream"]["recorded_named_leader_transitions"]["node-0"]["node-1"], 1)
        self.assertEqual(info["recorded_redelivery_attempts_by_selection"], [2, 3])
        self.assertFalse(info["counts_are_additive_across_source_classes"])
        for claim in (*index.CLAIMS, *coverage.CLAIMS, *campaign.CLAIMS):
            self.assertIs(result[claim], False)
        self.assertIn("external_complete_cluster_outage",
                      result["recorded_coverage"]["gap_inventory"]["outside_selected_contracts"])

    def test_maximum_inventory(self):
        from test_review_jetstream_failover_campaign import records
        self.builder.external = [records(i+1, i//2, (i//2+1+i%2)%3,
                                         (i//2+2-i%2)%3) for i in range(6)]
        self.builder.write_selection()
        self.rows = [varied_receipt(i) for i in range(1, 5)]
        result = self.read()
        self.assertEqual(result["selected_file_count"], 31)
        self.assertEqual(result["recorded_coverage"]["outage_campaign"]["selected_run_count"], 4)

    def test_all_manifest_versions_have_exact_roles(self):
        for version in (False, True, 0, 3, "2", 2.0):
            self.publish()
            with self.subTest(version=version):
                self.reject(self.modify_manifest(lambda v: v.update(schema_version=version)))
        self.publish()
        self.reject(self.modify_manifest(lambda v: v.update(schema_version=1)))
        self.publish()
        self.reject(self.modify_manifest(lambda v: v["sha256"].pop("outage_campaign")))

    def test_missing_outage_manifest_or_leaf_pinned_before_review(self):
        for filename in (campaign.MANIFEST, "run-2.json"):
            expected = self.publish()
            (self.directory / filename).unlink()
            with patch.object(index.suite, "review_selection", side_effect=AssertionError("parsed early")):
                self.reject(expected)

    def test_duplicate_cross_source_digest_refused_before_review(self):
        expected = self.publish()
        path = self.directory / campaign.MANIFEST
        manifest = json.loads(path.read_bytes())
        suite_path = self.builder.synthetic_dir / index.suite.MANIFEST
        digest = json.loads(suite_path.read_bytes())["sha256"]["outage"]
        manifest["receipts"][0]["sha256"] = digest
        new_digest = old.write(path, manifest)
        expected = self.modify_manifest(lambda v: v["sha256"].update(outage_campaign=new_digest))
        with patch.object(index.suite, "review_selection", side_effect=AssertionError("parsed early")):
            self.reject(expected, "reused selected digest")

    def test_corrupt_leaf_and_malformed_contract(self):
        expected = self.publish()
        (self.directory / "run-1.json").write_bytes(b"{}")
        self.reject(expected, "digest mismatch")
        self.rows[0]["after"]["redelivered"]["deliveries"] = True
        self.reject(self.publish())

    def test_symlink_hardlink_fifo(self):
        for mode in ("symlink", "hardlink", "fifo"):
            expected = self.publish()
            path = self.directory / "run-1.json"
            alias = self.root / "alias"
            path.rename(alias)
            if mode == "symlink":
                path.symlink_to(alias)
            elif mode == "hardlink":
                path.hardlink_to(alias)
            else:
                os.mkfifo(path)
            self.reject(expected)
            path.unlink()
            alias.unlink()

    def test_outage_directory_symlink_refused(self):
        expected = self.publish()
        moved = self.root / "moved"
        self.directory.rename(moved)
        self.directory.symlink_to(moved, target_is_directory=True)
        self.reject(expected)

    def test_mutation_in_external_review_refused(self):
        expected = self.publish()
        original = index.campaign.review_selection
        def mutate(*args):
            result = original(*args)
            path = self.directory / "run-2.json"
            path.write_bytes(path.read_bytes() + b" ")
            return result
        with patch.object(index.campaign, "review_selection", side_effect=mutate):
            self.reject(expected, "changed")

    def test_mutation_in_last_review_refused(self):
        expected = self.publish()
        original = campaign.review_selection
        def mutate(*args):
            result = original(*args)
            path = self.builder.synthetic_dir / "partition.json"
            path.write_bytes(path.read_bytes() + b" ")
            return result
        with patch.object(campaign, "review_selection", side_effect=mutate):
            self.reject(expected, "changed")

    def test_unselected_paths_ignored_and_output_deterministic(self):
        expected = self.publish()
        (self.directory / "run-3.json").symlink_to("/not-a-file")
        # The directory mtime changes before the review, not during it.
        first = index.selected(self.root, expected)
        self.assertEqual(first, index.selected(self.root, expected))

    def test_cli_refuses_without_partial_result(self):
        expected = self.publish()
        args = [sys.executable, "-B", str(SCRIPT), "--root", str(self.root), "--sha256", expected]
        good = subprocess.run(args, capture_output=True, text=True, check=True)
        self.assertEqual(json.loads(good.stdout)["schema_version"], 2)
        (self.directory / "run-1.json").write_bytes(b"SECRET_TEST_MARKER")
        bad = subprocess.run(args, capture_output=True, text=True)
        self.assertEqual((bad.returncode, bad.stdout), (1, ""))
        self.assertEqual(bad.stderr, "Selected JetStream qualification index review refused\n")


class CoverageTests(unittest.TestCase):
    def setUp(self):
        self.value = campaign.summarize([varied_receipt(1), varied_receipt(2)])

    def test_transition_bounds_exhaustive_for_two_to_four_runs(self):
        # Prove the marginal bound by enumerating all possible small label assignments.
        for count in range(2, 5):
            observed = {}
            sequences = list(itertools.product(NODES, repeat=count))
            for a in sequences:
                for b in sequences:
                    key = (tuple(a.count(n) for n in NODES), tuple(b.count(n) for n in NODES))
                    changes = sum(x != y for x, y in zip(a, b))
                    lo, hi = observed.get(key, (count, 0))
                    observed[key] = min(lo, changes), max(hi, changes)
            for (before, after), bounds in observed.items():
                self.assertEqual(coverage.transition_bounds(dict(zip(NODES, before)),
                                  dict(zip(NODES, after)), count), bounds)

    def test_unobserved_pairs_not_claimed(self):
        result = coverage.summarize(self.value)
        self.assertIn(["node-2", "node-0"], result["stream"]["unobserved_distinct_named_leader_pairs"])
        self.assertNotIn(["node-0", "node-1"], result["stream"]["unobserved_distinct_named_leader_pairs"])
        self.assertIn("stream_distinct_named_leader_pairs_missing",
                      result["selected_contract_coverage_gaps"])

    def test_stationary_leaders_accounted_without_false_transition(self):
        value = campaign.summarize([distinct_receipt(1), distinct_receipt(2)])
        result = coverage.summarize(value)
        self.assertEqual(result["stream"]["recorded_named_leader_changes"], 0)
        self.assertEqual(result["stream"]["recorded_named_leader_transitions"]["node-0"]["node-0"], 2)
        self.assertEqual(len(result["stream"]["unobserved_distinct_named_leader_pairs"]), 6)

    def test_invalid_counts_claims_and_timing(self):
        for key, wrong in (
            ("selected_run_count", True), ("selected_run_count", 5),
            ("all_selected_bytes_verified", 1), ("all_selected_contracts_verified", False),
            ("selection_is_execution_order", True),
            ("stream_leader_changes", 0), ("consumer_leader_changes", 3),
            ("before_stream_leaders", {"node-0": 2}),
            ("recovered_stream_leaders", dict.fromkeys(NODES, 2)),
            ("redelivery_attempts", [2, True]), ("redelivery_attempts", [2]),
            ("redelivery_attempts", [1, 21]), ("minimum_quiescent_ns", 1),
            ("maximum_signal_dispatch_ns", -1),
            *((claim, True) for claim in campaign.CLAIMS),
        ):
            value = deepcopy(self.value)
            value[key] = wrong
            with self.subTest(key=key, wrong=wrong), self.assertRaises(ValueError):
                coverage.summarize(value)

    def test_matrix_source_target_and_diagonal_consistency(self):
        for transform in (
            lambda m: m.pop("node-0"),
            lambda m: m["node-0"].pop("node-1"),
            lambda m: m["node-0"].update({"node-1": True}),
            lambda m: m["node-0"].update({"node-1": 0}),
            lambda m: m["node-0"].update({"node-1": 0, "node-2": 1}),
            lambda m: (m["node-0"].update({"node-1": 0, "node-2": 1}),
                       m["node-1"].update({"node-2": 0, "node-1": 1})),
        ):
            value = deepcopy(self.value)
            transform(value["stream_leader_transitions"])
            with self.assertRaises(ValueError):
                coverage.summarize(value)


class ClosureV2Tests(unittest.TestCase):
    def setUp(self):
        self.builder = old_closure.ClosureTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)
        self.root = self.builder.root

    def publish(self):
        self.builder.publish()
        index_digest = enable_v2(self.root / "qualification",
                                 [varied_receipt(1), varied_receipt(2)])
        self.builder.manifest["qualification_sha256"] = index_digest
        return self.builder.rewrite()

    def test_closure_counts_and_claim_ceiling(self):
        expected = self.publish()
        result = closure.selected(self.root, expected)
        self.assertEqual(result["schema_version"], 2)
        self.assertEqual(result["selected_file_count"], 31)
        self.assertEqual(result["recovery"]["selected_file_count"], 17)
        self.assertEqual(result["recovery"], index.selected(self.root / "qualification",
                         self.builder.manifest["qualification_sha256"]))
        for claim in (*coverage.CLAIMS, *campaign.CLAIMS, *closure.CLAIMS):
            self.assertIs(result[claim], False)

    def test_outage_digest_cannot_reuse_baseline_receipt(self):
        self.publish()
        root = self.root / "qualification"
        path = root / index.OUTAGE_DIR / campaign.MANIFEST
        manifest = json.loads(path.read_bytes())
        manifest["receipts"][0]["sha256"] = self.builder.manifest["baseline_sha256"]["baseline"]
        digest = old.write(path, manifest)
        index_manifest = json.loads((root / index.MANIFEST).read_bytes())
        index_manifest["sha256"]["outage_campaign"] = digest
        self.builder.manifest["qualification_sha256"] = old.write(root / index.MANIFEST, index_manifest)
        expected = self.builder.rewrite()
        with patch.object(closure, "review_baseline", side_effect=AssertionError("parsed early")):
            with self.assertRaisesRegex(ValueError, "reused selected digest"):
                closure.selected(self.root, expected)

    def test_last_review_cannot_change_baseline(self):
        expected = self.publish()
        original = campaign.review_selection
        def mutate(*args):
            result = original(*args)
            path = self.root / "baseline/baseline.json"
            path.write_bytes(path.read_bytes() + b" ")
            return result
        with patch.object(campaign, "review_selection", side_effect=mutate):
            with self.assertRaisesRegex(ValueError, "changed"):
                closure.selected(self.root, expected)


if __name__ == "__main__":
    unittest.main()
