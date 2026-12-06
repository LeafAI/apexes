"""Regression tests for selected journal persistence-boundary diagnostics."""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import acquire_depth_evidence as acquisition
import qualify_paired_depth as paired
import review_depth_batch_boundaries as boundary
import review_depth_journal as journal
import review_depth_payload as payload
import test_review_depth_journal as fixtures
from test_qualify_paired_depth import instrument
from test_review_depth_payload import seal

SCRIPT = Path(__file__).with_name("review_depth_batch_boundaries.py")


def rebatch(rows, selection, bundle, sizes):
    """Rebuild intents from a chosen event partition before independent sealing."""
    events = bundle["events"]
    assert sum(sizes) == len(events)
    records = [rows[0]]
    offset = 0
    for index, count in enumerate(sizes):
        selected = events[offset:offset+count]
        invalid = sum(journal.depth(event, selection["symbol"])[2] for event in selected)
        records.extend([
            {"kind": "intent", "batch_index": index, "expected_count": count,
             "invalidations": invalid, "payload_sha256": "a"*64},
            {"kind": "commit", "batch_index": index},
        ])
        offset += count
    records.append(dict(rows[-1], committed_batches=len(sizes)))
    rows[:] = records
    bundle["dataset"]["collector_receipts"]["committed_batches"] = len(sizes)


def selected(market, sizes=None):
    rows, selection, bundle = fixtures.fixture(market)
    if sizes is not None:
        rebatch(rows, selection, bundle, sizes)
    seal(market, rows, selection, bundle)
    return rows, selection, bundle


def inspect(rows, selection, bundle):
    return boundary.inspect(bundle, fixtures.serialize(rows), selection,
                            instrument(selection["market"]))


class BoundaryTests(unittest.TestCase):
    def test_both_markets_exact_counts(self):
        for market in paired.MARKETS:
            with self.subTest(market=market):
                rows, selection, bundle = selected(market)
                result = inspect(rows, selection, bundle)["batch_boundaries"]
                self.assertEqual(result["batch_count"], 3)
                self.assertEqual(result["event_counts"],
                                 {"snapshot": 2, "increment": 3, "invalidation": 4})
                self.assertEqual(result["batch_size_histogram"], {"3": 3})
                self.assertEqual(result["batch_event_composition_counts"],
                                 {"snapshot+increment+invalidation": 2,
                                  "increment+invalidation": 1})
                self.assertEqual(result["by_boundary_position"]["across_batch"]
                                 ["observation_intervals"]["count"], 2)
                self.assertEqual(result["by_boundary_position"]["within_batch"]
                                 ["observation_intervals"]["count"], 6)

    def test_segment_crosses_persistence_boundary(self):
        rows, selection, bundle = selected("spot")
        result = inspect(rows, selection, bundle)["batch_boundaries"]
        self.assertEqual(result["segments"], [
            {"start_index": 1, "end_index_exclusive": 4, "first_batch_index": 0,
             "last_batch_index": 1, "batches_touched": 2, "cross_batch_increments": 1,
             "snapshot_sequence": 10, "final_sequence": 14, "increments": 2},
            {"start_index": 6, "end_index_exclusive": 8, "first_batch_index": 2,
             "last_batch_index": 2, "batches_touched": 1, "cross_batch_increments": 0,
             "snapshot_sequence": 20, "final_sequence": 22, "increments": 1},
        ])
        self.assertEqual(result["by_boundary_position"]["across_batch"]["native_relation_counts"],
                         {"overlap": 0, "adjacent": 1, "numeric_gap": 0})

    def test_invalidation_groups_across_batches(self):
        rows, selection, bundle = selected("spot", [5, 4])
        result = inspect(rows, selection, bundle)["batch_boundaries"]
        self.assertEqual(result["invalidation_groups"], [
            {"start_index": 0, "end_index_exclusive": 1, "first_batch_index": 0,
             "last_batch_index": 0, "batches_touched": 1, "invalidations": 1},
            {"start_index": 4, "end_index_exclusive": 6, "first_batch_index": 0,
             "last_batch_index": 1, "batches_touched": 2, "invalidations": 2},
            {"start_index": 8, "end_index_exclusive": 9, "first_batch_index": 1,
             "last_batch_index": 1, "batches_touched": 1, "invalidations": 1},
        ])
        self.assertEqual(result["by_boundary_position"]["across_batch"]["transitions"]
                         ["between_invalidations"], 1)

    def test_every_event_is_its_own_batch(self):
        rows, selection, bundle = selected("spot", [1]*9)
        result = inspect(rows, selection, bundle)["batch_boundaries"]
        self.assertEqual(result["batch_size_histogram"], {"1": 9})
        self.assertEqual(result["batch_event_composition_counts"],
                         {"snapshot": 2, "increment": 3, "invalidation": 4})
        self.assertEqual(result["within_batch_observation_spans"]["sum_ns"], 0)
        self.assertEqual(result["by_boundary_position"]["within_batch"]
                         ["observation_intervals"]["count"], 0)
        self.assertEqual(result["by_boundary_position"]["across_batch"]
                         ["observation_intervals"]["count"], 8)
        self.assertEqual(sum(s["cross_batch_increments"] for s in result["segments"]), 3)

    def test_single_batch_no_crossings(self):
        rows, selection, bundle = selected("spot", [9])
        result = inspect(rows, selection, bundle)["batch_boundaries"]
        across = result["by_boundary_position"]["across_batch"]
        self.assertEqual(across["observation_intervals"]["count"], 0)
        self.assertIsNone(across["observation_intervals"]["min_ns"])
        self.assertEqual(across["numeric_sequence_advance"], "0")
        self.assertTrue(all(s["batches_touched"] == 1 for s in result["segments"]))

    def test_all_partitions_of_nine_events(self):
        # Every possible boundary subset must conserve native and time totals.
        for mask in range(256):
            sizes = []
            start = 0
            for i in range(1, 9):
                if mask & (1 << (i-1)):
                    sizes.append(i-start)
                    start = i
            sizes.append(9-start)
            rows, selection, bundle = selected("spot", sizes)
            result = inspect(rows, selection, bundle)
            stats = result["batch_boundaries"]["by_boundary_position"]
            self.assertEqual(sum(int(v["numeric_sequence_advance"]) for v in stats.values()), 6)
            self.assertEqual(sum(v["observation_intervals"]["sum_ns"] for v in stats.values()),
                             result["observation_support"]["recorded_span_ns"])

    def test_equal_timestamp_across_batch(self):
        rows, selection, bundle = selected("spot")
        bundle["events"][3]["Depth"]["timestamp"] = bundle["events"][2]["Depth"]["timestamp"]
        seal("spot", rows, selection, bundle)
        result = inspect(rows, selection, bundle)["batch_boundaries"]
        self.assertEqual(result["by_boundary_position"]["across_batch"]
                         ["observation_intervals"]["zero_count"], 1)

    def test_perpetual_numeric_gap_is_not_missing_frame(self):
        rows, selection, bundle = selected("usd_m_perpetual")
        bundle["events"][3]["Depth"]["source_range"]["first"] = 14
        seal("usd_m_perpetual", rows, selection, bundle)
        result = inspect(rows, selection, bundle)["batch_boundaries"]
        across = result["by_boundary_position"]["across_batch"]
        self.assertEqual(across["native_relation_counts"]["numeric_gap"], 1)
        self.assertEqual(across["numeric_labels_between_prior_and_range"], "1")
        self.assertFalse(result["numeric_gaps_are_missing_frames"])

    def test_invalid_native_link_refused(self):
        rows, selection, bundle = selected("spot")
        bundle["events"][3]["Depth"]["source_range"]["first"] = 14
        with self.assertRaises(ValueError):
            inspect(rows, selection, bundle)

    def test_payload_validation_precedes_diagnostics(self):
        rows, selection, bundle = selected("spot")
        rows[1]["payload_sha256"] = "0"*64
        with patch.object(boundary, "diagnostics") as diagnostic:
            with self.assertRaises(ValueError):
                inspect(rows, selection, bundle)
            diagnostic.assert_not_called()

    def test_independent_reconciliation_refuses_altered_counts(self):
        rows, selection, bundle = selected("spot")
        raw = fixtures.serialize(rows)
        result = payload.inspect(bundle, raw, selection, instrument("spot"))
        for key in ("event_count", "committed_batches", "segment_count", "gap_count"):
            altered = deepcopy(result)
            altered[key] += 1
            with self.subTest(key=key), self.assertRaises(ValueError):
                boundary.diagnostics(bundle["events"], raw, selection, altered)

    def test_independent_reconciliation_refuses_altered_support(self):
        rows, selection, bundle = selected("spot")
        raw = fixtures.serialize(rows)
        result = payload.inspect(bundle, raw, selection, instrument("spot"))
        support = result["observation_support"]
        support["native_range_diagnostics"]["sum_native_range_width"] = "999"
        with self.assertRaisesRegex(ValueError, "numeric partition"):
            boundary.diagnostics(bundle["events"], raw, selection, result)

    def test_batch_size_refusal(self):
        rows, selection, bundle = selected("spot")
        with patch.object(journal, "MAX_BATCH_EVENTS", 2), self.assertRaises(ValueError):
            inspect(rows, selection, bundle)

    def test_invalidations_count_refusal(self):
        rows, selection, bundle = selected("spot")
        rows[1]["invalidations"] = 0
        with self.assertRaises(ValueError):
            inspect(rows, selection, bundle)

    def test_input_is_not_mutated(self):
        rows, selection, bundle = selected("spot")
        before = deepcopy((rows, selection, bundle))
        inspect(rows, selection, bundle)
        self.assertEqual((rows, selection, bundle), before)


class SelectedTests(unittest.TestCase):
    def setUp(self):
        self.builder = fixtures.PairedTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)
        self.builder.build(seal)

    def test_selected_pair_deterministic_offline(self):
        with patch.object(acquisition.depth_capture_process.subprocess, "Popen") as run:
            result = boundary.verify(self.builder.root, self.builder.selected)
            run.assert_not_called()
        self.assertEqual(result, boundary.verify(self.builder.root, self.builder.selected))
        self.assertTrue(result["retained_batch_boundary_accounting_verified"])
        self.assertTrue(result["batch_payload_hashes_recomputed"])
        for field in ("upstream_completeness_verified", "independently_attested",
                      "deployment_authorized", "persistence_latency_verified",
                      "batch_atomicity_independently_attested", "replay_executed"):
            self.assertIs(result[field], False)

    def test_wrong_selection_digest_refused(self):
        with self.assertRaises(ValueError):
            boundary.verify(self.builder.root, "0"*64)

    def test_cross_market_replacement_refused(self):
        original = boundary.inspect
        def replace(bundle, raw, selection, selected_instrument):
            result = original(bundle, raw, selection, selected_instrument)
            if selection["market"] == "usd_m_perpetual":
                path = self.builder.root/"spot"/"qualified.json"
                replacement = path.with_name("replacement")
                replacement.write_bytes(path.read_bytes())
                os.replace(replacement, path)
            return result
        with patch.object(boundary, "inspect", replace), self.assertRaises(ValueError):
            boundary.verify(self.builder.root, self.builder.selected)

    def test_cli_no_partial_report_and_redacted_error(self):
        cmd = [sys.executable, "-B", str(SCRIPT), str(self.builder.root), "--sha256"]
        good = subprocess.run(cmd+[self.builder.selected], capture_output=True, check=True)
        self.assertEqual(json.loads(good.stdout),
                         boundary.verify(self.builder.root, self.builder.selected))
        bad = subprocess.run(cmd+["0"*64], capture_output=True)
        self.assertEqual(bad.returncode, 1)
        self.assertEqual(bad.stdout, b"")
        self.assertEqual(bad.stderr, b"Paired depth batch boundary review refused\n")


if __name__ == "__main__":
    unittest.main()
