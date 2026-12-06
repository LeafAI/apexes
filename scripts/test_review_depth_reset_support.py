"""Synthetic endpoint comparison and selected reset evidence regressions."""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import acquire_depth_evidence as acquisition
import review_depth_book as book
import review_depth_grid as grid
import review_depth_inventory as inventory
import review_depth_reset_support as reset
import test_review_depth_journal as fixtures
from test_qualify_paired_depth import instrument
from test_review_depth_book import populated, row
from test_review_depth_payload import seal

SCRIPT = Path(reset.__file__)


def validated(events, selection, selected):
    reconstructed = book.reconstruct(events, selection)
    aligned = grid.inspect_grid(events, selection, selected, reconstructed)
    conserved = inventory.inventory(events, selection, selected, reconstructed, aligned)
    # Segment and gap inventory comes from the independently reconstructed
    # retained journal, not from the reset diagnostic itself.
    chain = reset.journal.Segments(selection["market"])
    for index, event in enumerate(events):
        value, stamp, invalid = reset.journal.depth(event, selection["symbol"])
        chain.add(index, value, stamp, invalid)
    segmentation = chain.finish()
    return {"book": reconstructed, "inventory": conserved,
            "segment_count": len(segmentation["segments"]),
            "gap_count": len(segmentation["gaps"])}


def diagnose(events, selection, selected=None):
    selected = selected or instrument(selection["market"])
    return reset.diagnostics(events, selection, selected, validated(events, selection, selected))


class EndpointTests(unittest.TestCase):
    def test_all_five_classes_and_exact_conservation(self):
        result = reset.compare({1: 2, 2: 3, 3: 4, 4: 5},
                               {2: 3, 3: 7, 4: 1, 5: 9})
        self.assertEqual(result["price_level_classes"], dict.fromkeys(reset.CLASSES, 1))
        self.assertEqual(result["before"], {"levels": 4, "lots": "14", "tick_lots": "40"})
        self.assertEqual(result["after"], {"levels": 4, "lots": "20", "tick_lots": "76"})
        self.assertEqual(result["shared_price_minimum_lots"], "8")
        self.assertEqual(result["before_minus_common_lots"], "6")
        self.assertEqual(result["after_minus_common_lots"], "12")
        self.assertEqual(result["shared_price_minimum_tick_lots"], "22")
        self.assertEqual(result["before_minus_common_tick_lots"], "18")
        self.assertEqual(result["after_minus_common_tick_lots"], "54")

    def test_disjoint_endpoints(self):
        result = reset.compare({10: 4}, {11: 3})
        self.assertEqual(result["shared_price_minimum_lots"], "0")
        self.assertEqual(result["price_level_classes"]["removed"], 1)
        self.assertEqual(result["price_level_classes"]["introduced"], 1)

    def test_identical_endpoint_is_not_continuity(self):
        result = reset.compare({10: 4}, {10: 4})
        self.assertEqual(result["shared_price_minimum_lots"], "4")
        self.assertEqual(result["before_minus_common_lots"], "0")
        self.assertEqual(result["after_minus_common_lots"], "0")
        self.assertEqual(result["price_level_classes"]["unchanged"], 1)

    def test_exact_large_units(self):
        price, old = 10**50+1, 10**50+2
        result = reset.compare({price: old}, {price: old+1})
        self.assertEqual(result["shared_price_minimum_tick_lots"], str(price*old))
        self.assertEqual(result["after_minus_common_tick_lots"], str(price))

    def test_invalid_levels_refused(self):
        for before, after in (({0: 1}, {}), ({1: -1}, {}), ({1: 0}, {}),
                              ({1: 1.5}, {}), ({True: 1}, {}), ({1: True}, {})):
            with self.subTest(before=before), self.assertRaises(ValueError):
                reset.compare(before, after)

    def test_aggregation_multiple_pairs(self):
        totals = reset.Totals()
        totals.add(reset.compare({1: 3}, {1: 2, 2: 4}))
        totals.add(reset.compare({2: 4}, {3: 1}))
        result = totals.report()
        self.assertEqual(result["pairs"], 2)
        self.assertEqual(result["before"]["lots"], "7")
        self.assertEqual(result["after"]["lots"], "7")
        self.assertEqual(result["shared_price_minimum_lots"], "2")
        self.assertEqual(result["before_minus_common_lots"], "5")
        self.assertEqual(result["after_minus_common_lots"], "5")

    def test_empty_aggregate_is_explicit(self):
        result = reset.Totals().report()
        self.assertEqual(result["pairs"], 0)
        self.assertEqual(result["before"], {"levels": 0, "lots": "0", "tick_lots": "0"})
        self.assertEqual(result["price_level_classes"], dict.fromkeys(reset.CLASSES, 0))

    def test_corrupt_aggregate_rejected(self):
        for key in ("levels", "lots", "tick_lots"):
            totals = reset.Totals()
            totals.add(reset.compare({1: 2}, {1: 1}))
            totals.before[key] += 1
            with self.subTest(key=key), self.assertRaises(ValueError):
                totals.report()


class ResetTests(unittest.TestCase):
    def setUp(self):
        _, self.selection, self.bundle = populated()
        self.events = self.bundle["events"]

    def test_both_markets(self):
        for market in ("spot", "usd_m_perpetual"):
            _, selection, bundle = populated(market)
            with self.subTest(market=market):
                result = diagnose(bundle["events"], selection)
                self.assertEqual(result["gap_groups"], {"leading": 1, "paired": 1, "trailing": 1})
                bids = result["by_side"]["bids"]
                self.assertEqual(bids["before"]["lots"], "11000")
                self.assertEqual(bids["after"]["lots"], "1000")
                self.assertEqual(bids["unpaired_discarded"]["lots"], "2000")
                self.assertEqual(bids["price_level_classes"]["removed"], 2)
                self.assertEqual(bids["price_level_classes"]["introduced"], 1)
                self.assertEqual(result["examples"][0]["recovery_event_index"], 6)
                self.assertEqual(result["examples"][0]["last_valid_to_snapshot_ns"], 3)
                self.assertEqual(result["examples"][0]["first_invalidation_to_snapshot_ns"], 2)

    def test_recovered_snapshot_not_subsequent_delta(self):
        result = diagnose(self.events, self.selection)
        self.assertEqual(result["by_side"]["asks"]["after"]["lots"], "2000")
        self.assertEqual(result["by_side"]["asks"]["unpaired_discarded"]["lots"], "3000")

    def test_open_terminal_segment_not_discarded(self):
        result = diagnose(self.events[:-1], self.selection)
        self.assertEqual(result["gap_groups"], {"leading": 1, "paired": 1, "trailing": 0})
        self.assertEqual(result["by_side"]["bids"]["unpaired_discarded"]["lots"], "0")

    def test_no_paired_gap_has_null_duration_extrema(self):
        result = diagnose(self.events[:4], self.selection)
        self.assertEqual(result["gap_groups"], {"leading": 1, "paired": 0, "trailing": 0})
        self.assertEqual(result["examples"], [])
        self.assertEqual(result["last_valid_to_snapshot_ns"]["count"], 0)
        self.assertIsNone(result["last_valid_to_snapshot_ns"]["min_ns"])

    def test_initial_snapshot_without_leading_gap(self):
        result = diagnose(self.events[1:], self.selection)
        self.assertEqual(result["gap_groups"], {"leading": 0, "paired": 1, "trailing": 1})

    def test_recovered_overlap(self):
        self.events[6]["Depth"].update(bids=[row(99, 3)], asks=[row(102, 4)])
        result = diagnose(self.events, self.selection)
        bids = result["by_side"]["bids"]
        self.assertEqual(bids["shared_price_minimum_lots"], "3000")
        self.assertEqual(bids["price_level_classes"]["decreased"], 1)
        self.assertEqual(result["by_side"]["asks"]["price_level_classes"]["unchanged"], 1)

    def test_selected_lot_grid(self):
        selected = instrument("spot")
        selected["lot_size"] = "0.01"
        result = diagnose(self.events, self.selection, selected)
        self.assertEqual(result["by_side"]["bids"]["before"]["lots"], "1100")
        self.assertEqual(result["by_side"]["bids"]["after"]["lots"], "100")

    def test_equal_observation_times_not_inferred_outage(self):
        for event in self.events:
            event["Depth"]["timestamp"] = fixtures.at(0)
        result = diagnose(self.events, self.selection)
        self.assertEqual(result["last_valid_to_snapshot_ns"]["sum_ns"], 0)
        self.assertFalse(result["gap_duration_measures_exchange_outage"])

    def test_independent_inventory_and_gap_counts_required(self):
        selected = instrument("spot")
        original = validated(self.events, self.selection, selected)
        for mutate in (
            lambda r: r.update(gap_count=9),
            lambda r: r.update(segment_count=9),
            lambda r: r["book"].update(normalized_level_rows=99),
            lambda r: r["inventory"]["by_side"]["bids"].update(reset_closed_segments=99),
            lambda r: r["inventory"]["by_side"]["asks"]["discarded_at_reset"].update(lots="99"),
        ):
            copy = deepcopy(original)
            mutate(copy)
            with self.assertRaises(ValueError):
                reset.diagnostics(self.events, self.selection, selected, copy)

    def test_budgets(self):
        selected = instrument("spot")
        original = validated(self.events, self.selection, selected)
        for key, value in (("MAX_EVENTS", 8), ("MAX_TOTAL_LEVELS", 1)):
            with patch.object(book, key, value), self.assertRaisesRegex(ValueError, "budget"):
                reset.diagnostics(self.events, self.selection, selected, original)

    def test_diagnostic_does_not_mutate_source(self):
        original = deepcopy(self.events)
        diagnose(self.events, self.selection)
        self.assertEqual(self.events, original)


class SelectionTests(unittest.TestCase):
    def setUp(self):
        self.builder = fixtures.PairedTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)

    def test_pair_selected_and_claim_ceiling(self):
        self.builder.build(seal)
        with patch.object(acquisition.depth_capture_process.subprocess, "Popen") as run:
            result = reset.verify(self.builder.root, self.builder.selected)
            run.assert_not_called()
        self.assertEqual(result, reset.verify(self.builder.root, self.builder.selected))
        self.assertTrue(result["selected_reset_endpoint_accounting_verified"])
        self.assertTrue(result["selected_inventory_conservation_verified"])
        for market in result["markets"]:
            for key in ("endpoint_overlap_proves_order_identity",
                        "endpoint_difference_proves_order_flow",
                        "gap_duration_measures_exchange_outage"):
                self.assertFalse(market["reset_support"][key])
        for key in ("original_exchange_frames_verified", "continuous_market_coverage_verified",
                    "market_order_flow_inferred", "cross_market_inventory_aggregated",
                    "deployment_authorized"):
            self.assertFalse(result[key])

    def test_incorrect_digest(self):
        self.builder.build(seal)
        with self.assertRaises(ValueError):
            reset.verify(self.builder.root, "0"*64)

    def test_payload_mismatch_refused(self):
        def mutate(market, rows, selection, bundle):
            seal(market, rows, selection, bundle)
            if market == "usd_m_perpetual":
                rows[1]["payload_sha256"] = "0"*64
        self.builder.build(mutate)
        with self.assertRaisesRegex(ValueError, "batch payload"):
            reset.verify(self.builder.root, self.builder.selected)

    def test_replaced_selected_file_refused(self):
        self.builder.build(seal)
        original = reset.inspect

        def replace(bundle, raw, selection, selected):
            result = original(bundle, raw, selection, selected)
            if selection["market"] == "usd_m_perpetual":
                path = self.builder.root/"spot"/"qualified.json"
                new = path.with_name("replacement")
                new.write_bytes(path.read_bytes())
                os.replace(new, path)
            return result

        with patch.object(reset, "inspect", replace), self.assertRaises(ValueError):
            reset.verify(self.builder.root, self.builder.selected)

    def test_cli_no_partial_json(self):
        self.builder.build(seal)
        command = [sys.executable, "-B", str(SCRIPT), str(self.builder.root), "--sha256"]
        good = subprocess.run(command+[self.builder.selected], capture_output=True, check=True)
        self.assertEqual(json.loads(good.stdout), reset.verify(self.builder.root, self.builder.selected))
        bad = subprocess.run(command+["0"*64], capture_output=True)
        self.assertEqual((bad.returncode, bad.stdout), (1, b""))
        self.assertEqual(bad.stderr, b"Paired depth reset support review refused\n")


if __name__ == "__main__":
    unittest.main()
