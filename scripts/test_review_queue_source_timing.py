"""Selected tape/fill prefix diagnostics, including ambiguous equal timestamps."""
from copy import deepcopy
from fractions import Fraction as F
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import qualify_queue_calibration as base
import review_queue_calibration_numeric as numeric
import review_queue_source_closure as closure
import review_queue_source_timing as timing
import test_review_queue_source_closure as fixtures
from test_qualify_queue_calibration import FIXTURE, encode, fixture_report

ZERO = F(0)


def fraction(value):
    return F(int(value["numerator"]), int(value["denominator"]))


class PrefixTests(unittest.TestCase):
    def setUp(self):
        self.inputs = json.loads(FIXTURE.read_bytes())
        self.row = self.inputs["observations"][0]
        self.accepted = self.row["accepted_at"]
        self.end = self.row["observed_until"]
        self.sample = numeric.Sample("test", F(4), F(3), F(2), F(6))
        self.factor = F(1, 2)
        self.side = self.row["side"]
        self.limit = numeric.positive(self.row["limit_price"])

    def timestamp(self, n):
        # Known fixture starts at second 10 and ends at second 12.
        return "2026-01-01T00:00:10.%09dZ" % n

    def trade(self, n, quantity, side=None, price=None):
        return (base.timestamp(self.timestamp(n)), "not-emitted",
                side or ("Sell" if self.side == "Buy" else "Buy"),
                self.limit if price is None else price, F(quantity))

    def fill(self, n, quantity):
        return {"timestamp": self.timestamp(n), "quantity": str(quantity)}

    def rows(self, fills, trades, sample=None):
        return timing.prefix_rows(sample or self.sample, self.row, {"fills": fills},
                                  trades, self.factor)

    def test_exact_tied_timestamp_bounds(self):
        rows = self.rows([self.fill(2, 3)],
                         [self.trade(1, 1), self.trade(2, 3), self.trade(3, 2)])
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0], {"fill_rows": 1, "same_time_eligible_print_rows": 1,
            "elapsed_ns": 2, "observed": F(3), "strict_tape": F(1),
            "inclusive_tape": F(4), "strict_model": ZERO, "inclusive_model": F(3)})

    def test_same_time_multiple_fills_grouped(self):
        rows = self.rows([self.fill(2, 1), self.fill(2, 2)],
                         [self.trade(1, 1), self.trade(2, 1),
                          self.trade(2, 2), self.trade(3, 2)])
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["fill_rows"], 2)
        self.assertEqual(rows[0]["same_time_eligible_print_rows"], 2)
        self.assertEqual(rows[0]["observed"], F(3))

    def test_multiple_prefixes_consume_each_print_once(self):
        rows = self.rows([self.fill(1, 1), self.fill(3, 2)],
                         [self.trade(1, 2), self.trade(2, 2), self.trade(3, 2)])
        self.assertEqual([r["strict_tape"] for r in rows], [ZERO, F(4)])
        self.assertEqual([r["inclusive_tape"] for r in rows], [F(2), F(6)])
        self.assertEqual([r["inclusive_model"] for r in rows], [F(1), F(4)])

    def test_later_volume_does_not_erase_early_deficit(self):
        rows = self.rows([self.fill(1, 3)], [self.trade(2, 6)])
        summary = timing.Summary()
        summary.record(self.sample, rows, self.factor)
        result = summary.report()
        self.assertEqual(result["samples_above_inclusive_tape_prefix"], 1)
        self.assertEqual(result["samples_above_inclusive_model_prefix"], 1)
        self.assertEqual(fraction(result["maximum_tape_prefix_deficit_quantity"]), F(3))
        self.assertEqual(fraction(result["sum_predicted_horizon_fill_quantity"]), F(4))

    def test_no_fill_is_not_zero_time_fill(self):
        sample = numeric.Sample("zero", F(4), ZERO, F(2), F(6))
        rows = self.rows([], [self.trade(1, 6)], sample)
        self.assertEqual(rows, [])
        summary = timing.Summary()
        summary.record(sample, rows, self.factor)
        result = summary.report()
        self.assertEqual(result["samples_without_recorded_fills"], 1)
        self.assertIsNone(result["acceptance_to_first_recorded_fill_ns"]["minimum"])
        self.assertEqual(sum(result["tape_prefix_relations"].values()), 0)

    def test_ineligible_prints_excluded(self):
        wrong_price = self.limit + 1 if self.side == "Buy" else self.limit - 1
        rows = self.rows([self.fill(2, 3)],
                         [self.trade(1, 100, side=self.side),
                          self.trade(1, 100, price=wrong_price),
                          self.trade(2, 3), self.trade(3, 3)])
        self.assertEqual(rows[0]["strict_tape"], ZERO)
        self.assertEqual(rows[0]["inclusive_tape"], F(3))

    def test_sell_side_eligibility(self):
        self.side = self.row["side"] = "Sell"
        rows = self.rows([self.fill(2, 3)],
                         [self.trade(1, 100, price=self.limit-1),
                          self.trade(2, 3, price=self.limit+1), self.trade(3, 3)])
        self.assertEqual(rows[0]["inclusive_tape"], F(3))

    def test_model_caps_at_order_quantity(self):
        rows = self.rows([self.fill(3, 3)], [self.trade(1, 6)])
        self.assertEqual(rows[0]["strict_model"], F(4))
        self.assertEqual(rows[0]["inclusive_model"], F(4))

    def test_prefix_totals_must_match_horizon(self):
        with self.assertRaisesRegex(ValueError, "prefix totals"):
            self.rows([self.fill(2, 2)], [self.trade(1, 6)])
        with self.assertRaisesRegex(ValueError, "prefix totals"):
            self.rows([self.fill(2, 3)], [self.trade(1, 5)])

    def test_no_fill_after_horizon(self):
        with self.assertRaisesRegex(ValueError, "outside window"):
            self.rows([{"timestamp": "2026-01-01T01:00:00Z", "quantity": "3"}],
                      [self.trade(1, 6)])

    def test_relation_partition_and_degenerate_interval(self):
        for observed, expected in zip((1, 2, 3, 4, 5), timing.RELATIONS):
            self.assertEqual(timing.relation(F(observed), F(2), F(4)), expected)
        self.assertEqual(timing.relation(F(2), F(2), F(2)), "equal_strict_prefix")
        for args in ((0, 1, 2), (1, 2, 1), (1, -1, 2)):
            with self.assertRaises(ValueError):
                timing.relation(*map(F, args))

    def test_summary_refuses_inconsistent_observed_groups(self):
        summary = timing.Summary()
        with self.assertRaises(ValueError):
            summary.record(self.sample, [], self.factor)


class SourceTests(unittest.TestCase):
    def setUp(self):
        self.inputs = json.loads(FIXTURE.read_bytes())
        self.report = fixture_report(self.inputs)
        self.market, self.orders = fixtures.receipts(self.inputs)

    def run_diagnostics(self):
        closure.reconcile(self.inputs, self.report, self.market, self.orders)
        return timing.diagnostics(self.inputs, self.report, self.market, self.orders)

    def test_training_and_holdout_side_reconciliation(self):
        result = self.run_diagnostics()
        for name in timing.PARTITIONS:
            group = result["partitions"][name]
            self.assertEqual(group["overall"]["samples"], 2)
            timing.reconcile_groups(group["overall"], list(group["passive_side"].values()))
        self.assertEqual(result["partitions"]["training"]["overall"]["maker_fill_rows"], 2)
        self.assertEqual(result["partitions"]["holdout"]["overall"]["maker_fill_rows"], 1)
        self.assertFalse(result["alternative_holdout_factors_evaluated"])

    def test_equal_time_order_independent_of_fill_row_order(self):
        fills = self.orders["orders"][0]["fills"]
        first = deepcopy(fills[0])
        first.update(fill_id="split", quantity="0.125")
        fills[0]["quantity"] = "1.875"
        fills.insert(0, first)
        before = self.run_diagnostics()
        fills.reverse()
        self.assertEqual(before, self.run_diagnostics())
        group = before["partitions"]["training"]["overall"]
        self.assertEqual(group["maker_fill_rows"], 3)
        self.assertEqual(group["distinct_fill_timestamp_groups"], 2)

    def test_zero_fill_and_empty_side_cohort(self):
        result = self.run_diagnostics()
        group = result["partitions"]["holdout"]["overall"]
        self.assertEqual(group["samples_without_recorded_fills"], 1)
        empty = timing.Summary().report()
        self.assertEqual(empty["samples"], 0)
        self.assertEqual(fraction(empty["sum_order_quantity"]), ZERO)

    def test_earlier_fill_than_retained_print_is_diagnostic_not_refusal(self):
        row = self.inputs["observations"][0]
        self.orders["orders"][0]["fills"][0]["timestamp"] = "2026-01-01T00:00:10.000000001Z"
        self.assertGreater(base.timestamp(row["trades"][0]["timestamp"]),
                           base.timestamp(self.orders["orders"][0]["fills"][0]["timestamp"]))
        group = self.run_diagnostics()["partitions"]["training"]["overall"]
        self.assertGreaterEqual(group["samples_above_inclusive_tape_prefix"], 1)

    def test_no_identifier_or_absolute_time_disclosure(self):
        output = json.dumps(self.run_diagnostics())
        for row in self.inputs["observations"]:
            self.assertNotIn(json.dumps(row["order_id"]), output)
            self.assertNotIn(row["accepted_at"], output)
            for trade in row["trades"]:
                self.assertNotIn(json.dumps(trade["trade_id"]), output)
        for order in self.orders["orders"]:
            for fill in order["fills"]:
                self.assertNotIn(json.dumps(fill["fill_id"]), output)

    def test_side_count_mismatch_refused(self):
        group = self.run_diagnostics()["partitions"]["training"]
        group["passive_side"]["Buy"]["samples"] += 1
        with self.assertRaisesRegex(ValueError, "side cohort count"):
            timing.reconcile_groups(group["overall"], list(group["passive_side"].values()))

    def test_side_quantity_mismatch_refused(self):
        group = self.run_diagnostics()["partitions"]["training"]
        group["passive_side"]["Buy"]["sum_order_quantity"]["numerator"] = "999"
        with self.assertRaisesRegex(ValueError, "side cohort quantity"):
            timing.reconcile_groups(group["overall"], list(group["passive_side"].values()))


class SelectedTests(unittest.TestCase):
    def setUp(self):
        fixtures.SelectionTests.setUp(self)

    def write_marker(self):
        return fixtures.SelectionTests.write_marker(self)

    def test_selected_review_and_claim_ceiling(self):
        result = timing.review(self.root, self.digest)
        self.assertEqual(result["kind"], "queue_calibration_source_timing_review")
        self.assertTrue(result["selected_bytes_verified"])
        self.assertTrue(result["normalized_receipts_reconciled"])
        for claim in timing.CLAIMS:
            self.assertIs(result[claim], False)
            self.assertIs(result["coverage_diagnostics"][claim], False)

    def test_wrong_digest(self):
        with self.assertRaises(ValueError):
            timing.review(self.root, "0"*64)

    def test_no_diagnostic_before_source_validation(self):
        with patch.object(closure, "reconcile", side_effect=ValueError("bad source")):
            with patch.object(timing, "diagnostics") as diagnostic:
                with self.assertRaises(ValueError):
                    timing.review(self.root, self.digest)
                diagnostic.assert_not_called()

    def test_each_selected_file_mutation_refused(self):
        for name in ("market.json", "orders.json", "input.json", "report.json",
                     "source-selection.json", "selection.json"):
            path = self.root / name
            raw = path.read_bytes()
            original = timing.diagnostics
            def mutate(*args):
                result = original(*args)
                path.write_bytes(raw+b" ")
                return result
            with self.subTest(name=name), patch.object(timing, "diagnostics", mutate):
                with self.assertRaises(ValueError):
                    timing.review(self.root, self.digest)
            path.write_bytes(raw)

    def test_selected_symlink_hardlink_fifo_refused(self):
        path = self.root / "orders.json"
        original = self.root / "other"
        for mode in ("symlink", "hardlink", "fifo"):
            path.rename(original)
            if mode == "symlink":
                path.symlink_to(original)
            elif mode == "hardlink":
                path.hardlink_to(original)
            else:
                os.mkfifo(path)
            with self.subTest(mode=mode), self.assertRaises((ValueError, OSError)):
                timing.review(self.root, self.digest)
            path.unlink()
            original.rename(path)

    def test_cli_refusal_is_redacted_and_no_partial_json(self):
        args = [sys.executable, "-B", str(Path(timing.__file__)), str(self.root),
                "--sha256", self.digest]
        good = subprocess.run(args, capture_output=True, check=True)
        self.assertEqual(json.loads(good.stdout), timing.review(self.root, self.digest))
        (self.root / "orders.json").write_bytes(b"PRIVATE_MARKER")
        bad = subprocess.run(args, capture_output=True)
        self.assertEqual((bad.returncode, bad.stdout), (1, b""))
        self.assertEqual(bad.stderr, b"Queue calibration source timing review refused\n")


if __name__ == "__main__":
    unittest.main()
