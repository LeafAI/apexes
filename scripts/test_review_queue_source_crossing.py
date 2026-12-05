"""Fixed-factor threshold crossing tests; synthetic evidence only."""
from copy import deepcopy
from fractions import Fraction as F
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import review_queue_source_crossing as crossing
import review_queue_source_closure as closure
import review_queue_calibration_numeric as numeric
import test_review_queue_source_closure as fixtures
import test_review_queue_source_timing as timing_tests
from test_qualify_queue_calibration import FIXTURE, fixture_report


class CrossingTests(unittest.TestCase):
    def setUp(self):
        self.fixture = timing_tests.PrefixTests()
        self.fixture.setUp()
        self.sample = self.fixture.sample
        self.row = self.fixture.row
        self.trade = self.fixture.trade
        self.fill = self.fixture.fill

    def times(self, fills, trades, sample=None, factor=F(1, 2)):
        return crossing.crossing_times(sample or self.sample, self.row,
                                       {"fills": fills}, trades, factor)

    def test_positive_half_and_full_crossings(self):
        observed, predicted, duration = self.times(
            [self.fill(2, 1), self.fill(4, 2)],
            [self.trade(1, 1), self.trade(3, 2), self.trade(5, 3)])
        self.assertEqual(observed, dict(first_positive=2, half_order=4, full_order=None))
        self.assertEqual(predicted, dict(first_positive=3, half_order=3, full_order=5))
        self.assertEqual(duration, 3_000_000_000)

    def test_equal_timestamp_groups(self):
        args = ([self.fill(2, 1), self.fill(2, 2)],
                [self.trade(2, 1), self.trade(2, 5)])
        observed, predicted, _ = self.times(*args)
        self.assertEqual(observed["half_order"], 2)
        self.assertEqual(predicted["full_order"], 2)
        self.assertEqual(crossing.outcome(observed["half_order"], predicted["half_order"]),
                         "same_timestamp")
        self.assertEqual(self.times(*args), self.times(
            list(reversed(args[0])), list(reversed(args[1]))))

    def test_half_is_exact_not_rounded(self):
        quantity = F(3, 10**28)
        self.assertFalse(crossing.crossed(F(1, 10**28), quantity, "half_order"))
        self.assertTrue(crossing.crossed(F(2, 10**28), quantity, "half_order"))

    def test_no_fill_but_predicted_full(self):
        sample = numeric.Sample("zero", F(4), F(0), F(2), F(6))
        observed, predicted, duration = self.times([], [self.trade(1, 6)], sample)
        self.assertEqual(observed, crossing.blank())
        self.assertEqual(set(predicted.values()), {1})
        cohort = crossing.Cohort()
        cohort.add(observed, predicted, duration)
        full = cohort.report()["thresholds"]["full_order"]
        self.assertEqual(full["outcomes"]["predicted_only"], 1)
        self.assertEqual(full["observed_right_censored_at_ns"]["minimum"], duration)
        self.assertIsNone(full["observed_reached_ns"]["minimum"])

    def test_model_never_crosses(self):
        sample = numeric.Sample("observed", F(4), F(3), F(12), F(6))
        observed, predicted, _ = self.times([self.fill(1, 3)], [self.trade(2, 6)], sample)
        self.assertEqual(predicted, crossing.blank())
        self.assertEqual(crossing.outcome(observed["half_order"], predicted["half_order"]),
                         "observed_only")

    def test_neither_and_empty_tape(self):
        sample = numeric.Sample("empty", F(4), F(0), F(2), F(0))
        observed, predicted, duration = self.times([], [], sample)
        self.assertEqual(observed, predicted)
        cohort = crossing.Cohort()
        cohort.add(observed, predicted, duration)
        result = cohort.report()["thresholds"]["first_positive"]
        self.assertEqual(result["outcomes"]["neither"], 1)
        self.assertEqual(result["predicted_right_censored_at_ns"]["maximum"], duration)

    def test_zero_factor(self):
        observed, predicted, _ = self.times([self.fill(2, 3)], [self.trade(1, 6)],
                                            factor=F(0))
        self.assertEqual(set(predicted.values()), {1})
        self.assertEqual(observed["first_positive"], 2)

    def test_ineligible_prints_buy_and_sell(self):
        for side in ("Buy", "Sell"):
            self.row["side"] = self.fixture.side = side
            price = self.fixture.limit
            wrong = price+1 if side == "Buy" else price-1
            with self.subTest(side=side):
                _, predicted, _ = self.times([self.fill(2, 3)],
                    [self.trade(1, 99, side=side), self.trade(1, 99, price=wrong),
                     self.trade(3, 6)])
                self.assertEqual(set(predicted.values()), {3})

    def test_at_horizon_is_included(self):
        trade = list(self.trade(1, 6))
        trade[0] = crossing.base.timestamp(self.row["observed_until"])
        observed, predicted, duration = self.times(
            [{"timestamp": self.row["observed_until"], "quantity": "3"}], [tuple(trade)])
        self.assertEqual(predicted["full_order"], duration)
        self.assertEqual(observed["half_order"], duration)

    def test_unordered_tape_and_fill_refused(self):
        with self.assertRaisesRegex(ValueError, "unordered crossing tape"):
            self.times([self.fill(2, 3)], [self.trade(3, 2), self.trade(1, 4)])
        with self.assertRaisesRegex(ValueError, "unordered recorded fill"):
            self.times([self.fill(3, 1), self.fill(2, 2)], [self.trade(1, 6)])

    def test_acceptance_boundary_refused(self):
        with self.assertRaisesRegex(ValueError, "unordered crossing tape"):
            self.times([self.fill(2, 3)], [self.trade(0, 6)])
        with self.assertRaisesRegex(ValueError, "unordered recorded fill"):
            self.times([self.fill(0, 3)], [self.trade(1, 6)])

    def test_totals_mismatch_refused(self):
        for fills, trades in (([self.fill(1, 2)], [self.trade(2, 6)]),
                              ([self.fill(1, 3)], [self.trade(2, 5)])):
            with self.assertRaisesRegex(ValueError, "horizon totals"):
                self.times(fills, trades)

    def test_order_quantity_cap(self):
        sample = numeric.Sample("full", F(4), F(4), F(2), F(6))
        observed, predicted, _ = self.times([self.fill(1, 4)], [self.trade(2, 6)], sample)
        self.assertEqual(observed["full_order"], 1)
        self.assertEqual(predicted["full_order"], 2)

    def test_ordered_crossings_must_match_horizon(self):
        with self.assertRaisesRegex(ValueError, "crossing/horizon"):
            crossing.verify_crossings(crossing.blank(), F(1), F(4), 20)
        with self.assertRaisesRegex(ValueError, "ordered window"):
            crossing.verify_crossings(dict(first_positive=10, half_order=5, full_order=None),
                                      F(2), F(4), 20)


class AggregationTests(unittest.TestCase):
    def test_six_outcomes_and_directional_differences(self):
        threshold = crossing.Threshold()
        for observed, predicted in ((None, None), (1, None), (None, 2),
                                    (1, 4), (3, 3), (9, 2)):
            threshold.add(observed, predicted, 10)
        result = threshold.report(6)
        self.assertEqual(result["outcomes"], dict.fromkeys(crossing.OUTCOMES, 1))
        self.assertEqual(result["observed_earlier_difference_ns"]["minimum"], 3)
        self.assertEqual(result["predicted_earlier_difference_ns"]["minimum"], 7)
        self.assertEqual(result["observed_reached_ns"]["count"], 4)
        self.assertEqual(result["predicted_right_censored_at_ns"]["count"], 2)

    def test_empty_cohort(self):
        result = crossing.Cohort().report()
        self.assertEqual(result["samples"], 0)
        for threshold in result["thresholds"].values():
            self.assertEqual(sum(threshold["outcomes"].values()), 0)
            self.assertIsNone(threshold["observed_reached_ns"]["median_lower"])

    def test_invalid_duration(self):
        with self.assertRaises(ValueError):
            crossing.Cohort().add(crossing.blank(), crossing.blank(), 0)
        with self.assertRaises(ValueError):
            crossing.Threshold().add(11, None, 10)

    def test_reconcile_side_count_and_extrema(self):
        cohort = crossing.Cohort()
        cohort.add(dict.fromkeys(crossing.THRESHOLDS, 2),
                   dict.fromkeys(crossing.THRESHOLDS, 3), 10)
        total = cohort.report()
        empty = crossing.Cohort().report()
        crossing.reconcile_cohorts(total, [deepcopy(total), empty])
        for field, key in (("outcomes", "observed_earlier"),
                           ("observed_reached_ns", "count"),
                           ("observed_reached_ns", "maximum")):
            wrong = deepcopy(total)
            wrong["thresholds"]["first_positive"][field][key] += 1
            with self.subTest(field=field, key=key), self.assertRaises(ValueError):
                crossing.reconcile_cohorts(total, [wrong, empty])


class SourceTests(unittest.TestCase):
    def setUp(self):
        self.inputs = json.loads(FIXTURE.read_bytes())
        self.report = fixture_report(self.inputs)
        self.market, self.orders = fixtures.receipts(self.inputs)

    def diagnostics(self):
        closure.reconcile(self.inputs, self.report, self.market, self.orders)
        return crossing.diagnostics(self.inputs, self.report, self.market, self.orders)

    def test_partition_and_side_totals(self):
        result = self.diagnostics()
        for name in ("training", "holdout"):
            group = result["partitions"][name]
            self.assertEqual(group["overall"]["samples"], 2)
            crossing.reconcile_cohorts(group["overall"], list(group["passive_side"].values()))
        self.assertEqual(result["partitions"]["training"]["overall"]["thresholds"]
                         ["first_positive"]["observed_reached_ns"]["count"], 2)
        self.assertEqual(result["partitions"]["holdout"]["overall"]["thresholds"]
                         ["first_positive"]["observed_reached_ns"]["count"], 1)

    def test_fixed_factor_and_no_absolute_identifiers(self):
        result = self.diagnostics()
        output = json.dumps(result)
        self.assertFalse(result["alternative_holdout_factors_evaluated"])
        for row in self.inputs["observations"]:
            self.assertNotIn(json.dumps(row["order_id"]), output)
            self.assertNotIn(row["accepted_at"], output)
        for order in self.orders["orders"]:
            for fill in order["fills"]:
                self.assertNotIn(json.dumps(fill["fill_id"]), output)

    def test_model_and_observed_not_assumed_same_clock(self):
        result = self.diagnostics()
        for claim in crossing.CLAIMS:
            self.assertIs(result[claim], False)
        self.assertFalse(result["equal_timestamp_cross_source_order_assumed"])


class SelectedTests(unittest.TestCase):
    def setUp(self):
        fixtures.SelectionTests.setUp(self)

    def write_marker(self):
        return fixtures.SelectionTests.write_marker(self)

    def test_selected_review(self):
        result = crossing.review(self.root, self.digest)
        self.assertEqual(result["kind"], "queue_calibration_source_crossing_review")
        self.assertTrue(result["selected_bytes_verified"])
        for claim in crossing.CLAIMS:
            self.assertIs(result[claim], False)

    def test_bad_digest(self):
        with self.assertRaises(ValueError):
            crossing.review(self.root, "0"*64)

    def test_source_admission_before_diagnostics(self):
        with patch.object(closure, "reconcile", side_effect=ValueError("bad source")):
            with patch.object(crossing, "diagnostics") as diagnostic:
                with self.assertRaises(ValueError):
                    crossing.review(self.root, self.digest)
                diagnostic.assert_not_called()

    def test_every_pinned_file_mutation_refused(self):
        for name in ("market.json", "orders.json", "input.json", "report.json",
                     "source-selection.json", "selection.json"):
            path = self.root / name
            raw = path.read_bytes()
            original = crossing.diagnostics

            def mutate(*args):
                result = original(*args)
                path.write_bytes(raw+b" ")
                return result

            with self.subTest(name=name), patch.object(crossing, "diagnostics", mutate):
                with self.assertRaises(ValueError):
                    crossing.review(self.root, self.digest)
            path.write_bytes(raw)

    def test_links_and_fifo_refused(self):
        path = self.root / "orders.json"
        other = self.root / "other"
        for mode in ("symlink", "hardlink", "fifo"):
            path.rename(other)
            if mode == "symlink":
                path.symlink_to(other)
            elif mode == "hardlink":
                path.hardlink_to(other)
            else:
                os.mkfifo(path)
            with self.subTest(mode=mode), self.assertRaises((ValueError, OSError)):
                crossing.review(self.root, self.digest)
            path.unlink()
            other.rename(path)

    def test_cli_no_partial_output_on_refusal(self):
        args = [sys.executable, "-B", str(Path(crossing.__file__)), str(self.root),
                "--sha256", self.digest]
        good = subprocess.run(args, capture_output=True, check=True)
        self.assertEqual(json.loads(good.stdout), crossing.review(self.root, self.digest))
        (self.root / "orders.json").write_bytes(b"PRIVATE_MARKER")
        bad = subprocess.run(args, capture_output=True)
        self.assertEqual((bad.returncode, bad.stdout), (1, b""))
        self.assertEqual(bad.stderr, b"Queue calibration source crossing review refused\n")


if __name__ == "__main__":
    unittest.main()
