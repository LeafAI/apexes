"""Fixed-window selected comparisons; synthetic observations only."""
from copy import deepcopy
import itertools
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import review_queue_source_crossing as crossing
import review_queue_source_landmarks as landmark
import review_queue_source_closure as closure
import test_review_queue_source_closure as fixtures
from test_qualify_queue_calibration import FIXTURE, fixture_report

H = landmark.LANDMARKS[0]
NAMES = crossing.THRESHOLDS


def times(first=None, half=None, full=None):
    return dict(zip(NAMES, (first, half, full)))


def record(observed, predicted, duration):
    cohort = landmark.Cohort()
    cohort.add(observed, predicted, duration)
    return cohort.report()["landmarks"][0]


class CohortTests(unittest.TestCase):
    def test_fixed_landmarks_predeclared(self):
        self.assertEqual(landmark.LANDMARKS, (10**6, 10**7, 10**8, 10**9,
                         10**10, 60*10**9, 300*10**9))

    def test_empty_cohort_no_invented_outcomes(self):
        result = landmark.Cohort().report()
        self.assertEqual(result["samples"], 0)
        for row in result["landmarks"]:
            self.assertEqual(row["eligible_samples"], 0)
            self.assertEqual(row["excluded_short_windows"], 0)
            for threshold in row["thresholds"].values():
                self.assertEqual(threshold["paired_outcomes"],
                                 dict.fromkeys(landmark.OUTCOMES, 0))

    def test_exact_boundary_included(self):
        result = record(times(H, H, H), times(H, H, H), H)
        self.assertEqual(result["eligible_samples"], 1)
        for name in NAMES:
            self.assertEqual(result["thresholds"][name]["paired_outcomes"]["both"], 1)

    def test_one_nanosecond_short_excluded_even_if_reached(self):
        result = record(times(1, 2, 3), times(1, 2, 3), H-1)
        self.assertEqual(result["eligible_samples"], 0)
        self.assertEqual(result["excluded_short_windows"], 1)
        self.assertEqual(result["thresholds"]["full_order"]["observed_reached"], 0)

    def test_one_nanosecond_after_landmark_not_reached(self):
        result = record(times(H+1), times(H), H+1)
        self.assertEqual(result["thresholds"]["first_positive"]["paired_outcomes"],
                         {"both": 0, "observed_only": 0, "predicted_only": 1, "neither": 0})

    def test_all_paired_outcomes(self):
        cohort = landmark.Cohort()
        for a, b in itertools.product((None, 1), repeat=2):
            cohort.add(times(a), times(b), H)
        row = cohort.report()["landmarks"][0]
        self.assertEqual(row["thresholds"]["first_positive"]["paired_outcomes"],
                         dict.fromkeys(landmark.OUTCOMES, 1))
        self.assertEqual(row["thresholds"]["first_positive"]["observed_reached"], 2)
        self.assertEqual(row["thresholds"]["first_positive"]["predicted_reached"], 2)

    def test_no_crossing_at_complete_horizon_is_not_short_window(self):
        result = record(times(), times(), H)
        self.assertEqual(result["eligible_samples"], 1)
        self.assertEqual(result["thresholds"]["first_positive"]["paired_outcomes"]["neither"], 1)

    def test_nested_thresholds_at_fixed_window(self):
        result = record(times(1, H, H+1), times(2, H+1, H+1), H+1)
        for name, observed, predicted in zip(NAMES, (1, 1, 0), (1, 0, 0)):
            row = result["thresholds"][name]
            self.assertEqual((row["observed_reached"], row["predicted_reached"]),
                             (observed, predicted))

    def test_denominator_decreases_and_counts_need_not_increase(self):
        cohort = landmark.Cohort()
        cohort.add(times(1, 1, 1), times(1, 1, 1), H)
        cohort.add(times(H+1), times(H+1), landmark.LANDMARKS[-1])
        rows = cohort.report()["landmarks"]
        self.assertEqual([r["eligible_samples"] for r in rows], [2]+[1]*6)
        self.assertEqual([r["excluded_short_windows"] for r in rows], [0]+[1]*6)
        self.assertEqual([r["thresholds"]["full_order"]["observed_reached"]
                          for r in rows], [1]+[0]*6)

    def test_crossing_patterns_exhaustive_against_independent_oracle(self):
        options = (1, H, H+1, None)
        patterns = [triple for triple in itertools.product(options, repeat=3)
                    if all(options.index(a) <= options.index(b)
                           for a, b in zip(triple, triple[1:]))]
        for a, b in itertools.product(patterns, repeat=2):
            for duration in (H-1, H, H+1):
                if any(t is not None and t > duration for t in (*a, *b)):
                    continue
                result = record(times(*a), times(*b), duration)
                for name, x, y in zip(NAMES, a, b):
                    counts = result["thresholds"][name]["paired_outcomes"]
                    if duration < H:
                        self.assertEqual(sum(counts.values()), 0)
                    else:
                        x, y = x is not None and x <= H, y is not None and y <= H
                        key = {(True, True): "both", (True, False): "observed_only",
                               (False, True): "predicted_only", (False, False): "neither"}[x,y]
                        self.assertEqual(counts[key], 1)
                        self.assertEqual(sum(counts.values()), 1)

    def test_refuse_invalid_time_inventory(self):
        for value in (None, [], {}, {"first_positive": 1},
                      {**times(), "extra": 1}):
            with self.subTest(value=value), self.assertRaises(ValueError):
                record(value, times(), H)

    def test_refuse_invalid_time_values_and_order(self):
        for value in (times(True), times(0), times(-1), times(H+1),
                      times("1"), times(1.0), times(None, 1),
                      times(2, 1), times(1, None, 2)):
            with self.subTest(value=value), self.assertRaises(ValueError):
                record(value, times(), H)

    def test_refuse_invalid_predicted_times(self):
        with self.assertRaises(ValueError):
            record(times(), times(2, 1), H)

    def test_refuse_invalid_duration(self):
        for value in (0, -1, True, 1.5, "1", None):
            with self.subTest(value=value), self.assertRaises(ValueError):
                record(times(), times(), value)

    def test_failed_admission_does_not_mutate_cohort(self):
        cohort = landmark.Cohort()
        before = cohort.report()
        with self.assertRaises(ValueError):
            cohort.add(times(1), times(None, 1), H)
        self.assertEqual(cohort.report(), before)

    def test_aggregate_invariant_refuses_tampered_counts(self):
        cohort = landmark.Cohort()
        cohort.add(times(1, 2), times(1), H)
        cohort.landmarks[0].counts["half_order"]["both"] += 1
        with self.assertRaisesRegex(ValueError, "paired outcome"):
            cohort.report()

    def test_threshold_nesting_refuses_impossible_counts(self):
        cohort = landmark.Cohort()
        cohort.add(times(), times(), H)
        counts = cohort.landmarks[0].counts["full_order"]
        counts["neither"] -= 1
        counts["both"] += 1
        with self.assertRaisesRegex(ValueError, "threshold nesting"):
            cohort.report()

    def test_side_partition_reconciliation(self):
        total, buy, sell = (landmark.Cohort() for _ in range(3))
        values = [(times(1), times(2), H), (times(), times(), H-1)]
        for group, value in zip((buy, sell), values):
            total.add(*value)
            group.add(*value)
        landmark.reconcile(total.report(), [buy.report(), sell.report()])

    def test_reconcile_refuses_tampered_side_counts(self):
        cohort = landmark.Cohort()
        cohort.add(times(1), times(2), H)
        total = cohort.report()
        empty = landmark.Cohort().report()
        for key in ("eligible_samples", "excluded_short_windows", "horizon_ns"):
            wrong = deepcopy(total)
            wrong["landmarks"][0][key] += 1
            with self.subTest(key=key), self.assertRaises(ValueError):
                landmark.reconcile(total, [wrong, empty])
        for key in landmark.OUTCOMES:
            wrong = deepcopy(total)
            wrong["landmarks"][0]["thresholds"]["first_positive"]["paired_outcomes"][key] += 1
            with self.subTest(key=key), self.assertRaises(ValueError):
                landmark.reconcile(total, [wrong, empty])

    def test_reconcile_refuses_missing_landmarks_or_samples(self):
        result = landmark.Cohort().report()
        wrong = deepcopy(result)
        wrong["landmarks"].pop()
        with self.assertRaises(ValueError):
            landmark.reconcile(result, [wrong])
        wrong = deepcopy(result)
        wrong["samples"] = 1
        with self.assertRaises(ValueError):
            landmark.reconcile(result, [wrong])


class SourceTests(unittest.TestCase):
    def setUp(self):
        self.inputs = json.loads(FIXTURE.read_bytes())
        self.report = fixture_report(self.inputs)
        self.market, self.orders = fixtures.receipts(self.inputs)

    def diagnostics(self):
        closure.reconcile(self.inputs, self.report, self.market, self.orders)
        return landmark.diagnostics(self.inputs, self.report, self.market, self.orders)

    def test_selected_factor_and_complete_window_accounting(self):
        result = self.diagnostics()
        existing = crossing.diagnostics(self.inputs, self.report, self.market, self.orders)
        self.assertEqual(result["selected_factor"], existing["selected_factor"])
        for name, part in result["partitions"].items():
            total = part["overall"]
            self.assertEqual(total["samples"], 2)
            landmark.reconcile(total, list(part["passive_side"].values()))
            self.assertEqual(total["landmarks"][0]["eligible_samples"], 2)
            self.assertEqual(total["landmarks"][-1]["eligible_samples"], 0)
            self.assertEqual(total["landmarks"][-1]["excluded_short_windows"], 2)
            self.assertEqual(total["samples"], existing["partitions"][name]["overall"]["samples"])

    def test_claim_ceiling_and_redaction(self):
        result = self.diagnostics()
        output = json.dumps(result)
        for claim in landmark.CLAIMS:
            self.assertIs(result[claim], False)
        self.assertTrue(result["short_windows_excluded_even_if_threshold_reached"])
        self.assertTrue(result["landmark_boundary_inclusive"])
        self.assertFalse(result["alternative_holdout_factors_evaluated"])
        for row in self.inputs["observations"]:
            self.assertNotIn(json.dumps(row["order_id"]), output)
            self.assertNotIn(row["accepted_at"], output)
        for order in self.orders["orders"]:
            for fill in order["fills"]:
                self.assertNotIn(json.dumps(fill["fill_id"]), output)

    def test_duplicate_observation_refused(self):
        self.inputs["observations"].append(deepcopy(self.inputs["observations"][0]))
        with self.assertRaises((ValueError, KeyError)):
            landmark.diagnostics(self.inputs, self.report, self.market, self.orders)

    def test_no_holdout_factor_search(self):
        with patch.object(crossing, "crossing_times", wraps=crossing.crossing_times) as call:
            self.diagnostics()
        self.assertEqual(call.call_count, len(self.inputs["observations"]))
        self.assertEqual(len({args.args[-1] for args in call.call_args_list}), 1)


class SelectedTests(unittest.TestCase):
    def setUp(self):
        fixtures.SelectionTests.setUp(self)

    def write_marker(self):
        return fixtures.SelectionTests.write_marker(self)

    def test_selected_review_deterministic(self):
        first = landmark.review(self.root, self.digest)
        self.assertEqual(first, landmark.review(self.root, self.digest))
        self.assertEqual(first["kind"], "queue_calibration_source_landmark_review")
        self.assertTrue(first["selected_bytes_verified"])
        for claim in landmark.CLAIMS:
            self.assertIs(first[claim], False)

    def test_bad_selected_digest(self):
        with self.assertRaises(ValueError):
            landmark.review(self.root, "0"*64)

    def test_source_admission_precedes_diagnostics(self):
        with patch.object(closure, "reconcile", side_effect=ValueError("source refused")):
            with patch.object(landmark, "diagnostics") as diagnostic:
                with self.assertRaisesRegex(ValueError, "source refused"):
                    landmark.review(self.root, self.digest)
                diagnostic.assert_not_called()

    def test_selected_mutation_refused_during_diagnostics(self):
        for name in ("market.json", "orders.json", "input.json", "report.json",
                     "source-selection.json", "selection.json"):
            path = self.root / name
            raw = path.read_bytes()
            original = landmark.diagnostics
            def mutate(*args):
                result = original(*args)
                path.write_bytes(raw+b" ")
                return result
            with self.subTest(name=name), patch.object(landmark, "diagnostics", mutate):
                with self.assertRaises(ValueError):
                    landmark.review(self.root, self.digest)
            path.write_bytes(raw)

    def test_special_files_refused(self):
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
                landmark.review(self.root, self.digest)
            path.unlink()
            other.rename(path)

    def test_cli_fail_closed_without_private_output(self):
        args = [sys.executable, "-B", str(Path(landmark.__file__)), str(self.root),
                "--sha256", self.digest]
        good = subprocess.run(args, capture_output=True, check=True)
        self.assertEqual(json.loads(good.stdout), landmark.review(self.root, self.digest))
        (self.root / "orders.json").write_bytes(b"PRIVATE_MARKER")
        bad = subprocess.run(args, capture_output=True)
        self.assertEqual((bad.returncode, bad.stdout), (1, b""))
        self.assertEqual(bad.stderr, b"Queue calibration source landmark review refused\n")


if __name__ == "__main__":
    unittest.main()
