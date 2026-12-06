"""Fixed-horizon attrition and retained-cohort transitions (synthetic data)."""
from copy import deepcopy
import itertools
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import review_queue_source_landmarks as review
import review_queue_source_crossing as crossing
import review_queue_source_closure as closure
import test_review_queue_source_closure as fixtures
from test_qualify_queue_calibration import FIXTURE, fixture_report

A, B = review.LANDMARKS[:2]
NAMES = crossing.THRESHOLDS
OUTCOMES = ("both", "observed_only", "predicted_only", "neither")


def times(first=None, half=None, full=None):
    return dict(zip(NAMES, (first, half, full)))


def cohort(*records):
    group = review.Cohort()
    for record in records:
        group.add(*record)
    return group


def summary(*records):
    return cohort(*records).report()["adjacent_horizon_support"][0]


def key(observed, predicted, horizon):
    return {
        (True, True): "both",
        (True, False): "observed_only",
        (False, True): "predicted_only",
        (False, False): "neither",
    }[observed is not None and observed <= horizon,
      predicted is not None and predicted <= horizon]


def expected_transitions():
    # Independent enumeration using hypothetical before, between, and
    # absent event times, rather than the production monotonic predicate.
    result = set()
    for a, b in itertools.product((1, A+1, None), repeat=2):
        result.add((key(a, b, A), key(a, b, B)))
    return result


class SupportTests(unittest.TestCase):
    def test_only_nine_monotone_transitions_exist(self):
        self.assertEqual(set(review.TRANSITIONS), expected_transitions())
        self.assertEqual(len(review.TRANSITIONS), 9)

    def test_empty_inventory_no_fabricated_rates(self):
        result = review.Cohort().report()
        pairs = result["adjacent_horizon_support"]
        self.assertEqual(len(pairs), 6)
        self.assertEqual([(r["earlier_horizon_ns"], r["later_horizon_ns"]) for r in pairs],
                         list(zip(review.LANDMARKS, review.LANDMARKS[1:])))
        for row in pairs:
            self.assertEqual(row["retained_samples"], 0)
            self.assertEqual(row["excluded_between_horizons"], 0)
            self.assertEqual(row["already_ineligible_samples"], 0)
            for threshold in row["thresholds"].values():
                self.assertEqual(threshold["retained_later_outcomes"],
                                 dict.fromkeys(OUTCOMES, 0))
                self.assertEqual(threshold["retained_earlier_outcomes"],
                                 dict.fromkeys(OUTCOMES, 0))
                self.assertEqual(threshold["excluded_at_later_horizon_by_earlier_outcome"],
                                 dict.fromkeys(OUTCOMES, 0))
                self.assertEqual(sum(sum(r.values()) for r in
                                     threshold["retained_transitions"].values()), 0)

    def test_exact_earlier_boundary_counts_as_attrition(self):
        result = summary((times(A), times(A), A))
        self.assertEqual(result["retained_samples"], 0)
        self.assertEqual(result["excluded_between_horizons"], 1)
        self.assertEqual(result["already_ineligible_samples"], 0)
        for name, outcome in zip(NAMES, ("both", "neither", "neither")):
            row = result["thresholds"][name]
            self.assertEqual(row["excluded_at_later_horizon_by_earlier_outcome"][outcome], 1)
            self.assertEqual(sum(row["retained_later_outcomes"].values()), 0)

    def test_earlier_minus_one_is_already_ineligible(self):
        result = summary((times(1), times(1), A-1))
        self.assertEqual(result["already_ineligible_samples"], 1)
        self.assertEqual(result["excluded_between_horizons"], 0)
        self.assertEqual(result["retained_samples"], 0)

    def test_later_minus_one_is_attrition_even_after_fill(self):
        result = summary((times(A+1, A+1, A+1), times(A, A, A), B-1))
        self.assertEqual(result["excluded_between_horizons"], 1)
        for row in result["thresholds"].values():
            self.assertEqual(row["excluded_at_later_horizon_by_earlier_outcome"]["predicted_only"], 1)
            self.assertEqual(row["retained_later_outcomes"], dict.fromkeys(OUTCOMES, 0))

    def test_later_exact_is_retained(self):
        result = summary((times(B, B, B), times(A, A, A), B))
        self.assertEqual(result["retained_samples"], 1)
        for row in result["thresholds"].values():
            self.assertEqual(row["retained_transitions"]["predicted_only"]["both"], 1)

    def test_later_plus_one_crossing_not_classified_early(self):
        result = summary((times(B+1), times(B), B+1))
        self.assertEqual(result["retained_samples"], 1)
        row = result["thresholds"]["first_positive"]
        self.assertEqual(row["retained_transitions"]["neither"]["predicted_only"], 1)

    def test_all_retained_transition_cells_independent_oracle(self):
        records = []
        for observed, predicted in itertools.product((A, A+1, None), repeat=2):
            records.append((times(observed), times(predicted), B))
        row = summary(*records)["thresholds"]["first_positive"]
        matrix = row["retained_transitions"]
        self.assertEqual(sum(sum(v.values()) for v in matrix.values()), 9)
        for before, after in expected_transitions():
            self.assertEqual(matrix[before][after], 1)
        self.assertEqual(row["retained_earlier_outcomes"],
                         {"both": 1, "observed_only": 2, "predicted_only": 2, "neither": 4})
        self.assertEqual(row["retained_later_outcomes"],
                         {"both": 4, "observed_only": 2, "predicted_only": 2, "neither": 1})

    def test_attrition_can_reverse_raw_aggregate_counts(self):
        records = [(times(1, 1, 1), times(1, 1, 1), A),
                   (times(A+1), times(B), B)]
        report = cohort(*records).report()
        earlier, later = report["landmarks"][:2]
        self.assertEqual(earlier["thresholds"]["full_order"]["observed_reached"], 1)
        self.assertEqual(later["thresholds"]["full_order"]["observed_reached"], 0)
        support = report["adjacent_horizon_support"][0]["thresholds"]["full_order"]
        self.assertEqual(support["excluded_at_later_horizon_by_earlier_outcome"]["both"], 1)
        self.assertEqual(support["retained_transitions"]["neither"]["neither"], 1)
        self.assertEqual(support["retained_later_outcomes"]["both"], 0)

    def test_all_outcomes_in_attrition_inventory(self):
        result = summary(*[(times(a), times(b), A)
                           for a, b in itertools.product((None, 1), repeat=2)])
        self.assertEqual(result["excluded_between_horizons"], 4)
        self.assertEqual(result["thresholds"]["first_positive"][
            "excluded_at_later_horizon_by_earlier_outcome"], dict.fromkeys(OUTCOMES, 1))

    def test_each_threshold_preserves_own_history(self):
        result = summary((times(1, A+1, B), times(A+1, B, None), B))
        self.assertEqual(result["thresholds"]["first_positive"]["retained_transitions"][
            "observed_only"]["both"], 1)
        self.assertEqual(result["thresholds"]["half_order"]["retained_transitions"][
            "neither"]["both"], 1)
        self.assertEqual(result["thresholds"]["full_order"]["retained_transitions"][
            "neither"]["observed_only"], 1)

    def test_every_adjacent_pair_against_independent_counts(self):
        # Windows exactly at and one nanosecond before every fixed landmark.
        records = []
        for horizon in review.LANDMARKS:
            for duration in (horizon-1, horizon, horizon+1):
                for a, b in itertools.product((None, 1, duration), repeat=2):
                    records.append((times(a, a, a), times(b, b, b), duration))
        result = cohort(*records).report()
        for support in result["adjacent_horizon_support"]:
            a, b = support["earlier_horizon_ns"], support["later_horizon_ns"]
            retained = [(o, p) for o, p, d in records if d >= b]
            lost = [(o, p) for o, p, d in records if a <= d < b]
            self.assertEqual(support["retained_samples"], len(retained))
            self.assertEqual(support["excluded_between_horizons"], len(lost))
            self.assertEqual(support["already_ineligible_samples"],
                             len(records)-len(retained)-len(lost))
            for name in NAMES:
                row = support["thresholds"][name]
                for before, after in expected_transitions():
                    self.assertEqual(row["retained_transitions"][before][after],
                                     sum(key(o[name], p[name], a) == before and
                                         key(o[name], p[name], b) == after for o,p in retained))
                for before in OUTCOMES:
                    self.assertEqual(row["excluded_at_later_horizon_by_earlier_outcome"][before],
                                     sum(key(o[name], p[name], a) == before for o,p in lost))

    def test_invalid_times_rejected_before_any_support_update(self):
        group = cohort((times(1), times(1), B))
        before = group.report()
        for a, b, duration in [(times(0), times(), B),
                               (times(), times(None, 1), B),
                               (times(1), times(1), True),
                               (times(B+1), times(), B)]:
            with self.assertRaises(ValueError):
                group.add(a, b, duration)
            self.assertEqual(group.report(), before)

    def test_invalid_pair_order_refused(self):
        for a, b in ((B,A), (A,A)):
            with self.assertRaises(ValueError):
                review.AdjacentSupport(a,b)

    def test_internal_counter_tamper_refused(self):
        for field in ("retained", "lost", "ineligible"):
            group = cohort((times(1), times(1), B))
            pair = group.adjacent[0]
            setattr(pair, field, getattr(pair, field)+1)
            with self.assertRaisesRegex(ValueError, "denominator"):
                group.report()

    def test_impossible_transition_refused_even_with_zero_count(self):
        group = cohort((times(1), times(1), B))
        group.adjacent[0].transitions["first_positive"]["both","neither"] = 0
        with self.assertRaisesRegex(ValueError, "invalid adjacent support counts"):
            group.report()

    def test_negative_or_boolean_counter_refused(self):
        for bad in (-1, True, 1.0):
            group = cohort((times(1), times(1), B))
            group.adjacent[0].transitions["first_positive"]["both","both"] = bad
            with self.assertRaisesRegex(ValueError, "invalid adjacent support counts"):
                group.report()

    def test_retained_marginals_must_match_independent_landmarks(self):
        group = cohort((times(1), times(1), B))
        values = group.adjacent[0].transitions["first_positive"]
        values["both","both"] = 0
        values["neither","both"] = 1
        with self.assertRaisesRegex(ValueError, "landmark marginal"):
            group.report()

    def test_attrition_marginals_must_match_independent_landmarks(self):
        group = cohort((times(1), times(1), A))
        values = group.adjacent[0].attrition["first_positive"]
        values["both"] = 0
        values["neither"] = 1
        with self.assertRaisesRegex(ValueError, "landmark marginal"):
            group.report()

    def test_partition_reconciliation_checks_joint_cells_not_only_marginals(self):
        records = [(times(A), times(B), B), (times(B), times(B), B),
                   (times(A), times(), B), (times(B), times(), B)]
        total = cohort(*records).report()
        buy = cohort(*records[:2]).report()
        sell = cohort(*records[2:]).report()
        review.reconcile(total, [buy,sell])
        # Preserve marginal counts but interchange associations.
        row = total["adjacent_horizon_support"][0]["thresholds"]["first_positive"]
        m = row["retained_transitions"]
        m["observed_only"]["both"] -= 1
        m["neither"]["observed_only"] -= 1
        m["observed_only"]["observed_only"] += 1
        m["neither"]["both"] += 1
        with self.assertRaisesRegex(ValueError, "partition transition"):
            review.reconcile(total, [buy,sell])

    def test_partition_denominator_and_attrition_mismatches_refused(self):
        total = cohort((times(1), times(1), A)).report()
        empty = review.Cohort().report()
        for field in ("retained_samples", "excluded_between_horizons", "already_ineligible_samples",
                      "earlier_horizon_ns", "later_horizon_ns"):
            wrong = deepcopy(total)
            wrong["adjacent_horizon_support"][0][field] += 1
            with self.assertRaises(ValueError):
                review.reconcile(total,[wrong,empty])
        wrong = deepcopy(total)
        wrong["adjacent_horizon_support"][0]["thresholds"]["first_positive"][
            "excluded_at_later_horizon_by_earlier_outcome"]["both"] += 1
        with self.assertRaisesRegex(ValueError, "partition marginal"):
            review.reconcile(total,[wrong,empty])


class SourceTests(unittest.TestCase):
    def setUp(self):
        self.inputs = json.loads(FIXTURE.read_bytes())
        self.report = fixture_report(self.inputs)
        self.market, self.orders = fixtures.receipts(self.inputs)

    def test_source_bound_result_is_redacted_and_partitioned(self):
        closure.reconcile(self.inputs,self.report,self.market,self.orders)
        result = review.diagnostics(self.inputs,self.report,self.market,self.orders)
        self.assertTrue(result["adjacent_transitions_use_same_retained_samples"])
        self.assertTrue(result["attrition_classified_only_at_earlier_horizon"])
        self.assertFalse(result["attrition_is_noninformative"])
        self.assertFalse(result["retained_cohort_is_representative"])
        for partition in result["partitions"].values():
            overall = partition["overall"]
            review.reconcile(overall,list(partition["passive_side"].values()))
            self.assertEqual(len(overall["adjacent_horizon_support"]),6)
            self.assertEqual(overall["adjacent_horizon_support"][-1]["retained_samples"],0)
        encoded = json.dumps(result)
        for row in self.inputs["observations"]:
            self.assertNotIn(json.dumps(row["order_id"]),encoded)
            self.assertNotIn(row["accepted_at"],encoded)

    def test_transition_accounting_does_not_rerun_crossings(self):
        with patch.object(crossing,"crossing_times",wraps=crossing.crossing_times) as spy:
            review.diagnostics(self.inputs,self.report,self.market,self.orders)
        self.assertEqual(spy.call_count,len(self.inputs["observations"]))
        self.assertEqual(len({args.args[-1] for args in spy.call_args_list}),1)


class SelectedTests(unittest.TestCase):
    def setUp(self):
        fixtures.SelectionTests.setUp(self)

    def write_marker(self):
        return fixtures.SelectionTests.write_marker(self)

    def test_selected_transition_report_and_cli_are_deterministic(self):
        result = review.review(self.root,self.digest)
        self.assertEqual(result,review.review(self.root,self.digest))
        self.assertTrue(result["selected_bytes_verified"])
        self.assertFalse(result["attrition_is_noninformative"])
        output = subprocess.run([sys.executable,"-B",str(Path(review.__file__)),
                                 str(self.root),"--sha256",self.digest],
                                check=True,capture_output=True,timeout=10)
        self.assertEqual(json.loads(output.stdout),result)

    def test_late_source_mutation_during_support_reconciliation_refused(self):
        original = review.reconcile_support
        path = self.root/"orders.json"
        raw = path.read_bytes()
        def mutate(*args):
            original(*args)
            path.write_bytes(raw+b" ")
        with patch.object(review,"reconcile_support",side_effect=mutate):
            with self.assertRaises(ValueError):
                review.review(self.root,self.digest)


if __name__ == "__main__":
    unittest.main()
