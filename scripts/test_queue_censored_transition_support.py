"""Exact decomposition of one-sided timing support, with independent oracle."""
from copy import deepcopy
from itertools import product
import unittest

import queue_censored_transition_support as censored
import queue_landmark_error_support as errors
import review_queue_source_landmarks as review
import review_queue_source_crossing as crossing
from test_queue_landmark_error_support import build, times, dist

A, B = review.LANDMARKS[:2]
D = B-A
FIELD = "censored_transition_support"
THRESHOLD = "first_positive"


def result(cohort, index=0, threshold=THRESHOLD):
    return cohort.report()["adjacent_horizon_support"][index]["thresholds"][threshold][FIELD]


def oracle(records, earlier, later, threshold):
    groups = {}
    for side in censored.SIDES:
        persistent, resolved, new = [], [], []
        for observed, predicted, duration in records:
            if duration < later:
                continue
            a, b = observed[threshold], predicted[threshold]
            if side == "predicted_only":
                a, b = b, a
            if a is None or a > later:
                continue
            if a <= earlier and (b is None or b > later):
                persistent.append(a)
            elif a <= earlier and b is not None and earlier < b <= later:
                resolved.append((a, b))
            elif earlier < a <= later and (b is None or b > later):
                new.append(a)
        groups[side] = {
            "persisting_one_sided": {
                "earlier_lower_bound": dist([earlier-a for a in persistent]),
                "later_lower_bound": dist([later-a for a in persistent]),
            },
            "resolved_to_matched": {
                "earlier_lower_bound": dist([earlier-a for a, b in resolved]),
                "later_crossing_offset_from_earlier_horizon": dist([b-earlier for a, b in resolved]),
                "actual_error_magnitude": dist([b-a for a, b in resolved]),
                "bound_times_offset_sum_ns2": sum((earlier-a)*(b-earlier) for a, b in resolved),
            },
            "newly_one_sided": {
                "later_lower_bound": dist([later-a for a in new]),
            },
        }
    return groups


def pair(a, b, duration=B):
    return times(a), times(b), duration


class CensoredTests(unittest.TestCase):
    def test_empty_cohort_preserves_missing_extrema(self):
        actual = result(build())
        self.assertEqual(actual, oracle([], A, B, THRESHOLD))
        for side in censored.SIDES:
            for group in actual[side].values():
                for key, value in group.items():
                    if key.endswith("_ns2"):
                        self.assertEqual(value, 0)
                    else:
                        self.assertIsNone(value["minimum_ns"])
                        self.assertIsNone(value["maximum_ns"])

    def test_persistent_exact_shift_with_zero_and_max_earlier_bounds(self):
        records = [pair(A, None), pair(1, None), pair(A-1, B+1, B+1)]
        actual = result(build(*records))["observed_only"][censored.PERSIST]
        self.assertEqual(actual["earlier_lower_bound"], dist([0, A-1, 1]))
        self.assertEqual(actual["later_lower_bound"], dist([D, B-1, D+1]))
        self.assertEqual(actual["later_lower_bound"]["sum_squared_ns2"],
                         actual["earlier_lower_bound"]["sum_squared_ns2"]
                         + 2*D*A + 3*D**2)

    def test_predicted_persistent_mirrors_observed(self):
        records = [pair(None, A), pair(None, 1), pair(B+1, A-1, B+1)]
        actual = result(build(*records))
        self.assertEqual(actual, oracle(records, A, B, THRESHOLD))
        self.assertEqual(actual["predicted_only"][censored.PERSIST]["later_lower_bound"],
                         dist([D, B-1, D+1]))

    def test_resolved_exact_error_and_mixed_product(self):
        records = [pair(A, A+1), pair(1, B), pair(A-2, A+5)]
        actual = result(build(*records))["observed_only"][censored.RESOLVE]
        self.assertEqual(actual["earlier_lower_bound"], dist([0, A-1, 2]))
        self.assertEqual(actual["later_crossing_offset_from_earlier_horizon"], dist([1, D, 5]))
        self.assertEqual(actual["actual_error_magnitude"], dist([1, B-1, 7]))
        self.assertEqual(actual["bound_times_offset_sum_ns2"], (A-1)*D+10)

    def test_resolved_negative_direction_uses_magnitude_not_signed_error(self):
        records = [pair(B, 1), pair(A+1, A)]
        c = build(*records)
        actual = result(c)["predicted_only"][censored.RESOLVE]
        self.assertEqual(actual["actual_error_magnitude"], dist([B-1, 1]))
        old = c.report()["adjacent_horizon_support"][0]["thresholds"][THRESHOLD]
        self.assertEqual(old["timing_transition_support"]["later_newly_matched_by_earlier_outcome"][
            "predicted_only"]["matched_predicted_minus_observed_sum_ns"], -B)

    def test_neither_to_one_sided_has_no_earlier_bound(self):
        records = [pair(B, None), pair(A+1, None), pair(None, B), pair(None, A+1)]
        actual = result(build(*records))
        for side in censored.SIDES:
            self.assertEqual(actual[side][censored.NEW], {"later_lower_bound": dist([0, D-1])})
            self.assertEqual(actual[side][censored.RESOLVE]["actual_error_magnitude"], dist([]))

    def test_earlier_matched_and_neither_to_both_never_counted_as_censored(self):
        records = [pair(1, A), pair(A+1, B), pair(None, None)]
        self.assertEqual(result(build(*records)), result(build()))

    def test_window_attrition_excludes_even_already_observed_both_crossings(self):
        records = [pair(1, A+1, B-1), pair(A+1, None, B-1),
                   pair(1, None, A), pair(None, A, A)]
        self.assertEqual(result(build(*records)), result(build()))

    def test_boundary_inclusion_at_earlier_and_later(self):
        records = [pair(A, B), pair(B, None), pair(None, B), pair(A, None)]
        actual = result(build(*records))
        self.assertEqual(actual["observed_only"][censored.RESOLVE]["actual_error_magnitude"], dist([D]))
        self.assertEqual(actual["observed_only"][censored.NEW]["later_lower_bound"], dist([0]))
        self.assertEqual(actual["predicted_only"][censored.NEW]["later_lower_bound"], dist([0]))
        self.assertEqual(actual["observed_only"][censored.PERSIST]["earlier_lower_bound"], dist([0]))

    def test_events_after_later_horizon_are_not_used(self):
        self.assertEqual(result(build(pair(A, B+1, B+1))),
                         result(build(pair(A, None, B+1))))
        self.assertEqual(result(build(pair(B, B+1, B+1))),
                         result(build(pair(B, None, B+1))))

    def test_thresholds_remain_separate(self):
        records = [(times(1, A, B), times(A, B, None), B),
                   (times(1, None, None), times(A+1, B, None), B)]
        c = build(*records)
        for threshold in crossing.THRESHOLDS:
            with self.subTest(threshold=threshold):
                self.assertEqual(result(c, threshold=threshold), oracle(records, A, B, threshold))

    def test_every_adjacent_horizon_against_independent_oracle(self):
        records = []
        for h in review.LANDMARKS:
            for duration in (h-1, h, h+1):
                for a, b in product((None, 1, duration), repeat=2):
                    records.append((times(a, a, a), times(b, b, b), duration))
        c = build(*records)
        report = c.report()
        for i, (a, b) in enumerate(zip(review.LANDMARKS, review.LANDMARKS[1:])):
            for threshold in crossing.THRESHOLDS:
                with self.subTest(i=i, threshold=threshold):
                    actual = report["adjacent_horizon_support"][i]["thresholds"][threshold][FIELD]
                    self.assertEqual(actual, oracle(records, a, b, threshold))

    def test_extrema_need_not_be_from_same_resolved_sample(self):
        records = [pair(1, A+1), pair(A, B)]
        actual = result(build(*records))["observed_only"][censored.RESOLVE]
        self.assertEqual(actual["actual_error_magnitude"], dist([A, D]))
        self.assertEqual(actual["bound_times_offset_sum_ns2"], A-1)

    def test_sample_order_does_not_change_aggregate(self):
        records = [pair(A, B), pair(None, B), pair(1, None), pair(A+1, 1)]
        self.assertEqual(result(build(*records)), result(build(*records[::-1])))


class ReconciliationTests(unittest.TestCase):
    def sample(self):
        return [pair(1, None), pair(A, None), pair(None, 1), pair(None, A),
                pair(1, B), pair(A, A+1), pair(B, 1), pair(A+1, A),
                pair(B, None), pair(A+1, None), pair(None, B), pair(None, A+1),
                pair(1, 1, B-1), pair(A, None, A)]

    def test_every_moment_extremum_and_product_reconciles_across_passive_sides(self):
        records = self.sample()
        total = build(*records).report()
        groups = [build(*records[::2]).report(), build(*records[1::2]).report()]
        review.reconcile(total, groups)
        fields = (
            (censored.PERSIST, "earlier_lower_bound"),
            (censored.PERSIST, "later_lower_bound"),
            (censored.RESOLVE, "earlier_lower_bound"),
            (censored.RESOLVE, "later_crossing_offset_from_earlier_horizon"),
            (censored.RESOLVE, "actual_error_magnitude"),
            (censored.NEW, "later_lower_bound"),
        )
        for side, (group, field), metric in product(censored.SIDES, fields, errors.FIELDS):
            bad = deepcopy(total)
            row = bad["adjacent_horizon_support"][0]["thresholds"][THRESHOLD][FIELD]
            row[side][group][field][metric] += 1
            with self.subTest(side=side, group=group, field=field, metric=metric):
                with self.assertRaisesRegex(ValueError, "timing partition"):
                    review.reconcile(bad, groups)
        for side in censored.SIDES:
            bad = deepcopy(total)
            row = bad["adjacent_horizon_support"][0]["thresholds"][THRESHOLD][FIELD]
            row[side][censored.RESOLVE]["bound_times_offset_sum_ns2"] += 1
            with self.assertRaisesRegex(ValueError, "partition product"):
                review.reconcile(bad, groups)

    def test_persistent_later_bound_wrong_moments_refused(self):
        c = build(pair(A, None))
        support = c.adjacent[0].censored[THRESHOLD].sides["observed_only"]
        support.persistent_late = errors.Magnitudes()
        support.persistent_late.add(D+1)
        with self.assertRaisesRegex(ValueError, "persistent censored bound moment"):
            c.report()

    def test_incorrect_resolved_product_refused(self):
        c = build(pair(1, B))
        support = c.adjacent[0].censored[THRESHOLD].sides["observed_only"]
        support.product_sum -= 1
        with self.assertRaisesRegex(ValueError, "resolved censored error moment"):
            c.report()

    def test_wrong_resolved_magnitude_refused_even_if_count_matches(self):
        c = build(pair(1, B))
        support = c.adjacent[0].censored[THRESHOLD].sides["observed_only"]
        support.resolved_error = errors.Magnitudes()
        support.resolved_error.add(B-2)
        with self.assertRaisesRegex(ValueError, "resolved censored error moment"):
            c.report()

    def test_zero_extension_is_not_resolved(self):
        c = build(pair(A, A+1))
        support = c.adjacent[0].censored[THRESHOLD].sides["observed_only"]
        support.resolved_extension = errors.Magnitudes()
        support.resolved_extension.add(0)
        with self.assertRaisesRegex(ValueError, "must follow earlier"):
            c.report()

    def test_later_censored_partition_checked_against_independent_landmark(self):
        c = build(pair(B, None))
        support = c.adjacent[0].censored[THRESHOLD].sides["observed_only"]
        support.newly_late = errors.Magnitudes()
        support.newly_late.add(1)
        with self.assertRaisesRegex(ValueError, "timing partition moment"):
            c.report()

    def test_earlier_censored_partition_checked_against_independent_landmark(self):
        c = build(pair(A, None))
        support = c.adjacent[0].censored[THRESHOLD].sides["observed_only"]
        # Internally consistent but incorrect translated lower bounds.
        support.persistent_early = errors.Magnitudes()
        support.persistent_early.add(1)
        support.persistent_late = errors.Magnitudes()
        support.persistent_late.add(D+1)
        with self.assertRaisesRegex(ValueError, "timing partition moment"):
            c.report()

    def test_resolved_error_reconciles_with_independent_newly_matched_support(self):
        c = build(pair(1, B))
        support = c.adjacent[0].censored[THRESHOLD].sides["observed_only"]
        # Correct early bound but self-consistent wrong later crossing.
        support.resolved_extension = errors.Magnitudes()
        support.resolved_extension.add(D-1)
        support.resolved_error = errors.Magnitudes()
        support.resolved_error.add(B-2)
        support.product_sum = (A-1)*(D-1)
        with self.assertRaisesRegex(ValueError, "resolved censored matched magnitude"):
            c.report()

    def test_invented_empty_product_refused(self):
        c = build()
        support = c.adjacent[0].censored[THRESHOLD].sides["predicted_only"]
        support.product_sum = 1
        with self.assertRaisesRegex(ValueError, "resolved censored product"):
            c.report()


class AdmissionTests(unittest.TestCase):
    def test_invalid_horizon_types_refused(self):
        for earlier, later in ((0, 1), (1, 1), (2, 1), (True, 2), (1, 2.0)):
            with self.subTest(earlier=earlier, later=later), self.assertRaises(ValueError):
                censored.CensoredTransition(earlier, later)

    def test_invalid_classification_or_type_does_not_mutate(self):
        s = censored.CensoredTransition(A, B)
        for a, b, before, after in (
            (True, None, "observed_only", "observed_only"),
            (0, None, "observed_only", "observed_only"),
            (A, B, "neither", "both"),
            (A, B, "observed_only", "predicted_only"),
            (None, B, "neither", "neither"),
            (None, None, "unknown", "neither"),
        ):
            with self.subTest(a=a, b=b, before=before, after=after):
                with self.assertRaises(ValueError):
                    s.add(a, b, before, after)
        for side in s.sides.values():
            self.assertEqual(side.report(0, 0, 0),
                             oracle([], A, B, THRESHOLD)["observed_only"])


if __name__ == "__main__":
    unittest.main()
