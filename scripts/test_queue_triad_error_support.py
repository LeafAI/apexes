"""Independent complete-case oracle; no fitting or imputation."""
from copy import deepcopy
from itertools import combinations, product
import random
import unittest

import queue_triad_error_support as triad
import review_queue_source_landmarks as review
from test_queue_landmark_error_support import build, dist
from test_queue_threshold_progression_support import record

A, B = review.LANDMARKS[:2]
FIELD = "triad_error_support"
THRESHOLDS = ("first_positive", "half_order", "full_order")
INTERVALS = ("first_to_half", "half_to_full", "first_to_full")
AXES = THRESHOLDS + INTERVALS
DIRS = ("predicted_earlier", "same_timestamp", "observed_earlier")


def direction(x):
    return DIRS[0] if x < 0 else DIRS[2] if x > 0 else DIRS[1]


def select(rows, horizon):
    result = []
    for a, b, duration in rows:
        if duration < horizon:
            continue
        observed, predicted = ([t[k] for k in THRESHOLDS] for t in (a, b))
        if any(t is None or t > horizon for t in observed + predicted):
            continue
        x, y, z = [p - o for o, p in zip(observed, predicted)]
        # Derive interval errors from elapsed durations independently.
        d1 = (predicted[1] - predicted[0]) - (observed[1] - observed[0])
        d2 = (predicted[2] - predicted[1]) - (observed[2] - observed[1])
        d3 = (predicted[2] - predicted[0]) - (observed[2] - observed[0])
        result.append((x, y, z, d1, d2, d3))
    return result


def moments(rows):
    return {
        "matched_samples": len(rows),
        "signed_magnitudes": {
            k: {d: dist([abs(row[i]) for row in rows if direction(row[i]) == d])
                for d in DIRS} for i, k in enumerate(AXES)
        },
        "signed_product_sums_ns2": {
            AXES[i] + ":" + AXES[j]: sum(row[i] * row[j] for row in rows)
            for i, j in combinations(range(6), 2)
        },
    }


def cells(rows, indices):
    out = {}
    for signs in product(DIRS, repeat=len(indices)):
        subset = [r for r in rows if tuple(direction(r[i]) for i in indices) == signs]
        if subset:
            out[":".join(signs)] = moments(subset)
    return out


def oracle(rows, horizon):
    selected = select(rows, horizon)
    return {
        "threshold_order": list(THRESHOLDS),
        "interval_order": list(INTERVALS),
        "complete_case_moments": moments(selected),
        "threshold_sign_cells": cells(selected, (0, 1, 2)),
        "adjacent_interval_sign_cells": cells(selected, (3, 4)),
        "unlisted_sign_cells_are_empty": True,
        **dict.fromkeys(triad.CLAIMS, False),
    }


def at(rows, index=0):
    return build(*rows).report()["landmarks"][index][FIELD]


class OracleTests(unittest.TestCase):
    def test_all_twenty_seven_threshold_signs(self):
        rows = [record((10, 20, 30), (10+x, 20+y, 30+z))
                for x, y, z in product((-1, 0, 1), repeat=3)]
        result = at(rows)
        self.assertEqual(result, oracle(rows, A))
        self.assertEqual(len(result["threshold_sign_cells"]), 27)

    def test_all_nine_adjacent_interval_signs(self):
        rows = [record((10, 20, 30), (10, 20+x, 30+x+y))
                for x, y in product((-1, 0, 1), repeat=2)]
        result = at(rows)
        self.assertEqual(result, oracle(rows, A))
        self.assertEqual(len(result["adjacent_interval_sign_cells"]), 9)

    def test_empty_support_has_no_extrema_or_cells(self):
        result = at([])
        self.assertEqual(result, oracle([], A))
        self.assertEqual(result["threshold_sign_cells"], {})
        self.assertEqual(result["adjacent_interval_sign_cells"], {})

    def test_lower_pair_not_in_full_match_cohort(self):
        rows = [record((1, 3, None), (2, 4, None)),
                record((1, 3, 6), (2, 5, None)),
                record((1, 3, 6), (2, 5, 9))]
        result = at(rows)
        self.assertEqual(result, oracle(rows, A))
        self.assertEqual(result["complete_case_moments"]["matched_samples"], 1)

    def test_short_window_excluded_despite_early_matches(self):
        rows = [record((1, 2, 3), (2, 3, 4), A-1),
                record((1, 2, 3), (2, 3, 4), A)]
        self.assertEqual(at(rows), oracle(rows, A))
        self.assertEqual(at(rows)["complete_case_moments"]["matched_samples"], 1)

    def test_boundary_and_future_crossings(self):
        rows = [record((1, 2, A), (1, 2, A)),
                record((1, 2, A+1), (1, 2, A), B)]
        for i, h in enumerate((A, B)):
            self.assertEqual(at(rows, i), oracle(rows, h))
            self.assertEqual(at(rows, i)["complete_case_moments"]["matched_samples"], i+1)

    def test_zero_interval_and_equal_error(self):
        rows = [record((1, 1, 1), (3, 3, 3))]
        result = at(rows)["complete_case_moments"]
        self.assertEqual(result, moments(select(rows, A)))
        for k in INTERVALS:
            self.assertEqual(result["signed_magnitudes"][k]["same_timestamp"], dist([0]))

    def test_cancellation_of_adjacent_errors(self):
        rows = [record((1, 10, 20), (1, 15, 20))]
        result = at(rows)["complete_case_moments"]
        self.assertEqual(result["signed_product_sums_ns2"]["first_to_half:half_to_full"], -25)
        self.assertEqual(result["signed_magnitudes"]["first_to_full"]["same_timestamp"], dist([0]))

    def test_aligned_interval_errors(self):
        rows = [record((1, 10, 20), (1, 11, 23))]
        result = at(rows)["complete_case_moments"]
        self.assertEqual(result["signed_product_sums_ns2"]["first_to_half:half_to_full"], 2)
        self.assertEqual(result["signed_magnitudes"]["first_to_full"]["observed_earlier"], dist([3]))

    def test_large_signed_products_exact(self):
        h = review.LANDMARKS[-1]
        rows = [record((1, 1, h), (h, h, h), h),
                record((1, h, h), (1, 1, h), h)]
        result = at(rows, 6)
        self.assertEqual(result, oracle(rows, h))
        self.assertEqual(result["complete_case_moments"]["signed_product_sums_ns2"][
            "first_positive:half_order"], (h-1)**2)

    def test_landmark_selection_and_seeded_mixed_inventory(self):
        rng = random.Random(791)
        rows = []
        for h in review.LANDMARKS:
            for _ in range(4):
                a = sorted(rng.randint(1, h) for _ in range(3))
                b = sorted(rng.randint(1, h) for _ in range(3))
                if rng.randrange(3) == 0:
                    b[-1] = None
                rows.append(record(tuple(a), tuple(b), h))
        report = build(*rows).report()
        for h, point in zip(review.LANDMARKS, report["landmarks"]):
            self.assertEqual(point[FIELD], oracle(rows, h))

    def test_insertion_order_independent(self):
        rows = [record((1, 5, 9), (2, 3, 12)), record((1, 6, 10), (1, 7, 8))]
        self.assertEqual(at(rows), at(rows[::-1]))

    def test_all_claims_are_false(self):
        result = at([record((1, 5, 9), (2, 3, 12))])
        for claim in triad.CLAIMS:
            self.assertIs(result[claim], False)


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.rows = [record((1, 5, 9), (2, 3, 12)),
                     record((1, 6, 10), (1, 7, 8)),
                     record((3, 4, None), (3, 4, None))]
        self.cohort = build(*self.rows)
        self.landmark = self.cohort.landmarks[0]
        self.report = self.landmark.report(self.cohort.samples)
        self.state = self.landmark.triad_errors
        self.reference = self.report["joint_threshold_error_support"]

    def test_independent_pair_product_refused(self):
        ref = deepcopy(self.reference)
        ref["observed_stage_cells"]["full_order:full_order"]["joint_matched_errors"][
            "first_positive_to_half_order"]["signed_error_product_sum_ns2"] += 1
        with self.assertRaisesRegex(ValueError, "interval projection"):
            self.state.report(ref)

    def test_independent_pair_direction_refused(self):
        ref = deepcopy(self.reference)
        ref["observed_stage_cells"]["full_order:full_order"]["joint_matched_errors"][
            "first_positive_to_half_order"]["direction_pair_counts"][DIRS[0]][DIRS[0]] += 1
        with self.assertRaisesRegex(ValueError, "direction projection"):
            self.state.report(ref)

    def test_independent_threshold_moment_refused(self):
        ref = deepcopy(self.reference)
        ref["observed_stage_cells"]["full_order:full_order"]["joint_matched_errors"][
            "first_positive_to_half_order"]["lower_timing"][
            "matched_error_magnitude_by_direction"][DIRS[2]]["sum_ns"] += 1
        with self.assertRaisesRegex(ValueError, "threshold projection"):
            self.state.report(ref)

    def test_independent_full_denominator_refused(self):
        ref = deepcopy(self.reference)
        ref["joint_matched_errors"]["first_positive_to_full_order"]["matched_samples"] += 1
        with self.assertRaisesRegex(ValueError, "independent full-match"):
            self.state.report(ref)

    def test_missing_complete_case_cell_refused(self):
        ref = deepcopy(self.reference)
        del ref["observed_stage_cells"]["full_order:full_order"]
        with self.assertRaisesRegex(ValueError, "missing full-match"):
            self.state.report(ref)

    def test_corrupt_product_refused(self):
        self.state.total.products[AXES[0], AXES[1]] = A**3
        with self.assertRaisesRegex(ValueError, "product bound"):
            self.state.report(self.reference)

    def test_cross_moment_identity_refuses_independent_corruption(self):
        report = deepcopy(self.report[FIELD]["complete_case_moments"])
        report["signed_product_sums_ns2"]["first_to_half:half_to_full"] += 1
        with self.assertRaisesRegex(ValueError, "cross-moment identity"):
            triad.reconcile_identities(report)

    def test_missing_sign_cell_refused(self):
        self.state.threshold_cells.pop(next(iter(self.state.threshold_cells)))
        with self.assertRaisesRegex(ValueError, "partition mismatch"):
            self.state.report(self.reference)

    def test_invented_sign_cell_refused(self):
        self.state.interval_cells["unknown"] = triad.Moments(A)
        with self.assertRaisesRegex(ValueError, "inventory"):
            self.state.report(self.reference)

    def test_wrong_sign_key_refused(self):
        key = next(iter(self.state.threshold_cells))
        cell = self.state.threshold_cells.pop(key)
        wrong = ":".join(DIRS[0] if d != DIRS[0] else DIRS[2] for d in key.split(":"))
        self.state.threshold_cells[wrong] = cell
        with self.assertRaisesRegex(ValueError, "sign cell projection"):
            self.state.report(self.reference)

    def test_side_reconciliation_with_empty_and_nonempty_groups(self):
        total = at(self.rows)
        triad.reconcile(total, [at(self.rows[:1]), at(self.rows[1:]), at([])])
        triad.reconcile(at([]), [at([]), at([])])

    def test_side_reconciliation_rejects_missing_cell(self):
        part = at(self.rows)
        part["threshold_sign_cells"].pop(next(iter(part["threshold_sign_cells"])))
        with self.assertRaisesRegex(ValueError, "side sign inventory"):
            triad.reconcile(at(self.rows), [part])

    def test_side_reconciliation_rejects_product_corruption(self):
        part = at(self.rows)
        part["complete_case_moments"]["signed_product_sums_ns2"][
            "first_to_half:half_to_full"] += 1
        with self.assertRaisesRegex(ValueError, "side total"):
            triad.reconcile(at(self.rows), [part])

    def test_side_reconciliation_rejects_positive_claim(self):
        part = at(self.rows)
        part[triad.CLAIMS[0]] = True
        with self.assertRaisesRegex(ValueError, "unsupported claim"):
            triad.reconcile(at(self.rows), [part])


if __name__ == "__main__":
    unittest.main()
