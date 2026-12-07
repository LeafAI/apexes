"""Same-sample timing-error moments for fully matched fixed landmarks."""
from itertools import combinations, product

import queue_joint_threshold_error_support as joint
import queue_landmark_error_support as errors
import queue_threshold_progression_support as progression

require = errors.require
THRESHOLDS = joint.THRESHOLDS
DIRECTIONS = errors.DIRECTIONS
INTERVALS = ("first_to_half", "half_to_full", "first_to_full")
AXES = THRESHOLDS + INTERVALS
PAIRS = tuple(combinations(AXES, 2))
CLAIMS = ("complete_case_cohort_is_representative",
          "interval_error_association_is_causation",
          "unmatched_timing_errors_imputed",
          "holdout_factor_reselected")


def signed(stats):
    return stats["observed_earlier"]["sum_ns"] - stats["predicted_earlier"]["sum_ns"]


def squares(stats):
    return sum(row["sum_squared_ns2"] for row in stats.values())


def count(stats):
    return sum(row["count"] for row in stats.values())


def pair_key(a, b):
    return a + ":" + b


class Moments:
    def __init__(self, horizon):
        self.horizon = horizon
        self.n = 0
        self.magnitudes = {
            k: {d: errors.Magnitudes() for d in DIRECTIONS} for k in AXES
        }
        self.products = dict.fromkeys(PAIRS, 0)

    def add(self, values):
        require(len(values) == len(AXES), "triad coordinate inventory")
        self.n += 1
        for k, x in zip(AXES, values):
            self.magnitudes[k][joint.direction(x)].add(abs(x))
        for i, j in combinations(range(len(values)), 2):
            self.products[AXES[i], AXES[j]] += values[i] * values[j]

    def report(self):
        require(type(self.n) is int and self.n >= 0, "triad denominator")
        result = {}
        for k, group in self.magnitudes.items():
            # Both crossing errors and differences of nonnegative intervals
            # are bounded by horizon minus one.
            row = {d: m.report(m.count, self.horizon - 1) for d, m in group.items()}
            require(count(row) == self.n and row["same_timestamp"]["sum_ns"] == 0
                    and all(not row[d]["count"] or row[d]["minimum_ns"] > 0
                            for d in DIRECTIONS if d != "same_timestamp"),
                    "triad signed magnitude inventory")
            result[k] = row
        require(set(self.products) == set(PAIRS), "triad product inventory")
        products = {}
        for (a, b), value in self.products.items():
            require(type(value) is int and value * value <= squares(result[a]) * squares(result[b]),
                    "triad product bound")
            covariance = self.n * value - signed(result[a]) * signed(result[b])
            var_a = self.n * squares(result[a]) - signed(result[a]) ** 2
            var_b = self.n * squares(result[b]) - signed(result[b]) ** 2
            require(covariance * covariance <= var_a * var_b, "triad centered product bound")
            products[pair_key(a, b)] = value
        report = {"matched_samples": self.n, "signed_magnitudes": result,
                  "signed_product_sums_ns2": products}
        reconcile_identities(report)
        return report


def reconcile_identities(report):
    """Check linear relations and every cross-moment projection."""
    stats = report["signed_magnitudes"]
    products = report["signed_product_sums_ns2"]

    def cross(a, b):
        if a == b:
            return squares(stats[a])
        if AXES.index(a) > AXES.index(b):
            a, b = b, a
        return products[pair_key(a, b)]

    relations = (
        (THRESHOLDS[0], INTERVALS[0], THRESHOLDS[1]),
        (THRESHOLDS[1], INTERVALS[1], THRESHOLDS[2]),
        (THRESHOLDS[0], INTERVALS[2], THRESHOLDS[2]),
        (INTERVALS[0], INTERVALS[1], INTERVALS[2]),
    )
    for a, b, c in relations:
        require(signed(stats[a]) + signed(stats[b]) == signed(stats[c]),
                "triad signed sum identity")
        for k in AXES:
            require(cross(a, k) + cross(b, k) == cross(c, k),
                    "triad cross-moment identity")


def combine(parts):
    return {
        "matched_samples": sum(p["matched_samples"] for p in parts),
        "signed_magnitudes": {
            k: {d: joint.combine_distribution([p["signed_magnitudes"][k][d] for p in parts])
                for d in DIRECTIONS} for k in AXES
        },
        "signed_product_sums_ns2": {
            pair_key(a, b): sum(p["signed_product_sums_ns2"][pair_key(a, b)] for p in parts)
            for a, b in PAIRS
        },
    }


def validate_sign_cells(cells, axes, total):
    expected = {":".join(v) for v in product(DIRECTIONS, repeat=len(axes))}
    require(set(cells) <= expected, "triad sign cell inventory")
    for key, cell in cells.items():
        require(cell["matched_samples"] > 0, "empty triad sign cell")
        for axis, d in zip(axes, key.split(":")):
            group = cell["signed_magnitudes"][axis]
            require(group[d]["count"] == cell["matched_samples"]
                    and all(not group[other]["count"] for other in DIRECTIONS if other != d),
                    "triad sign cell projection")
    require(combine(list(cells.values())) == total, "triad sign cell partition mismatch")


def validate_reference(total, threshold_cells, full):
    stats = total["signed_magnitudes"]
    require(total["matched_samples"] == full["samples"], "triad full-match denominator")
    for lo, hi in joint.PAIRS:
        reference = full["joint_matched_errors"][lo + "_to_" + hi]
        require(reference["matched_samples"] == total["matched_samples"],
                "triad pair denominator")
        for k, key in ((lo, "lower_timing"), (hi, "upper_timing")):
            require(stats[k] == reference[key]["matched_error_magnitude_by_direction"],
                    "triad matched threshold projection")
        i = joint.PAIRS.index((lo, hi))
        interval = (INTERVALS[0], INTERVALS[2], INTERVALS[1])[i]
        require(stats[interval] == reference["error_difference_by_direction"]
                and total["signed_product_sums_ns2"][pair_key(lo, hi)]
                == reference["signed_error_product_sum_ns2"],
                "triad matched interval projection")
        for a, b in product(DIRECTIONS, repeat=2):
            n = sum(cell["matched_samples"] for key, cell in threshold_cells.items()
                    if key.split(":")[THRESHOLDS.index(lo)] == a
                    and key.split(":")[THRESHOLDS.index(hi)] == b)
            require(n == reference["direction_pair_counts"][a][b],
                    "triad pair direction projection")


class Support:
    def __init__(self, horizon):
        require(type(horizon) is int and horizon > 0, "invalid triad horizon")
        self.horizon = horizon
        self.total = Moments(horizon)
        self.threshold_cells = {}
        self.interval_cells = {}

    def add(self, observed, predicted):
        a, b = (progression.reached(t, self.horizon) for t in (observed, predicted))
        if len(a) != 3 or len(b) != 3:
            return
        x, y, z = (p - o for o, p in zip(a, b))
        values = (x, y, z, y - x, z - y, z - x)
        self.total.add(values)
        # Sparse fixed partitions: at most 27 and nine cells.
        for cells, subset in ((self.threshold_cells, values[:3]),
                              (self.interval_cells, values[3:5])):
            key = ":".join(joint.direction(value) for value in subset)
            if key not in cells:
                cells[key] = Moments(self.horizon)
            cells[key].add(values)

    def report(self, joint_report):
        total = self.total.report()
        threshold = {k: v.report() for k, v in sorted(self.threshold_cells.items())}
        interval = {k: v.report() for k, v in sorted(self.interval_cells.items())}
        validate_sign_cells(threshold, THRESHOLDS, total)
        validate_sign_cells(interval, INTERVALS[:2], total)
        full = joint_report["observed_stage_cells"].get("full_order:full_order")
        if full is None:
            require(total["matched_samples"] == 0, "triad missing full-match cell")
        else:
            validate_reference(total, threshold, full)
        require(total["matched_samples"] ==
                joint_report["joint_matched_errors"]["first_positive_to_full_order"]["matched_samples"],
                "triad independent full-match denominator")
        return {
            "threshold_order": list(THRESHOLDS), "interval_order": list(INTERVALS),
            "complete_case_moments": total, "threshold_sign_cells": threshold,
            "adjacent_interval_sign_cells": interval,
            "unlisted_sign_cells_are_empty": True,
            **dict.fromkeys(CLAIMS, False),
        }


def reconcile(total, parts):
    require(total["threshold_order"] == list(THRESHOLDS)
            and total["interval_order"] == list(INTERVALS), "triad partition axes")
    for p in parts:
        require(p["threshold_order"] == total["threshold_order"]
                and p["interval_order"] == total["interval_order"], "triad partition axes")
    require(total["complete_case_moments"] == combine([p["complete_case_moments"] for p in parts]),
            "triad side total mismatch")
    for field in ("threshold_sign_cells", "adjacent_interval_sign_cells"):
        cells = total[field]
        require(set(cells) == set().union(*(set(p[field]) for p in parts)),
                "triad side sign inventory mismatch")
        for key, cell in cells.items():
            require(cell == combine([p[field][key] for p in parts if key in p[field]]),
                    "triad side sign cell mismatch")
    for p in [total, *parts]:
        require(p["unlisted_sign_cells_are_empty"] is True
                and all(p[k] is False for k in CLAIMS), "triad unsupported claim")
