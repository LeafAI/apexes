#!/usr/bin/env python3
"""Selected fixed-horizon maker-fill comparisons, not fill probabilities.

Compare recorded and modeled threshold crossings on the same fully
observed window. Never treat a shorter observation as a negative result
or extrapolate beyond its end. The selected training factor is frozen.
"""
import argparse
from bisect import bisect_right
from collections import Counter
import json
from pathlib import Path
import sys

import acquire_depth_evidence as evidence
import qualify_queue_calibration as base
import review_queue_calibration_numeric as numeric
import review_queue_source_closure as closure
import review_queue_source_crossing as crossing
import review_queue_source_timing as timing
from review_queue_fit_diagnostics import rational

require = numeric.require

# Fixed before reviewing either partition. No data-dependent horizon choice.
LANDMARKS = (1_000_000, 10_000_000, 100_000_000, 1_000_000_000,
             10_000_000_000, 60_000_000_000, 300_000_000_000)
OUTCOMES = ("both", "observed_only", "predicted_only", "neither")
CLAIMS = crossing.CLAIMS + (
    "representative_fill_probability_estimated",
    "noninformative_censoring_verified",
    "unobserved_horizon_outcomes_inferred",
    "landmarks_optimized_on_holdout",
)


def validate_times(times, duration):
    require(type(times) is dict and set(times) == set(crossing.THRESHOLDS),
            "unexpected crossing inventory")
    previous = 0
    missing = False
    for threshold in crossing.THRESHOLDS:
        at = times[threshold]
        if at is None:
            missing = True
        else:
            require(not missing and type(at) is int and previous <= at <= duration
                    and at > 0, "invalid landmark crossing order")
            previous = at


def outcome(observed, predicted):
    if observed:
        return "both" if predicted else "observed_only"
    return "predicted_only" if predicted else "neither"


class Landmark:
    def __init__(self, horizon):
        self.horizon = horizon
        self.eligible = 0
        self.short = 0
        self.counts = {threshold: Counter() for threshold in crossing.THRESHOLDS}

    def add(self, observed, predicted, duration):
        if duration < self.horizon:
            self.short += 1
            return
        self.eligible += 1
        for threshold, counts in self.counts.items():
            a, b = observed[threshold], predicted[threshold]
            counts[outcome(a is not None and a <= self.horizon,
                           b is not None and b <= self.horizon)] += 1

    def report(self, samples):
        require(self.eligible + self.short == samples,
                "landmark window accounting mismatch")
        thresholds = {}
        previous = (self.eligible, self.eligible, self.eligible)
        for name, values in self.counts.items():
            counts = {key: values[key] for key in OUTCOMES}
            require(sum(counts.values()) == self.eligible,
                    "landmark paired outcome mismatch")
            observed = counts["both"] + counts["observed_only"]
            predicted = counts["both"] + counts["predicted_only"]
            current = observed, predicted, counts["both"]
            require(all(a <= b for a, b in zip(current, previous)),
                    "landmark threshold nesting mismatch")
            previous = current
            thresholds[name] = {
                "paired_outcomes": counts,
                "observed_reached": observed,
                "predicted_reached": predicted,
            }
        return {
            "horizon_ns": self.horizon,
            "eligible_samples": self.eligible,
            "excluded_short_windows": self.short,
            "thresholds": thresholds,
        }


class Cohort:
    def __init__(self):
        self.samples = 0
        self.landmarks = [Landmark(horizon) for horizon in LANDMARKS]

    def add(self, observed, predicted, duration):
        require(type(duration) is int and duration > 0, "invalid window")
        validate_times(observed, duration)
        validate_times(predicted, duration)
        self.samples += 1
        for point in self.landmarks:
            point.add(observed, predicted, duration)

    def report(self):
        rows = [point.report(self.samples) for point in self.landmarks]
        previous = self.samples
        for row in rows:
            require(row["eligible_samples"] <= previous, "increasing risk inventory")
            previous = row["eligible_samples"]
        # Outcomes need not be monotone across horizons: the eligible set
        # changes with duration. Only threshold nesting within a row holds.
        return {"samples": self.samples, "landmarks": rows}


def reconcile(total, groups):
    require(total["samples"] == sum(group["samples"] for group in groups),
            "landmark side sample mismatch")
    require([row["horizon_ns"] for row in total["landmarks"]] == list(LANDMARKS),
            "unexpected overall landmarks")
    for group in groups:
        require([row["horizon_ns"] for row in group["landmarks"]] == list(LANDMARKS),
                "unexpected side landmarks")
    for i, row in enumerate(total["landmarks"]):
        parts = [group["landmarks"][i] for group in groups]
        for key in ("eligible_samples", "excluded_short_windows"):
            require(row[key] == sum(part[key] for part in parts),
                    "landmark side denominator mismatch")
        for name in crossing.THRESHOLDS:
            a = row["thresholds"][name]
            b = [part["thresholds"][name] for part in parts]
            for key in OUTCOMES:
                require(a["paired_outcomes"][key] ==
                        sum(p["paired_outcomes"][key] for p in b),
                        "landmark side paired count mismatch")
            for key in ("observed_reached", "predicted_reached"):
                require(a[key] == sum(p[key] for p in b),
                        "landmark side threshold count mismatch")


def diagnostics(inputs, report, market, orders):
    grid = numeric.review_details(inputs, report)
    _, _, _, trades = closure.market_index(market, inputs)
    times = [trade[0] for trade in trades]
    by_id = {order["order_id"]: order for order in orders["orders"]}
    samples = {sample.order_id: (name, sample)
               for name, group in (("training", grid.training), ("holdout", grid.holdout))
               for sample in group}
    require(len(samples) == len(by_id) == len(inputs["observations"]),
            "landmark inventory mismatch")
    totals = {name: Cohort() for name in timing.PARTITIONS}
    sides = {name: {side: Cohort() for side in timing.SIDES}
             for name in timing.PARTITIONS}
    used = set()
    for row in inputs["observations"]:
        identifier = row["order_id"]
        require(identifier not in used, "duplicate landmark sample")
        used.add(identifier)
        name, sample = samples[identifier]
        lo = bisect_right(times, base.timestamp(row["accepted_at"]))
        hi = bisect_right(times, base.timestamp(row["observed_until"]))
        values = crossing.crossing_times(sample, row, by_id[identifier],
                                        trades[lo:hi], grid.selected)
        totals[name].add(*values)
        sides[name][row["side"]].add(*values)
    require(used == set(samples) == set(by_id), "landmark inventory coverage mismatch")
    partitions = {}
    for name in timing.PARTITIONS:
        total = totals[name].report()
        groups = {side: cohort.report() for side, cohort in sides[name].items()}
        reconcile(total, list(groups.values()))
        partitions[name] = {"overall": total, "passive_side": groups}
    return {
        "selected_factor": rational(grid.selected),
        "fixed_landmarks_ns": list(LANDMARKS),
        "short_windows_excluded_even_if_threshold_reached": True,
        "landmark_boundary_inclusive": True,
        "alternative_holdout_factors_evaluated": False,
        "equal_timestamp_cross_source_order_assumed": False,
        "partitions": partitions,
        **dict.fromkeys(CLAIMS, False),
    }


def review(root, expected):
    result = closure.review(root, expected, diagnostics=diagnostics)
    for name in timing.PARTITIONS:
        group = result["coverage_diagnostics"]["partitions"][name]["overall"]
        counts = result["sample_counts"][name]
        require(group["samples"] == counts["samples"], "landmark/source sample mismatch")
        for row in group["landmarks"]:
            require(row["thresholds"]["first_positive"]["observed_reached"]
                    <= counts["samples"] - counts["zero_fill_samples"],
                    "landmark/source positive mismatch")
            require(row["thresholds"]["full_order"]["observed_reached"]
                    <= counts["full_fill_samples"], "landmark/source full mismatch")
    return {**result, "kind": "queue_calibration_source_landmark_review",
            **dict.fromkeys(CLAIMS, False)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = review(args.root, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, ArithmeticError, RecursionError,
            evidence.AcquisitionError):
        print("Queue calibration source landmark review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
