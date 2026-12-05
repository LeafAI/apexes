#!/usr/bin/env python3
"""Offline fixed-factor fill crossing diagnostics (F03.02), not qualification."""
import argparse
from bisect import bisect_right
from collections import Counter
from fractions import Fraction
from itertools import groupby
import json
from pathlib import Path
import sys

import acquire_depth_evidence as evidence
import qualify_queue_calibration as base
import review_queue_calibration_numeric as numeric
import review_queue_source_closure as closure
import review_queue_source_coverage as coverage
import review_queue_source_timing as timing
from review_queue_fit_diagnostics import rational

require = numeric.require
ZERO = Fraction(0)
THRESHOLDS = ("first_positive", "half_order", "full_order")
OUTCOMES = ("neither", "observed_only", "predicted_only",
            "observed_earlier", "same_timestamp", "predicted_earlier")
CLAIMS = timing.CLAIMS + ("censored_order_never_fills",
                         "model_crossing_is_actual_execution",
                         "crossing_difference_is_exchange_latency")


def crossed(quantity, order_quantity, threshold):
    require(ZERO <= quantity <= order_quantity and order_quantity > ZERO,
            "invalid crossing quantity")
    if threshold == "first_positive":
        return quantity > ZERO
    if threshold == "half_order":
        # Compare exact rational quantities without rounding half a lot.
        return quantity >= order_quantity / 2
    require(threshold == "full_order", "unknown crossing threshold")
    return quantity == order_quantity


def update_crossings(result, quantity, order_quantity, elapsed):
    for threshold in THRESHOLDS:
        if result[threshold] is None and crossed(quantity, order_quantity, threshold):
            result[threshold] = elapsed


def blank():
    return dict.fromkeys(THRESHOLDS)


def verify_crossings(result, quantity, order_quantity, duration):
    previous = 0
    for threshold in THRESHOLDS:
        value = result[threshold]
        require((value is not None) == crossed(quantity, order_quantity, threshold),
                "crossing/horizon mismatch")
        if value is not None:
            require(type(value) is int and 0 < value <= duration and value >= previous,
                    "crossing time outside ordered window")
            previous = value


def crossing_times(sample, row, order, trades, factor):
    """Group equal timestamps independently; scan each eligible print once."""
    start = base.timestamp(row["accepted_at"])
    end = base.timestamp(row["observed_until"])
    duration = numeric.elapsed_ns(start, end)
    require(duration > 0, "invalid crossing window")
    limit = numeric.positive(row["limit_price"])
    ahead = numeric.representable(sample.visible * factor)
    tape = ZERO
    predicted = ZERO
    predicted_times = blank()
    observed_times = blank()
    previous = start
    for when, group in groupby(trades, key=lambda trade: trade[0]):
        require(previous < when <= end, "unordered crossing tape")
        previous = when
        for trade in group:
            if coverage.eligible(row["side"], limit, trade):
                tape = numeric.representable(tape + trade[4])
        predicted = min(sample.quantity, max(ZERO, tape - ahead))
        update_crossings(predicted_times, predicted, sample.quantity,
                         numeric.elapsed_ns(start, when))
    actual = ZERO
    previous = start
    for when, group in groupby(order["fills"], key=lambda fill: base.timestamp(fill["timestamp"])):
        require(previous < when <= end, "unordered recorded fill crossing")
        previous = when
        for fill in group:
            actual = numeric.representable(actual + numeric.positive(fill["quantity"]))
        update_crossings(observed_times, actual, sample.quantity,
                         numeric.elapsed_ns(start, when))
    require(tape == sample.traded and actual == sample.observed
            and predicted == numeric.predict(sample, factor), "crossing horizon totals mismatch")
    verify_crossings(observed_times, actual, sample.quantity, duration)
    verify_crossings(predicted_times, predicted, sample.quantity, duration)
    return observed_times, predicted_times, duration


def outcome(observed, predicted):
    if observed is None:
        return "neither" if predicted is None else "predicted_only"
    if predicted is None:
        return "observed_only"
    if observed < predicted:
        return "observed_earlier"
    if predicted < observed:
        return "predicted_earlier"
    return "same_timestamp"


class Threshold:
    def __init__(self):
        self.counts = Counter()
        self.observed = []
        self.predicted = []
        self.observed_earlier = []
        self.predicted_earlier = []
        self.observed_censored = []
        self.predicted_censored = []

    def add(self, observed, predicted, duration):
        kind = outcome(observed, predicted)
        self.counts[kind] += 1
        for value, reached, censored in (
                (observed, self.observed, self.observed_censored),
                (predicted, self.predicted, self.predicted_censored)):
            if value is None:
                censored.append(duration)
            else:
                require(type(value) is int and 0 < value <= duration,
                        "invalid threshold time")
                reached.append(value)
        if kind == "observed_earlier":
            self.observed_earlier.append(predicted - observed)
        if kind == "predicted_earlier":
            self.predicted_earlier.append(observed - predicted)

    def report(self, samples):
        counts = {key: self.counts[key] for key in OUTCOMES}
        require(sum(counts.values()) == samples, "crossing outcome count mismatch")
        require(len(self.observed) + len(self.observed_censored)
                == len(self.predicted) + len(self.predicted_censored) == samples,
                "crossing censoring mismatch")
        require(len(self.observed_censored) == counts["neither"] + counts["predicted_only"]
                and len(self.predicted_censored) == counts["neither"] + counts["observed_only"],
                "crossing censoring outcome mismatch")
        require(len(self.observed_earlier) == counts["observed_earlier"]
                and len(self.predicted_earlier) == counts["predicted_earlier"],
                "crossing difference count mismatch")
        return {"outcomes": counts,
                "observed_reached_ns": coverage.distribution(self.observed),
                "predicted_reached_ns": coverage.distribution(self.predicted),
                "observed_earlier_difference_ns": coverage.distribution(self.observed_earlier),
                "predicted_earlier_difference_ns": coverage.distribution(self.predicted_earlier),
                "observed_right_censored_at_ns": coverage.distribution(self.observed_censored),
                "predicted_right_censored_at_ns": coverage.distribution(self.predicted_censored)}


class Cohort:
    def __init__(self):
        self.samples = 0
        self.thresholds = {name: Threshold() for name in THRESHOLDS}

    def add(self, observed, predicted, duration):
        require(type(duration) is int and duration > 0, "invalid censoring duration")
        self.samples += 1
        for name, threshold in self.thresholds.items():
            threshold.add(observed[name], predicted[name], duration)

    def report(self):
        result = {name: threshold.report(self.samples)
                  for name, threshold in self.thresholds.items()}
        for field in ("observed_reached_ns", "predicted_reached_ns"):
            counts = [result[name][field]["count"] for name in THRESHOLDS]
            require(counts[0] >= counts[1] >= counts[2], "nonmonotonic threshold counts")
        return {"samples": self.samples, "thresholds": result}


def reconcile_cohorts(total, groups):
    require(total["samples"] == sum(group["samples"] for group in groups),
            "crossing side sample mismatch")
    for name in THRESHOLDS:
        target = total["thresholds"][name]
        parts = [group["thresholds"][name] for group in groups]
        for key in OUTCOMES:
            require(target["outcomes"][key] == sum(p["outcomes"][key] for p in parts),
                    "crossing side outcome mismatch")
        for key, value in target.items():
            if key == "outcomes":
                continue
            require(value["count"] == sum(p[key]["count"] for p in parts),
                    "crossing side distribution mismatch")
            nonempty = [p[key] for p in parts if p[key]["count"]]
            if nonempty:
                require(value["minimum"] == min(p["minimum"] for p in nonempty)
                        and value["maximum"] == max(p["maximum"] for p in nonempty),
                        "crossing side extrema mismatch")


def diagnostics(inputs, report, market, orders):
    grid = numeric.review_details(inputs, report)
    _, _, _, trades = closure.market_index(market, inputs)
    times = [trade[0] for trade in trades]
    by_id = {row["order_id"]: row for row in orders["orders"]}
    samples = {sample.order_id: (name, sample)
               for name, group in (("training", grid.training), ("holdout", grid.holdout))
               for sample in group}
    require(len(samples) == len(by_id) == len(inputs["observations"]),
            "crossing inventory mismatch")
    totals = {name: Cohort() for name in timing.PARTITIONS}
    sides = {name: {side: Cohort() for side in timing.SIDES} for name in timing.PARTITIONS}
    used = set()
    for row in inputs["observations"]:
        identifier = row["order_id"]
        require(identifier not in used, "duplicate crossing sample")
        used.add(identifier)
        name, sample = samples[identifier]
        lo = bisect_right(times, base.timestamp(row["accepted_at"]))
        hi = bisect_right(times, base.timestamp(row["observed_until"]))
        values = crossing_times(sample, row, by_id[identifier], trades[lo:hi], grid.selected)
        totals[name].add(*values)
        sides[name][row["side"]].add(*values)
    require(used == set(samples), "crossing inventory coverage mismatch")
    partitions = {}
    for name in timing.PARTITIONS:
        total = totals[name].report()
        groups = {side: cohort.report() for side, cohort in sides[name].items()}
        reconcile_cohorts(total, list(groups.values()))
        partitions[name] = {"overall": total, "passive_side": groups}
    return {"selected_factor": rational(grid.selected), "partitions": partitions,
            "alternative_holdout_factors_evaluated": False,
            "equal_timestamp_cross_source_order_assumed": False,
            **dict.fromkeys(CLAIMS, False)}


def review(root, expected):
    result = closure.review(root, expected, diagnostics=diagnostics)
    for name in timing.PARTITIONS:
        group = result["coverage_diagnostics"]["partitions"][name]["overall"]
        counts = result["sample_counts"][name]
        require(group["samples"] == counts["samples"], "crossing/source sample mismatch")
        require(group["thresholds"]["first_positive"]["observed_reached_ns"]["count"]
                == counts["samples"] - counts["zero_fill_samples"],
                "crossing/source positive mismatch")
        require(group["thresholds"]["full_order"]["observed_reached_ns"]["count"]
                == counts["full_fill_samples"], "crossing/source full mismatch")
    return {**result, "kind": "queue_calibration_source_crossing_review",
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
        print("Queue calibration source crossing review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
