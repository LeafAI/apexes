#!/usr/bin/env python3
"""Compare selected maker-fill timing with the retained eligible tape.

This is an offline prefix diagnostic, not an execution simulator, matching
algorithm, clock synchronization check, or empirical qualification.
"""
import argparse
from bisect import bisect_right
from collections import Counter
from fractions import Fraction
import json
from pathlib import Path
import sys

import acquire_depth_evidence as evidence
import qualify_queue_calibration as base
import review_queue_calibration_numeric as numeric
import review_queue_source_closure as closure
import review_queue_source_coverage as coverage
from review_queue_fit_diagnostics import rational

require = numeric.require
ZERO = Fraction(0)
PARTITIONS = ("training", "holdout")
SIDES = ("Buy", "Sell")
RELATIONS = ("below_strict_prefix", "equal_strict_prefix",
             "within_equal_time_interval", "equal_inclusive_prefix",
             "above_inclusive_prefix")
CLAIMS = (
    "clock_alignment_verified", "trade_to_fill_identity_verified",
    "queue_position_verified", "exchange_execution_latency_verified",
    "prefix_deficits_prove_feed_loss", "prefix_surplus_proves_fill_validity",
    "continuous_order_lifecycle_verified", "independent_provenance_verified",
    "market_completeness_verified", "empirical_calibration_qualified",
    "deployment_authorized",
)


def add(a, b):
    return numeric.bounded(a + b)


def relation(observed, strict, inclusive):
    require(ZERO <= strict <= inclusive and observed > ZERO,
            "invalid timing comparison")
    if observed < strict:
        return RELATIONS[0]
    if observed == strict:
        return RELATIONS[1]
    if observed < inclusive:
        return RELATIONS[2]
    if observed == inclusive:
        return RELATIONS[3]
    return RELATIONS[4]


def prefix_rows(sample, row, order, trades, factor):
    """One pass over ordered eligible prints and grouped recorded fill times.

    Strict prefix excludes prints sharing the fill timestamp. Inclusive
    prefix includes them. No ordering is invented across the two sources.
    """
    accepted = base.timestamp(row["accepted_at"])
    end = base.timestamp(row["observed_until"])
    limit = numeric.positive(row["limit_price"])
    prints = [trade for trade in trades if coverage.eligible(row["side"], limit, trade)]
    fills = order["fills"]
    pointer = 0
    index = 0
    tape = actual = ZERO
    ahead = numeric.representable(sample.visible * factor)
    observations = []
    while index < len(fills):
        when = base.timestamp(fills[index]["timestamp"])
        require(accepted < when <= end, "fill time outside window")
        count = 0
        while index < len(fills) and base.timestamp(fills[index]["timestamp"]) == when:
            actual = numeric.representable(actual + numeric.positive(fills[index]["quantity"]))
            index += 1
            count += 1
        while pointer < len(prints) and prints[pointer][0] < when:
            tape = numeric.representable(tape + prints[pointer][4])
            pointer += 1
        strict = tape
        equal_count = 0
        while pointer < len(prints) and prints[pointer][0] == when:
            tape = numeric.representable(tape + prints[pointer][4])
            pointer += 1
            equal_count += 1
        inclusive = tape
        require(actual <= sample.quantity and inclusive <= sample.traded,
                "prefix outside selected quantity")
        predicted_strict = min(sample.quantity, max(ZERO, strict-ahead))
        predicted_inclusive = min(sample.quantity, max(ZERO, inclusive-ahead))
        observations.append({
            "fill_rows": count,
            "same_time_eligible_print_rows": equal_count,
            "elapsed_ns": numeric.elapsed_ns(accepted, when),
            "observed": actual,
            "strict_tape": strict,
            "inclusive_tape": inclusive,
            "strict_model": predicted_strict,
            "inclusive_model": predicted_inclusive,
        })
    while pointer < len(prints):
        tape = numeric.representable(tape + prints[pointer][4])
        pointer += 1
    require(tape == sample.traded and actual == sample.observed,
            "prefix totals differ from selected horizon")
    return observations


class Summary:
    """Aggregate exact counts, never emit per-order IDs or timestamps."""
    def __init__(self):
        self.samples = self.filled = self.fill_rows = self.groups = 0
        self.tied_groups = self.tied_print_rows = self.deficit_samples = 0
        self.model_deficit_samples = 0
        self.tape = Counter()
        self.model = Counter()
        self.max_tape_deficit = self.max_model_deficit = ZERO
        self.sum_order = self.sum_observed = self.sum_predicted = ZERO
        self.first_times = []
        self.last_times = []

    def record(self, sample, rows, factor):
        self.samples += 1
        self.sum_order = add(self.sum_order, sample.quantity)
        self.sum_observed = add(self.sum_observed, sample.observed)
        self.sum_predicted = add(self.sum_predicted, numeric.predict(sample, factor))
        require(bool(rows) == bool(sample.observed), "fill group accounting mismatch")
        if not rows:
            return
        self.filled += 1
        self.first_times.append(rows[0]["elapsed_ns"])
        self.last_times.append(rows[-1]["elapsed_ns"])
        deficit = model_deficit = ZERO
        previous = ZERO
        previous_time = 0
        for row in rows:
            actual = row["observed"]
            require(previous < actual <= sample.quantity
                    and previous_time < row["elapsed_ns"], "unordered prefix groups")
            previous, previous_time = actual, row["elapsed_ns"]
            self.groups += 1
            self.fill_rows += row["fill_rows"]
            ties = row["same_time_eligible_print_rows"]
            self.tied_groups += int(ties > 0)
            self.tied_print_rows += ties
            self.tape[relation(actual, row["strict_tape"], row["inclusive_tape"])] += 1
            self.model[relation(actual, row["strict_model"], row["inclusive_model"])] += 1
            deficit = max(deficit, actual-row["inclusive_tape"])
            model_deficit = max(model_deficit, actual-row["inclusive_model"])
        require(previous == sample.observed, "final fill group mismatch")
        self.deficit_samples += int(deficit > ZERO)
        self.model_deficit_samples += int(model_deficit > ZERO)
        self.max_tape_deficit = max(self.max_tape_deficit, deficit)
        self.max_model_deficit = max(self.max_model_deficit, model_deficit)

    def report(self):
        require(sum(self.tape.values()) == sum(self.model.values()) == self.groups,
                "prefix relation accounting mismatch")
        require(0 <= self.deficit_samples <= self.filled <= self.samples
                and 0 <= self.model_deficit_samples <= self.filled
                and self.filled <= self.groups <= self.fill_rows
                and self.tied_groups <= self.groups
                and self.tied_groups <= self.tied_print_rows,
                "prefix count mismatch")
        require(len(self.first_times) == len(self.last_times) == self.filled,
                "fill time accounting mismatch")
        require(ZERO <= self.sum_observed <= self.sum_order
                and ZERO <= self.sum_predicted <= self.sum_order,
                "prefix quantity accounting mismatch")
        return {
            "samples": self.samples,
            "samples_with_recorded_fills": self.filled,
            "samples_without_recorded_fills": self.samples-self.filled,
            "maker_fill_rows": self.fill_rows,
            "distinct_fill_timestamp_groups": self.groups,
            "groups_with_same_time_eligible_prints": self.tied_groups,
            "same_time_eligible_print_rows": self.tied_print_rows,
            "tape_prefix_relations": {key: self.tape[key] for key in RELATIONS},
            "fixed_model_prefix_relations": {key: self.model[key] for key in RELATIONS},
            "samples_above_inclusive_tape_prefix": self.deficit_samples,
            "samples_above_inclusive_model_prefix": self.model_deficit_samples,
            "maximum_tape_prefix_deficit_quantity": rational(self.max_tape_deficit),
            "maximum_model_prefix_deficit_quantity": rational(self.max_model_deficit),
            "sum_order_quantity": rational(self.sum_order),
            "sum_observed_horizon_fill_quantity": rational(self.sum_observed),
            "sum_predicted_horizon_fill_quantity": rational(self.sum_predicted),
            "acceptance_to_first_recorded_fill_ns": coverage.distribution(self.first_times),
            "acceptance_to_last_recorded_fill_ns": coverage.distribution(self.last_times),
        }


def reconcile_groups(overall, groups):
    for field in ("samples", "samples_with_recorded_fills", "samples_without_recorded_fills",
                  "maker_fill_rows", "distinct_fill_timestamp_groups",
                  "groups_with_same_time_eligible_prints", "same_time_eligible_print_rows",
                  "samples_above_inclusive_tape_prefix", "samples_above_inclusive_model_prefix"):
        require(overall[field] == sum(group[field] for group in groups),
                "side cohort count mismatch")
    for field in ("tape_prefix_relations", "fixed_model_prefix_relations"):
        for key in RELATIONS:
            require(overall[field][key] == sum(group[field][key] for group in groups),
                    "side cohort relation mismatch")
    for field in ("sum_order_quantity", "sum_observed_horizon_fill_quantity",
                  "sum_predicted_horizon_fill_quantity"):
        def fraction(value):
            return Fraction(int(value["numerator"]), int(value["denominator"]))
        require(fraction(overall[field]) == sum(fraction(group[field]) for group in groups),
                "side cohort quantity mismatch")


def diagnostics(inputs, report, market, orders):
    """Run only within the validated, descriptor-pinned source closure."""
    grid = numeric.review_details(inputs, report)
    _, _, _, trades = closure.market_index(market, inputs)
    times = [trade[0] for trade in trades]
    by_id = {row["order_id"]: row for row in orders["orders"]}
    samples = {sample.order_id: (name, sample)
               for name, group in (("training", grid.training), ("holdout", grid.holdout))
               for sample in group}
    require(len(samples) == len(by_id) == len(inputs["observations"]),
            "timing sample inventory mismatch")
    overall = {name: Summary() for name in PARTITIONS}
    sides = {name: {side: Summary() for side in SIDES} for name in PARTITIONS}
    used = set()
    for row in inputs["observations"]:
        identifier = row["order_id"]
        require(identifier not in used, "duplicate timing sample")
        used.add(identifier)
        name, sample = samples[identifier]
        accepted = base.timestamp(row["accepted_at"])
        end = base.timestamp(row["observed_until"])
        lo, hi = bisect_right(times, accepted), bisect_right(times, end)
        rows = prefix_rows(sample, row, by_id[identifier], trades[lo:hi], grid.selected)
        overall[name].record(sample, rows, grid.selected)
        sides[name][row["side"]].record(sample, rows, grid.selected)
    require(used == set(samples), "timing sample coverage mismatch")
    result = {}
    for name in PARTITIONS:
        total = overall[name].report()
        groups = {side: sides[name][side].report() for side in SIDES}
        reconcile_groups(total, list(groups.values()))
        result[name] = {"overall": total, "passive_side": groups}
    return {"selected_factor": rational(grid.selected), "partitions": result,
            "equal_timestamp_cross_source_order_assumed": False,
            "alternative_holdout_factors_evaluated": False,
            "prediction_is_observed_execution": False,
            **dict.fromkeys(CLAIMS, False)}


def review(root, expected):
    result = closure.review(root, expected, diagnostics=diagnostics)
    for name in PARTITIONS:
        group = result["coverage_diagnostics"]["partitions"][name]["overall"]
        counts = result["sample_counts"][name]
        require(group["samples"] == counts["samples"]
                and group["maker_fill_rows"] == counts["maker_fill_rows"]
                and group["samples_without_recorded_fills"] == counts["zero_fill_samples"],
                "timing/source closure count mismatch")
    return {**result, "kind": "queue_calibration_source_timing_review",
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
        print("Queue calibration source timing review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
