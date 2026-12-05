#!/usr/bin/env python3
"""Describe chronological support and fixed-factor error on selected queue evidence.

A time interval between retained observations is not attested feed coverage.
No alternate factor is fitted, and no empirical or deployment claim is made.
"""
import argparse
from collections import Counter
from fractions import Fraction
import json
from pathlib import Path
import sys

import acquire_depth_evidence as evidence
import qualify_queue_calibration as base
import review_queue_calibration_numeric as numeric
import review_queue_cohorts as cohorts
from review_queue_fit_diagnostics import rational

require = numeric.require
DIRECTIONS = ("under", "exact", "over")
SEQUENCE_CLASSES = ("advanced", "equal", "regressed", "missing")
EPOCH = base.timestamp("1970-01-01T00:00:00Z")


def stamp(value):
    return numeric.elapsed_ns(EPOCH, base.timestamp(value))


def distribution(values):
    """Exact nearest-rank percentiles; empty distributions have null means."""
    require(all(type(v) is int and v >= 0 for v in values),
            "invalid temporal duration")
    ordered = sorted(values)
    n = len(ordered)
    def percentile(p):
        return ordered[(n*p+99)//100-1] if n else None
    return {
        "count": n,
        "sum_ns": sum(ordered),
        "min_ns": ordered[0] if n else None,
        "max_ns": ordered[-1] if n else None,
        "mean_ns": rational(Fraction(sum(ordered), n)) if n else None,
        "p50_ns": percentile(50),
        "p95_ns": percentile(95),
        "p99_ns": percentile(99),
    }


def sequence_class(previous, current):
    if previous is None or current is None:
        return "missing"
    return "advanced" if current > previous else "equal" if current == previous else "regressed"


def sequence_summary(values):
    require(all(v is None or (type(v) is int and 0 <= v < 2**64) for v in values),
            "invalid snapshot sequence")
    counts = Counter(sequence_class(a, b) for a,b in zip(values,values[1:]))
    require(sum(counts.values()) == max(0,len(values)-1), "sequence count mismatch")
    return {
        "snapshots_with_sequence": sum(v is not None for v in values),
        "snapshots_without_sequence": sum(v is None for v in values),
        "adjacent_pairs": {name: counts[name] for name in SEQUENCE_CLASSES},
        "native_continuity_verified": False,
    }


def tape_timing(row, accepted, end):
    """Classify retained timestamps, including gaps to observation boundaries."""
    times = [stamp(trade["timestamp"]) for trade in row["trades"]]
    previous = accepted
    gaps = []
    equal_pairs = 0
    for index, time in enumerate(times):
        require(accepted < time <= end and previous <= time,
                "invalid retained trade timestamp")
        gap = time-previous
        gaps.append(gap)
        if index and gap == 0:
            equal_pairs += 1
        previous = time
    tail = end-previous
    require(tail >= 0 and sum(gaps)+tail == end-accepted,
            "tape duration mismatch")
    return {
        "rows": len(times),
        "same_timestamp_pairs": equal_pairs,
        "inter_print_gaps": gaps[1:],
        "first_print_wait": gaps[0] if times else None,
        "last_print_to_end": tail if times else None,
        "maximum_spacing": max([tail]+gaps),
        "empty_horizon": end-accepted if not times else None,
    }


def chronology(rows):
    require(bool(rows), "empty temporal partition")
    previous_end = None
    starts, ends, ages, horizons, gaps = [], [], [], [], []
    sequences, first_prints, tails, spacings, empty_horizons, print_gaps = [], [], [], [], [], []
    trade_rows = same_time_pairs = orders_with_trades = 0
    for row in rows:
        start, accepted, end = (stamp(row["snapshot"]["timestamp"]),
                                stamp(row["accepted_at"]), stamp(row["observed_until"]))
        require(start <= accepted < end, "invalid observation interval")
        if previous_end is not None:
            require(previous_end < start, "overlapping retained observation intervals")
            gaps.append(start-previous_end)
        starts.append(start)
        ends.append(end)
        ages.append(accepted-start)
        horizons.append(end-accepted)
        sequences.append(row["snapshot"].get("sequence"))
        previous_end = end
        tape = tape_timing(row, accepted, end)
        trade_rows += tape["rows"]
        same_time_pairs += tape["same_timestamp_pairs"]
        spacings.append(tape["maximum_spacing"])
        print_gaps.extend(tape["inter_print_gaps"])
        if tape["rows"]:
            orders_with_trades += 1
            first_prints.append(tape["first_print_wait"])
            tails.append(tape["last_print_to_end"])
        else:
            empty_horizons.append(tape["empty_horizon"])
    span = ends[-1]-starts[0]
    selected_windows = sum(ages)+sum(horizons)
    require(span > 0 and span == selected_windows+sum(gaps),
            "partition span does not reconcile")
    require(trade_rows == orders_with_trades+len(print_gaps),
            "retained print counts do not reconcile")
    require(orders_with_trades+len(empty_horizons) == len(rows),
            "empty horizon accounting mismatch")
    return {
        "orders": len(rows),
        "first_snapshot_unix_ns": str(starts[0]),
        "last_observation_end_unix_ns": str(ends[-1]),
        "elapsed_span_ns": span,
        "selected_window_duration_ns": selected_windows,
        "between_selected_windows_ns": sum(gaps),
        "selected_window_fraction_of_span": rational(Fraction(selected_windows,span)),
        "snapshot_age": distribution(ages),
        "observation_horizon": distribution(horizons),
        "between_selected_windows": distribution(gaps),
        "snapshot_sequences": sequence_summary(sequences),
        "retained_tape": {
            "rows": trade_rows,
            "orders_with_prints": orders_with_trades,
            "orders_without_prints": len(empty_horizons),
            "adjacent_same_timestamp_pairs": same_time_pairs,
            "first_print_wait": distribution(first_prints),
            "last_print_to_end": distribution(tails),
            "within_order_adjacent_print_spacing": distribution(print_gaps),
            "maximum_spacing_per_order_including_boundaries": distribution(spacings),
            "empty_observation_horizon": distribution(empty_horizons),
        },
    }


def eligible_tape(samples, rows):
    """Distinguish all retained prints from model-eligible print timing."""
    require(len(samples) == len(rows), "eligible tape partition mismatch")
    counts = Counter()
    first, tail, spacing, empty = [], [], [], []
    total_eligible = Fraction(0)
    for sample, row in zip(samples, rows):
        require(sample.order_id == row["order_id"], "eligible tape identity mismatch")
        side, limit = row["side"], numeric.positive(row["limit_price"])
        require(side in ("Buy", "Sell"), "invalid passive side")
        eligible = []
        volume = Fraction(0)
        for trade in row["trades"]:
            aggressor = trade["side"]
            price = numeric.positive(trade["price"])
            quantity = numeric.positive(trade["quantity"])
            require(aggressor in ("Buy", "Sell"), "invalid aggressor")
            if aggressor == side:
                counts["same_side"] += 1
            elif (side == "Buy" and price > limit or
                  side == "Sell" and price < limit):
                counts["opposite_side_outside_limit"] += 1
            else:
                counts["eligible"] += 1
                eligible.append(trade)
                volume = numeric.representable(volume+quantity)
        require(volume == sample.traded, "eligible tape volume mismatch")
        total_eligible = numeric.bounded(total_eligible+volume)
        accepted = stamp(row["accepted_at"])
        end = stamp(row["observed_until"])
        tape = tape_timing({"trades":eligible},accepted,end)
        spacing.append(tape["maximum_spacing"])
        if eligible:
            first.append(tape["first_print_wait"])
            tail.append(tape["last_print_to_end"])
        else:
            empty.append(tape["empty_horizon"])
    require(sum(counts.values()) == sum(len(row["trades"]) for row in rows),
            "eligible tape row count mismatch")
    require(len(first)+len(empty) == len(rows), "eligible order count mismatch")
    return {
        "rows_by_model_eligibility": {
            key:counts[key] for key in ("same_side","opposite_side_outside_limit","eligible")
        },
        "sum_eligible_quantity": rational(total_eligible),
        "orders_with_eligible_prints": len(first),
        "orders_without_eligible_prints": len(empty),
        "first_eligible_print_wait": distribution(first),
        "last_eligible_print_to_end": distribution(tail),
        "maximum_eligible_spacing_per_order_including_boundaries": distribution(spacing),
        "no_eligible_print_observation_horizon": distribution(empty),
    }


def residual_runs(errors):
    """Contiguous signs in order-index order, not a time-series significance test."""
    count = Counter()
    longest = {name: 0 for name in DIRECTIONS}
    runs = {name: 0 for name in DIRECTIONS}
    previous = None
    length = 0
    transitions = 0
    for error in errors:
        sign = "under" if error < 0 else "over" if error > 0 else "exact"
        count[sign] += 1
        if sign != previous:
            transitions += int(previous is not None)
            runs[sign] += 1
            length = 0
            previous = sign
        length += 1
        longest[sign] = max(longest[sign],length)
    require(sum(runs.values()) == transitions+int(bool(errors)),
            "residual run accounting mismatch")
    return {
        "counts": {name: count[name] for name in DIRECTIONS},
        "runs": runs,
        "longest_run_orders": longest,
        "adjacent_sign_changes": transitions,
    }


def fixed_factor_partition(samples, rows, selected):
    require(bool(samples) and len(samples) == len(rows),
            "sample/row partition mismatch")
    require([sample.order_id for sample in samples] == [row["order_id"] for row in rows],
            "chronological sample identity mismatch")
    whole = cohorts.Totals()
    halves = (cohorts.Totals(), cohorts.Totals())
    # The earlier half receives the extra row when the size is odd.
    # Split strictly by count, never by prediction or label.
    split = (len(samples)+1)//2
    errors = []
    for index,sample in enumerate(samples):
        prediction = numeric.predict(sample,selected)
        error = numeric.bounded((prediction-sample.observed)/sample.quantity)
        errors.append(error)
        whole.add(sample,prediction)
        halves[int(index >= split)].add(sample,prediction)
    combined = cohorts.Totals()
    for group in halves:
        combined.merge(group)
    require(combined.signature() == whole.signature(), "chronological halves mismatch")
    runs = residual_runs(errors)
    require(runs["counts"] == whole.report()["error_directions"], "residual signs mismatch")
    support = chronology(rows)
    support["model_eligible_tape"] = eligible_tape(samples,rows)
    return {
        "temporal_support": support,
        "fixed_factor_errors": {
            "overall": whole.report(),
            "earlier_half_by_order_count": halves[0].report(),
            "later_half_by_order_count": halves[1].report(),
            "residual_sign_runs": runs,
        },
    }


def diagnostics(inputs, report):
    grid = numeric.review_details(inputs,report)
    _,orders,holdout_ids = base.input_shape(inputs)
    # Besides the existing factor and market-row limits, cap extra per-order work.
    require(len(orders)*8 <= numeric.MAX_GRID_WORK, "temporal work budget exceeded")
    train_rows = [orders[sample.order_id] for sample in grid.training]
    test_rows = [orders[sample.order_id] for sample in grid.holdout]
    require([row["order_id"] for row in train_rows+test_rows] == list(orders),
            "partition chronology mismatch")
    require([row["order_id"] for row in test_rows] == holdout_ids,
            "holdout identity mismatch")
    training = fixed_factor_partition(grid.training,train_rows,grid.selected)
    holdout = fixed_factor_partition(grid.holdout,test_rows,grid.selected)
    boundary = stamp(inputs["holdout_start"])
    training_end = stamp(train_rows[-1]["observed_until"])
    holdout_start = stamp(test_rows[0]["snapshot"]["timestamp"])
    require(training_end < boundary <= holdout_start, "invalid holdout boundary")
    train_gap, test_gap = boundary-training_end, holdout_start-boundary
    train_error = training["fixed_factor_errors"]["overall"]
    test_error = holdout["fixed_factor_errors"]["overall"]
    def fraction(field):
        def decode(value):
            return Fraction(int(value["numerator"]),int(value["denominator"]))
        return rational(decode(test_error[field])-decode(train_error[field]))
    return {
        "selected_factor": rational(grid.selected),
        "training": training,
        "holdout": holdout,
        "split": {
            "holdout_boundary_unix_ns": str(boundary),
            "training_end_to_boundary_ns": train_gap,
            "boundary_to_holdout_snapshot_ns": test_gap,
            "training_end_to_holdout_snapshot_ns": train_gap+test_gap,
            "adjacent_snapshot_sequence_comparison": sequence_class(
                train_rows[-1]["snapshot"].get("sequence"),
                test_rows[0]["snapshot"].get("sequence")),
        },
        "holdout_minus_training": {
            field: fraction(field) for field in (
                "sample_mean_absolute_fill_fraction_error",
                "sample_mean_signed_fill_fraction_error",
                "sample_mean_squared_fill_fraction_error",
                "sample_mean_predicted_fill_fraction",
                "sample_mean_observed_fill_fraction",
                "quantity_weighted_absolute_fill_fraction_error",
            )
        },
    }


def review(root, selected):
    with numeric.selected_inputs(root,selected) as (marker,inputs,report):
        output = {
            "schema_version": 1,
            "kind": "queue_calibration_temporal_diagnostics",
            "selection_sha256": selected,
            "input_sha256": marker["input_sha256"],
            "report_sha256": marker["report_sha256"],
            "binary_sha256": marker["binary_sha256"],
            "evidence": marker["evidence"],
            **diagnostics(inputs,report),
            "selected_bytes_verified": True,
            "numeric_comparison_performed": True,
            "holdout_used_for_factor_selection": False,
            "native_trade_coverage_verified": False,
            "snapshot_sequence_continuity_verified": False,
            "independent_provenance_verified": False,
            "calibration_reexecuted": False,
            "statistical_confidence_established": False,
            "empirical_calibration_qualified": False,
            "deployment_authorized": False,
        }
    return output


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--sha256",required=True)
    args = parser.parse_args(argv)
    try:
        output = review(args.root,args.sha256)
    except (OSError,ValueError,TypeError,KeyError,ArithmeticError,RecursionError,
            evidence.AcquisitionError):
        print("Queue temporal diagnostics refused",file=sys.stderr)
        return 1
    print(json.dumps(output,sort_keys=True,indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
