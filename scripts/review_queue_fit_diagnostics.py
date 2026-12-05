#!/usr/bin/env python3
"""Diagnose a digest-selected isolated visible-queue calibration.

All calculations are offline exact-domain diagnostics of caller-supplied
labels. They do not identify an empirical model, select a new factor from
holdout labels, establish market coverage or authorize trading.
"""
import argparse
from fractions import Fraction
import json
from pathlib import Path
import sys

import acquire_depth_evidence as evidence
import review_queue_calibration_numeric as numeric

ZERO = Fraction(0)
ONE = Fraction(1)
LOSS = numeric.SCORE_FIELDS[0]
LABELS = ("zero_fill", "partial_fill", "full_fill")
require = numeric.require


def rational(value):
    """Canonical reduced exact fraction, with no float or Decimal rounding."""
    value = numeric.bounded(Fraction(value))
    return {"numerator": str(value.numerator), "denominator": str(value.denominator)}


def interval(low, high):
    """Intersect a closed interval with the modeled domain [0, 1]."""
    low, high = max(ZERO, low), min(ONE, high)
    if low > high:
        return None
    return numeric.bounded(low), numeric.bounded(high)


def exact_fit(sample):
    """Continuous rational factors reproducing a single observed fill.

    Predicted fill is min(q, max(0, traded - visible * factor)).
    Inversion is algebraic: intermediate factors need not be on the
    configured grid or representable as Rust Decimal. No model execution
    or recommendation to use such a factor is implied.
    """
    q, y, v, t = sample.quantity, sample.observed, sample.visible, sample.traded
    require(q > 0 and ZERO <= y <= min(q, t) and v >= 0,
            "invalid sample for fit diagnostics")
    if v == 0:
        return (ZERO, ONE) if y == min(q, t) else None
    if y == 0:
        return interval(t/v, ONE)
    if y == q:
        return interval(ZERO, (t-q)/v)
    point = numeric.bounded((t-y)/v)
    return interval(point, point)


def intersection(left, right):
    if left is None or right is None:
        return None
    return interval(max(left[0], right[0]), min(left[1], right[1]))


def interval_json(value):
    if value is None:
        return None
    return {"lower": rational(value[0]), "upper": rational(value[1])}


def contains(bounds, value):
    return bounds is not None and bounds[0] <= value <= bounds[1]


def label(sample):
    if sample.observed == 0:
        return "zero_fill"
    if sample.observed == sample.quantity:
        return "full_fill"
    return "partial_fill"


def score_json(score):
    return {key: rational(value) if isinstance(value, Fraction) else value
            for key, value in score.items()}


def partition(group, selected):
    require(bool(group), "empty diagnostic partition")
    selected_score, predicted = numeric.score(group, selected)
    no_queue_score, upper = numeric.score(group, ZERO)
    full_queue_score, lower = numeric.score(group, ONE)
    joint = (ZERO, ONE)
    fit_kinds = {"no_factor": 0, "all_factors": 0, "single_factor": 0, "interval": 0}
    label_counts = {name: 0 for name in LABELS}
    fit_label_counts = {name: 0 for name in LABELS}
    direction = {"underpredicted": 0, "exact": 0, "overpredicted": 0}
    selected_matches = insensitive = 0
    variation = ZERO
    for sample, prediction, lo, hi in zip(group, predicted, lower, upper):
        require(lo <= prediction <= hi, "nonmonotone queue prediction")
        bounds = exact_fit(sample)
        joint = intersection(joint, bounds)
        category = label(sample)
        label_counts[category] += 1
        if bounds is None:
            fit_kinds["no_factor"] += 1
        else:
            fit_label_counts[category] += 1
            if bounds == (ZERO, ONE):
                fit_kinds["all_factors"] += 1
            elif bounds[0] == bounds[1]:
                fit_kinds["single_factor"] += 1
            else:
                fit_kinds["interval"] += 1
        matches = prediction == sample.observed
        require(matches == contains(bounds, selected), "algebraic fit mismatch")
        selected_matches += int(matches)
        insensitive += int(lo == hi)
        variation = numeric.bounded(variation + (hi-lo)/sample.quantity)
        direction["exact" if matches else
                  "underpredicted" if prediction < sample.observed else "overpredicted"] += 1
    return {
        "samples": len(group),
        "observed_label_counts": label_counts,
        "observations_with_some_exact_fit_by_label": fit_label_counts,
        "individual_continuous_fit_counts": fit_kinds,
        "joint_continuous_exact_fit": interval_json(joint),
        "selected_factor_inside_joint_exact_fit": contains(joint, selected),
        "selected_exact_fill_matches": selected_matches,
        "factor_insensitive_observations": insensitive,
        "mean_endpoint_fill_fraction_span": rational(variation/len(group)),
        "selected_error_direction_counts": direction,
        "selected_mean_signed_fill_fraction_error": rational(
            selected_score["mean_predicted_fill_fraction"] -
            selected_score["mean_observed_fill_fraction"]),
        "selected_score": score_json(selected_score),
        "fixed_no_queue_baseline": score_json(no_queue_score),
        "fixed_full_queue_baseline": score_json(full_queue_score),
        "selected_minus_no_queue_mean_absolute_error": rational(
            selected_score[LOSS]-no_queue_score[LOSS]),
        "selected_minus_full_queue_mean_absolute_error": rational(
            selected_score[LOSS]-full_queue_score[LOSS]),
    }


def grid_diagnostics(grid):
    errors = grid.errors
    minimum = min(errors.values())
    exact_minima = sorted(factor for factor, error in errors.items() if error == minimum)
    near_minima = sorted(factor for factor, error in errors.items()
                         if error-minimum <= 2*numeric.SCORE_TOLERANCE)
    other = [error for error in errors.values() if error > minimum]
    return {
        "selected_factor": rational(grid.selected),
        "factor_count": len(errors),
        "exact_minimum_mean_absolute_error": rational(minimum),
        "selected_excess_over_exact_minimum": rational(errors[grid.selected]-minimum),
        "exact_minimum_factors": [rational(value) for value in exact_minima],
        "factors_within_numeric_rounding_band": [rational(value) for value in near_minima],
        "gap_to_next_distinct_error": rational(min(other)-minimum) if other else None,
        "grid_error_is_flat": not other,
        "rounding_band_absolute": rational(2*numeric.SCORE_TOLERANCE),
    }


def diagnostics(inputs, report):
    # Reuse the fully validated training grid, never trust an aggregate
    # report or take a best holdout factor. Only the two predetermined
    # endpoints and the training-selected factor are scored on holdout.
    grid = numeric.review_details(inputs, report)
    require(3*(len(grid.training)+len(grid.holdout)) <= numeric.MAX_GRID_WORK,
            "diagnostic score work budget exceeded")
    return {
        "training_grid": grid_diagnostics(grid),
        "training": partition(grid.training, grid.selected),
        "holdout": partition(grid.holdout, grid.selected),
    }


def review(root, selected):
    with numeric.selected_inputs(root, selected) as (marker, inputs, report):
        result = diagnostics(inputs, report)
        output = {
            "schema_version": 1,
            "kind": "queue_calibration_fit_diagnostics",
            "selection_sha256": selected,
            "input_sha256": marker["input_sha256"],
            "report_sha256": marker["report_sha256"],
            "binary_sha256": marker["binary_sha256"],
            "evidence": marker["evidence"],
            **result,
            "selected_bytes_verified": True,
            "numeric_comparison_performed": True,
            "continuous_fit_is_algebraic_only": True,
            "holdout_used_for_factor_selection": False,
            "calibration_reexecuted": False,
            "independent_provenance_verified": False,
            "statistical_confidence_established": False,
            "empirical_calibration_qualified": False,
            "deployment_authorized": False,
        }
    return output


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = review(args.root, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, ArithmeticError, RecursionError,
            evidence.AcquisitionError):
        print("Queue calibration fit diagnostics refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
