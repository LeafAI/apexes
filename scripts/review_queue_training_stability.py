#!/usr/bin/env python3
"""Exact training-only deletion sensitivity of a selected queue calibration.

This is a finite-grid descriptive diagnostic, not a statistical confidence
interval, a new selected factor, or an evaluation of alternative holdout fits.
"""
import argparse
from collections import Counter
from fractions import Fraction
import json
from pathlib import Path
import sys

import acquire_depth_evidence as evidence
import review_queue_calibration_numeric as numeric
from review_queue_fit_diagnostics import rational

require = numeric.require
ZERO, ONE = Fraction(0), Fraction(1)
BAND = 2*numeric.SCORE_TOLERANCE
SIDES = ("Buy", "Sell")


def loss(sample, factor):
    return numeric.bounded(abs(numeric.predict(sample, factor)-sample.observed)/sample.quantity)


class Distribution:
    """Bounded exact summaries, including empty groups."""
    def __init__(self):
        self.count = 0
        self.total = ZERO
        self.minimum = self.maximum = None

    def add(self, value):
        require(isinstance(value, Fraction) and ZERO <= value <= ONE,
                "training sensitivity value outside bounds")
        self.count += 1
        self.total = numeric.bounded(self.total+value)
        self.minimum = value if self.minimum is None else min(value, self.minimum)
        self.maximum = value if self.maximum is None else max(value, self.maximum)

    def report(self):
        return {"samples": self.count,
                "mean": rational(self.total/self.count) if self.count else None,
                "minimum": rational(self.minimum) if self.count else None,
                "maximum": rational(self.maximum) if self.count else None}


class Deletions:
    def __init__(self, selected, reference):
        self.selected = selected
        self.reference = reference
        self.count = 0
        self.winners = Counter()
        self.minima_membership = Counter()
        self.near_membership = Counter()
        self.unique = self.selected_min = self.selected_near = 0
        self.winner_changed = self.reference_changed = 0
        self.excess = Distribution()
        self.displacement = Distribution()
        self.removed_loss = Distribution()
        self.removed_selected_loss = Distribution()
        self.removed_better = Counter()
        self.maximum_tie_count = 0

    def add(self, errors, removed):
        require(set(errors) == set(removed), "deletion grid mismatch")
        minimum = min(errors.values())
        exact = [f for f, value in errors.items() if value == minimum]
        near = [f for f, value in errors.items() if value-minimum <= BAND]
        winner = min(exact)
        self.count += 1
        self.winners[winner] += 1
        self.minima_membership.update(exact)
        self.near_membership.update(near)
        self.unique += int(len(exact) == 1)
        self.selected_min += int(self.selected in exact)
        self.selected_near += int(self.selected in near)
        self.winner_changed += int(winner != self.selected)
        self.reference_changed += int(winner != self.reference)
        self.maximum_tie_count = max(self.maximum_tie_count, len(exact))
        self.excess.add(errors[self.selected]-minimum)
        self.displacement.add(abs(winner-self.selected))
        self.removed_loss.add(removed[winner])
        self.removed_selected_loss.add(removed[self.selected])
        difference = removed[winner]-removed[self.selected]
        self.removed_better["deletion_winner_better" if difference < ZERO
                            else "deletion_winner_worse" if difference > ZERO else "equal"] += 1

    def report(self, factors):
        require(sum(self.winners.values()) == self.count
                == sum(self.removed_better.values()), "deletion count mismatch")
        require(0 <= self.selected_min <= self.selected_near <= self.count
                and self.selected_min == self.minima_membership[self.selected]
                and self.selected_near == self.near_membership[self.selected],
                "deletion membership mismatch")
        for factor in factors:
            require(0 <= self.winners[factor] <= self.minima_membership[factor]
                    <= self.near_membership[factor] <= self.count, "factor membership mismatch")
        require(self.winner_changed == self.count-self.winners[self.selected]
                and self.reference_changed == self.count-self.winners[self.reference],
                "deletion winner mismatch")
        distributions = (self.excess, self.displacement, self.removed_loss, self.removed_selected_loss)
        require(all(d.count == self.count for d in distributions), "deletion summary mismatch")
        return {"deletions": self.count, "unique_exact_minimum_deletions": self.unique,
                "multiple_exact_minima_deletions": self.count-self.unique,
                "selected_is_exact_minimum": self.selected_min,
                "selected_within_rounding_band": self.selected_near,
                "smallest_exact_winner_differs_from_selected": self.winner_changed,
                "smallest_exact_winner_differs_from_full_training_exact_winner": self.reference_changed,
                "maximum_exact_tie_count": self.maximum_tie_count if self.count else None,
                "selected_excess_remaining_mean_error": self.excess.report(),
                "absolute_factor_displacement": self.displacement.report(),
                "removed_sample_loss_at_deletion_winner": self.removed_loss.report(),
                "removed_sample_loss_at_original_selected_factor": self.removed_selected_loss.report(),
                "removed_sample_loss_comparison": {key: self.removed_better[key] for key in
                   ("deletion_winner_better", "equal", "deletion_winner_worse")},
                "factor_counts": [{"factor": rational(factor),
                                  "smallest_exact_winner": self.winners[factor],
                                  "exact_minimum_member": self.minima_membership[factor],
                                  "rounding_band_member": self.near_membership[factor]}
                                 for factor in factors]}


def sensitivity(training, errors, selected, sides):
    n = len(training)
    factors = sorted(errors)
    require(n > 0 and len(factors) >= 2 and selected in errors
            and all(ZERO <= f <= ONE for f in factors), "invalid training grid")
    require(n*len(factors) <= numeric.MAX_GRID_WORK, "deletion work budget exceeded")
    require(len(sides) == n and all(side in SIDES for side in sides), "training side mismatch")
    require(all(ZERO <= e <= ONE for e in errors.values()), "training score outside bounds")
    exact_best = min(errors.values())
    reference = min(f for f in factors if errors[f] == exact_best)
    require(errors[selected]-exact_best <= BAND, "selected outside exact rounding band")
    result = {"training_samples": n, "factor_count": len(factors),
              "selected_factor": rational(selected),
              "full_training_smallest_exact_winner": rational(reference),
              "full_training_exact_minima": sum(e == exact_best for e in errors.values()),
              "rounding_band_absolute": rational(BAND),
              "available": n >= 2,
              "unavailable_reason": None if n >= 2 else "single_training_sample"}
    overall = Deletions(selected, reference)
    by_side = {side: Deletions(selected, reference) for side in SIDES}
    # Remaining error sums come from the already independently validated
    # full-training score; subtraction avoids n^2 refitting or a loss matrix.
    sums = {f: numeric.bounded(e*n) for f,e in errors.items()}
    reconstructed = dict.fromkeys(factors, ZERO)
    for sample, side in zip(training, sides):
        removed = {f: loss(sample, f) for f in factors}
        for factor, value in removed.items():
            reconstructed[factor] = numeric.bounded(reconstructed[factor]+value)
        if n < 2:
            continue
        remaining = {f: numeric.bounded((sums[f]-removed[f])/(n-1)) for f in factors}
        require(all(ZERO <= value <= ONE for value in remaining.values()),
                "remaining training score outside bounds")
        overall.add(remaining, removed)
        by_side[side].add(remaining, removed)
    require(reconstructed == sums, "training loss sum mismatch")
    require(overall.count == (n if n >= 2 else 0)
            == sum(group.count for group in by_side.values()), "deletion partition mismatch")
    for field in ("winners", "minima_membership", "near_membership", "removed_better"):
        require(getattr(overall, field) == sum((getattr(group, field)
                for group in by_side.values()), Counter()), "side factor count mismatch")
    return {**result, "overall": overall.report(factors),
            "by_removed_passive_side": {side: group.report(factors)
                                       for side, group in by_side.items()}}


def diagnostics(inputs, report):
    grid = numeric.review_details(inputs, report)
    _, orders, holdout_ids = numeric.base.input_shape(inputs)
    require(not set(holdout_ids).intersection(sample.order_id for sample in grid.training),
            "holdout leaked into training deletion")
    return sensitivity(grid.training, grid.errors, grid.selected,
                       [orders[sample.order_id]["side"] for sample in grid.training])


def review(root, selected):
    with numeric.selected_inputs(root, selected) as (marker, inputs, report):
        result = diagnostics(inputs, report)
        return {"schema_version": 1, "kind": "queue_calibration_training_deletion_sensitivity",
                "selection_sha256": selected, "input_sha256": marker["input_sha256"],
                "report_sha256": marker["report_sha256"], "binary_sha256": marker["binary_sha256"],
                "evidence": marker["evidence"], **result,
                "selected_bytes_verified": True, "numeric_comparison_performed": True,
                "holdout_used_for_factor_selection": False,
                "alternative_holdout_factors_evaluated": False,
                "new_production_factor_selected": False, "calibration_reexecuted": False,
                "statistical_confidence_established": False,
                "independent_provenance_verified": False,
                "empirical_calibration_qualified": False, "deployment_authorized": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = review(args.root, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, ArithmeticError, RecursionError,
            evidence.AcquisitionError):
        print("Queue calibration training deletion review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
