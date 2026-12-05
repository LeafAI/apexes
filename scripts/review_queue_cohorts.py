#!/usr/bin/env python3
"""Fixed training-selected queue factor diagnostics over predeclared cohorts.

No holdout fitting, empirical label attestation, or statistical inference.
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
from review_queue_fit_diagnostics import rational

require = numeric.require
ZERO, ONE = Fraction(0), Fraction(1)
DIMENSIONS = {
    "passive_side": ("Buy", "Sell"),
    "visible_ahead_to_order_quantity": ("zero", "positive_below_one", "one_or_more"),
    "eligible_volume_to_order_quantity": ("zero", "positive_below_one", "one_or_more"),
    "snapshot_age_ms": ("zero", "positive_up_to_100", "over_100_up_to_1000", "over_1000"),
    "observation_horizon_ms": ("up_to_1000", "over_1000_up_to_10000", "over_10000"),
}
LABELS = ("zero", "partial", "full")
DIRECTIONS = ("under", "exact", "over")


def ratio_category(numerator, quantity):
    require(numerator >= ZERO and quantity > ZERO, "invalid cohort ratio")
    return "zero" if numerator == ZERO else "positive_below_one" if numerator < quantity else "one_or_more"


def age_category(ns):
    require(type(ns) is int and ns >= 0, "invalid snapshot age")
    if ns == 0:
        return "zero"
    if ns <= 100_000_000:
        return "positive_up_to_100"
    if ns <= 1_000_000_000:
        return "over_100_up_to_1000"
    return "over_1000"


def horizon_category(ns):
    require(type(ns) is int and ns > 0, "invalid observation horizon")
    if ns <= 1_000_000_000:
        return "up_to_1000"
    if ns <= 10_000_000_000:
        return "over_1000_up_to_10000"
    return "over_10000"


def cohort(sample, row):
    # Only ex-ante order data and the explicitly retained tape geometry
    # define cohorts; never classify on prediction or observed labels.
    require(sample.order_id == row["order_id"], "sample identity mismatch")
    accepted = base.timestamp(row["accepted_at"])
    end = base.timestamp(row["observed_until"])
    snap = base.timestamp(row["snapshot"]["timestamp"])
    result = {
        "passive_side": row["side"],
        "visible_ahead_to_order_quantity": ratio_category(sample.visible, sample.quantity),
        "eligible_volume_to_order_quantity": ratio_category(sample.traded, sample.quantity),
        "snapshot_age_ms": age_category(numeric.elapsed_ns(snap, accepted)),
        "observation_horizon_ms": horizon_category(numeric.elapsed_ns(accepted, end)),
    }
    require(all(value in DIMENSIONS[key] for key, value in result.items()),
            "unknown cohort")
    return result


def label(value, quantity):
    require(ZERO <= value <= quantity and quantity > ZERO, "invalid fill label")
    return "zero" if value == ZERO else "full" if value == quantity else "partial"


class Totals:
    def __init__(self):
        self.count = 0
        self.directions = Counter()
        self.confusion = Counter()
        self.absolute = self.signed = self.squared = ZERO
        self.predicted = self.observed = ZERO
        self.quantity = self.absolute_quantity = self.signed_quantity = ZERO

    def add(self, sample, predicted):
        observed, q = sample.observed, sample.quantity
        p, o = label(predicted, q), label(observed, q)
        delta = numeric.bounded(predicted-observed)
        fraction = numeric.bounded(delta/q)
        self.count += 1
        self.directions["under" if delta < ZERO else "over" if delta > ZERO else "exact"] += 1
        self.confusion[o,p] += 1
        for key, value in (
            ("absolute", abs(fraction)), ("signed", fraction),
            ("squared", numeric.bounded(fraction*fraction)),
            ("predicted", predicted/q), ("observed", observed/q),
            ("quantity", q), ("absolute_quantity", abs(delta)), ("signed_quantity", delta),
        ):
            setattr(self, key, numeric.bounded(getattr(self,key)+value))

    def merge(self, other):
        self.count += other.count
        self.directions.update(other.directions)
        self.confusion.update(other.confusion)
        for key in ("absolute", "signed", "squared", "predicted", "observed",
                    "quantity", "absolute_quantity", "signed_quantity"):
            setattr(self, key, numeric.bounded(getattr(self,key)+getattr(other,key)))

    def signature(self):
        return (self.count, self.directions, self.confusion, self.absolute, self.signed,
                self.squared, self.predicted, self.observed, self.quantity,
                self.absolute_quantity, self.signed_quantity)

    def report(self):
        require(sum(self.directions.values()) == sum(self.confusion.values()) == self.count,
                "cohort count mismatch")
        require(self.signed == self.predicted-self.observed, "signed error mismatch")
        require(abs(self.signed) <= self.absolute and abs(self.signed_quantity) <= self.absolute_quantity,
                "cohort absolute error mismatch")
        require(ZERO <= self.squared <= self.absolute <= self.count, "cohort error outside bounds")
        def average(value, denominator):
            return rational(value/denominator) if denominator else None
        return {
            "samples": self.count,
            "error_directions": {key: self.directions[key] for key in DIRECTIONS},
            "observed_by_predicted_fill_class": {
                observed: {predicted: self.confusion[observed,predicted] for predicted in LABELS}
                for observed in LABELS},
            "sum_order_quantity": rational(self.quantity),
            "sum_absolute_fill_quantity_error": rational(self.absolute_quantity),
            "sum_signed_fill_quantity_error": rational(self.signed_quantity),
            "sample_mean_absolute_fill_fraction_error": average(self.absolute,self.count),
            "sample_mean_signed_fill_fraction_error": average(self.signed,self.count),
            "sample_mean_squared_fill_fraction_error": average(self.squared,self.count),
            "sample_mean_predicted_fill_fraction": average(self.predicted,self.count),
            "sample_mean_observed_fill_fraction": average(self.observed,self.count),
            "quantity_weighted_absolute_fill_fraction_error": average(self.absolute_quantity,self.quantity),
            "quantity_weighted_signed_fill_fraction_error": average(self.signed_quantity,self.quantity),
        }


def partition(samples, orders, factor):
    total = Totals()
    groups = {dimension: {name: Totals() for name in names}
              for dimension,names in DIMENSIONS.items()}
    require(bool(samples), "empty selected partition")
    # Each selected prediction is evaluated once, independently of the
    # number of cohort dimensions. All groups partition the same rows.
    for sample in samples:
        predicted = numeric.predict(sample, factor)
        classified = cohort(sample, orders[sample.order_id])
        total.add(sample,predicted)
        for dimension,name in classified.items():
            groups[dimension][name].add(sample,predicted)
    for dimension,values in groups.items():
        combined = Totals()
        for group in values.values():
            combined.merge(group)
        require(combined.signature() == total.signature(),
                "cohort partition does not reconcile")
    score, _ = numeric.score(samples,factor)
    require(total.absolute/total.count == score[numeric.SCORE_FIELDS[0]]
            and total.predicted/total.count == score[numeric.SCORE_FIELDS[1]]
            and total.observed/total.count == score[numeric.SCORE_FIELDS[2]],
            "cohort means do not reconcile with numerical review")
    require(sum(total.confusion[o,"full"] for o in LABELS)==score["predicted_full_fills"]
            and sum(total.confusion["full",p] for p in LABELS)==score["observed_full_fills"]
            and sum(total.confusion[o,p] for o in LABELS for p in LABELS
                    if (o=="full")!=(p=="full"))==score["full_fill_mismatches"],
            "cohort full-fill counts do not reconcile")
    return {"overall": total.report(),
            "dimensions": {key: {name: group.report() for name,group in values.items()}
                           for key,values in groups.items()}}


def diagnostics(inputs, report):
    grid = numeric.review_details(inputs,report)
    _, orders, holdout_ids = base.input_shape(inputs)
    require(len(orders)*(len(DIMENSIONS)+2) <= numeric.MAX_GRID_WORK,
            "cohort work budget exceeded")
    require({sample.order_id for sample in grid.holdout}==set(holdout_ids),
            "holdout identity mismatch")
    return {"selected_factor": rational(grid.selected),
            "training": partition(grid.training,orders,grid.selected),
            "holdout": partition(grid.holdout,orders,grid.selected)}


def review(root, selected):
    with numeric.selected_inputs(root,selected) as (marker,inputs,report):
        result = diagnostics(inputs,report)
        output = {
            "schema_version": 1, "kind": "queue_calibration_fixed_cohort_diagnostics",
            "selection_sha256": selected, "input_sha256": marker["input_sha256"],
            "report_sha256": marker["report_sha256"], "binary_sha256": marker["binary_sha256"],
            "evidence": marker["evidence"], **result,
            "cohort_definitions_fixed": True, "selected_bytes_verified": True,
            "numeric_comparison_performed": True,
            "holdout_used_for_factor_selection": False,
            "calibration_reexecuted": False, "independent_provenance_verified": False,
            "statistical_confidence_established": False, "empirical_calibration_qualified": False,
            "deployment_authorized": False,
        }
    return output


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = review(args.root,args.sha256)
    except (OSError, ValueError, TypeError, KeyError, ArithmeticError, RecursionError,
            evidence.AcquisitionError):
        print("Queue cohort diagnostics refused", file=sys.stderr)
        return 1
    print(json.dumps(result,sort_keys=True,indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
