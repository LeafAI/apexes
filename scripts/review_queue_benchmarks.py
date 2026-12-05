#!/usr/bin/env python3
"""Paired normalized fill-loss comparisons with fixed and training-only baselines."""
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
BASELINES = ("zero_fill", "full_fill", "no_queue", "full_queue",
             "training_mean_fill_fraction")
LOSSES = ("absolute", "squared")
OUTCOMES = ("selected_better", "equal", "selected_worse")
SIDES = ("Buy", "Sell")


def bounded(value):
    return numeric.bounded(value)


def fraction(value):
    require(isinstance(value,Fraction) and ZERO <= value <= ONE,
            "fill fraction outside bounds")
    return bounded(value)


def label(value):
    return "zero" if value == ZERO else "full" if value == ONE else "partial"


def loss(predicted, observed, kind):
    error = abs(fraction(predicted)-fraction(observed))
    require(kind in LOSSES,"unknown loss")
    return bounded(error if kind=="absolute" else error*error)


def classify(delta):
    return "selected_better" if delta < ZERO else "selected_worse" if delta > ZERO else "equal"


class PairedLoss:
    def __init__(self):
        self.count = 0
        self.selected = self.baseline = ZERO
        self.gains = self.regrets = ZERO
        self.minimum = self.maximum = None
        self.outcomes = Counter()

    def add(self, chosen, other):
        chosen,other = fraction(chosen),fraction(other)
        delta = bounded(chosen-other)
        self.count += 1
        self.selected = bounded(self.selected+chosen)
        self.baseline = bounded(self.baseline+other)
        self.gains = bounded(self.gains+max(ZERO,-delta))
        self.regrets = bounded(self.regrets+max(ZERO,delta))
        self.minimum = delta if self.minimum is None else min(self.minimum,delta)
        self.maximum = delta if self.maximum is None else max(self.maximum,delta)
        self.outcomes[classify(delta)] += 1

    def merge(self, other):
        self.count += other.count
        for key in ("selected","baseline","gains","regrets"):
            setattr(self,key,bounded(getattr(self,key)+getattr(other,key)))
        self.outcomes.update(other.outcomes)
        if other.count:
            self.minimum = other.minimum if self.minimum is None else min(self.minimum,other.minimum)
            self.maximum = other.maximum if self.maximum is None else max(self.maximum,other.maximum)

    def signature(self):
        return (self.count,self.selected,self.baseline,self.gains,self.regrets,
                self.minimum,self.maximum,tuple(self.outcomes[k] for k in OUTCOMES))

    def report(self):
        delta = bounded(self.selected-self.baseline)
        require(sum(self.outcomes.values())==self.count and delta==self.regrets-self.gains,
                "paired loss accounting mismatch")
        require(ZERO <= self.selected <= self.count and ZERO <= self.baseline <= self.count
                and ZERO <= self.gains <= self.count and ZERO <= self.regrets <= self.count,
                "paired loss outside bounds")
        require((self.minimum is None)==(self.count==0)
                and (self.maximum is None)==(self.count==0),"paired extrema mismatch")
        if self.count:
            require(-ONE <= self.minimum <= delta/self.count <= self.maximum <= ONE,
                    "paired extrema outside bounds")
        def mean(x):
            return rational(bounded(x/self.count)) if self.count else None
        return {"samples":self.count,"outcome_counts":{k:self.outcomes[k] for k in OUTCOMES},
                "mean_selected_loss":mean(self.selected),"mean_baseline_loss":mean(self.baseline),
                "mean_selected_minus_baseline_loss":mean(delta),
                "sum_improvement_magnitude":rational(self.gains),
                "sum_regression_magnitude":rational(self.regrets),
                "minimum_paired_loss_delta":rational(self.minimum) if self.count else None,
                "maximum_paired_loss_delta":rational(self.maximum) if self.count else None,
                "relative_loss_reduction":rational(bounded(-delta/self.baseline))
                    if self.baseline else None}


class Comparison:
    def __init__(self):
        self.losses = {kind:PairedLoss() for kind in LOSSES}
        self.classes = Counter()
        self.full = Counter()

    def add(self, chosen, other, observed):
        for kind,totals in self.losses.items():
            totals.add(loss(chosen,observed,kind),loss(other,observed,kind))
        self.classes[(label(chosen)==label(observed),label(other)==label(observed))] += 1
        self.full[((chosen==ONE)==(observed==ONE),(other==ONE)==(observed==ONE))] += 1

    def merge(self, other):
        for kind in LOSSES:
            self.losses[kind].merge(other.losses[kind])
        self.classes.update(other.classes)
        self.full.update(other.full)

    def signature(self):
        return (tuple(self.losses[k].signature() for k in LOSSES),
                self.classes,self.full)

    def report(self):
        n = self.losses["absolute"].count
        require(n==self.losses["squared"].count==sum(self.classes.values())==sum(self.full.values()),
                "paired class count mismatch")
        def matrix(counts):
            return {"both_correct":counts[True,True],
                    "selected_only_correct":counts[True,False],
                    "baseline_only_correct":counts[False,True],
                    "neither_correct":counts[False,False]}
        return {"losses":{kind:total.report() for kind,total in self.losses.items()},
                "three_class_correctness":matrix(self.classes),
                "full_fill_binary_correctness":matrix(self.full)}


def training_reference(samples):
    require(bool(samples),"empty training reference")
    total = ZERO
    for sample in samples:
        total = bounded(total+fraction(sample.observed/sample.quantity))
    return fraction(total/len(samples))


def partition(samples, orders, factor, reference):
    require(bool(samples),"empty selected partition")
    reference = fraction(reference)
    overall = {key:Comparison() for key in BASELINES}
    side_groups = {side:{key:Comparison() for key in BASELINES} for side in SIDES}
    counts = Counter()
    for sample in samples:
        row = orders[sample.order_id]
        require(row["order_id"]==sample.order_id and row["side"] in SIDES,
                "benchmark sample identity mismatch")
        side = row["side"]
        counts[side] += 1
        observed = fraction(sample.observed/sample.quantity)
        selected = fraction(numeric.predict(sample,factor)/sample.quantity)
        upper = fraction(numeric.predict(sample,ZERO)/sample.quantity)
        lower = fraction(numeric.predict(sample,ONE)/sample.quantity)
        require(lower<=selected<=upper,"queue prediction outside endpoints")
        values = {"zero_fill":ZERO,"full_fill":ONE,"no_queue":upper,
                  "full_queue":lower,"training_mean_fill_fraction":reference}
        for key,other in values.items():
            overall[key].add(selected,other,observed)
            side_groups[side][key].add(selected,other,observed)
    require(sum(counts.values())==len(samples),"benchmark partition count mismatch")
    score,_ = numeric.score(samples,factor)
    for key,total in overall.items():
        combined = Comparison()
        for side in SIDES:
            combined.merge(side_groups[side][key])
            require(side_groups[side][key].losses["absolute"].count==counts[side],
                    "benchmark side count mismatch")
        require(combined.signature()==total.signature(),"benchmark side reconciliation mismatch")
        require(total.losses["absolute"].count==len(samples)
                and total.losses["absolute"].selected/len(samples)==score[numeric.SCORE_FIELDS[0]],
                "selected benchmark score mismatch")
        require(total.full[False,True]+total.full[False,False]==score["full_fill_mismatches"],
                "selected benchmark full-fill mismatch")
    for key,baseline_factor in (("no_queue",ZERO),("full_queue",ONE)):
        score,_ = numeric.score(samples,baseline_factor)
        require(overall[key].losses["absolute"].baseline/len(samples)==score[numeric.SCORE_FIELDS[0]],
                "endpoint benchmark score mismatch")
        matrix = overall[key].full
        require(matrix[True,False]+matrix[False,False]==score["full_fill_mismatches"],
                "endpoint benchmark full-fill mismatch")
    return {"samples":len(samples),"side_counts":{side:counts[side] for side in SIDES},
            "overall":{key:total.report() for key,total in overall.items()},
            "by_passive_side":{side:{key:total.report() for key,total in values.items()}
                               for side,values in side_groups.items()}}


def diagnostics(inputs,report):
    grid = numeric.review_details(inputs,report)
    _,orders,holdout_ids = base.input_shape(inputs)
    require({row.order_id for row in grid.holdout}==set(holdout_ids),
            "benchmark holdout identity mismatch")
    require((len(grid.training)+len(grid.holdout))*(len(BASELINES)*4+6)
            <= numeric.MAX_GRID_WORK,"benchmark work budget exceeded")
    reference = training_reference(grid.training)
    return {"selected_factor":rational(grid.selected),
            "training_mean_fill_fraction_baseline":rational(reference),
            "training":partition(grid.training,orders,grid.selected,reference),
            "holdout":partition(grid.holdout,orders,grid.selected,reference)}


def review(root,selected):
    with numeric.selected_inputs(root,selected) as (marker,inputs,report):
        result = diagnostics(inputs,report)
        output = {"schema_version":1,"kind":"queue_calibration_paired_benchmark_diagnostics",
                  "selection_sha256":selected,"input_sha256":marker["input_sha256"],
                  "report_sha256":marker["report_sha256"],"binary_sha256":marker["binary_sha256"],
                  "evidence":marker["evidence"],**result,
                  "selected_bytes_verified":True,"numeric_comparison_performed":True,
                  "benchmark_definitions_fixed":True,"holdout_used_for_baseline_fit":False,
                  "holdout_used_for_factor_selection":False,
                  "constant_fraction_baseline_is_execution_model":False,
                  "calibration_reexecuted":False,"independent_provenance_verified":False,
                  "statistical_confidence_established":False,
                  "empirical_calibration_qualified":False,"deployment_authorized":False}
    return output


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--sha256",required=True)
    args = parser.parse_args(argv)
    try:
        result=review(args.root,args.sha256)
    except (OSError,ValueError,TypeError,KeyError,ArithmeticError,RecursionError,
            evidence.AcquisitionError):
        print("Queue calibration paired benchmark review refused",file=sys.stderr)
        return 1
    print(json.dumps(result,sort_keys=True,indent=2))
    return 0


if __name__=="__main__":
    sys.exit(main())
