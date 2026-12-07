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
import queue_landmark_error_support as errors
import queue_adjacent_timing_support as transition_timing
import queue_censored_transition_support as censored
import queue_attrition_window_support as attrition
import queue_threshold_progression_support as progression
import queue_joint_threshold_error_support as joint_errors
import queue_triad_error_support as triad_errors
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
    "attrition_is_noninformative",
    "retained_cohort_is_representative",
    "matched_timing_errors_represent_all_samples",
    "censored_lower_bounds_are_exact_errors",
    "changing_cohort_error_difference_is_model_improvement",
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
        self.error_support = {threshold: errors.Support(horizon) for threshold in crossing.THRESHOLDS}
        self.progression = progression.Support(horizon)
        self.joint_errors = joint_errors.Support(horizon)
        self.triad_errors = triad_errors.Support(horizon)

    def add(self, observed, predicted, duration):
        if duration < self.horizon:
            self.short += 1
            return
        self.eligible += 1
        self.progression.add(observed,predicted)
        self.joint_errors.add(observed,predicted)
        self.triad_errors.add(observed,predicted)
        for threshold, counts in self.counts.items():
            a, b = observed[threshold], predicted[threshold]
            self.error_support[threshold].add(a,b)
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
                "timing_error_support": self.error_support[name].report(counts),
            }
        progress = self.progression.report(self.eligible,thresholds)
        joint = self.joint_errors.report(self.eligible,thresholds,progress)
        return {
            "horizon_ns": self.horizon,
            "eligible_samples": self.eligible,
            "excluded_short_windows": self.short,
            "thresholds": thresholds,
            "threshold_progression_support": progress,
            "joint_threshold_error_support": joint,
            "triad_error_support": self.triad_errors.report(joint),
        }


# A threshold cannot become unreached in a longer fully observed window.
# Both flags are monotone, but an entire sample can leave the eligible set.
BITS = {"both": (True, True), "observed_only": (True, False),
        "predicted_only": (False, True), "neither": (False, False)}
TRANSITIONS = tuple((before, after) for before in OUTCOMES for after in OUTCOMES
                    if all(a <= b for a, b in zip(BITS[before], BITS[after])))


def at_horizon(observed, predicted, threshold, horizon):
    a, b = observed[threshold], predicted[threshold]
    return outcome(a is not None and a <= horizon,
                   b is not None and b <= horizon)


class AdjacentSupport:
    """Same-cohort transitions and attrition between fixed adjacent horizons."""

    def __init__(self, earlier, later):
        require(earlier < later, "invalid adjacent horizon order")
        self.earlier, self.later = earlier, later
        self.transitions = {name: Counter() for name in crossing.THRESHOLDS}
        self.attrition = {name: Counter() for name in crossing.THRESHOLDS}
        self.timing = {name: transition_timing.TimingTransition(earlier, later)
                       for name in crossing.THRESHOLDS}
        self.censored = {name: censored.CensoredTransition(earlier, later)
                         for name in crossing.THRESHOLDS}
        self.attrition_windows = {name: attrition.Support(earlier, later)
                                  for name in crossing.THRESHOLDS}
        self.attrition_extension = errors.Magnitudes()
        self.retained = self.lost = self.ineligible = 0

    def add(self, observed, predicted, duration):
        if duration < self.earlier:
            self.ineligible += 1
            return
        retained = duration >= self.later
        self.retained += int(retained)
        self.lost += int(not retained)
        if not retained:
            self.attrition_extension.add(duration-self.earlier)
        for threshold in crossing.THRESHOLDS:
            before = at_horizon(observed, predicted, threshold, self.earlier)
            if retained:
                after = at_horizon(observed, predicted, threshold, self.later)
                require((before, after) in TRANSITIONS, "nonmonotone retained crossing")
                self.transitions[threshold][before, after] += 1
                self.timing[threshold].add(observed[threshold], predicted[threshold],
                                           True, before, after)
                self.censored[threshold].add(observed[threshold], predicted[threshold],
                                             before, after)
            else:
                # No classification at the later horizon is made, even
                # when the threshold was reached before the earlier one.
                self.attrition[threshold][before] += 1
                self.timing[threshold].add(observed[threshold], predicted[threshold],
                                           False, before)
                self.attrition_windows[threshold].add(observed[threshold], predicted[threshold],
                                                      duration, before)

    def report(self, earlier, later):
        require(earlier["horizon_ns"] == self.earlier and later["horizon_ns"] == self.later,
                "adjacent support horizon mismatch")
        require(self.retained == later["eligible_samples"]
                and self.retained + self.lost == earlier["eligible_samples"]
                and self.ineligible == earlier["excluded_short_windows"]
                and self.ineligible + self.lost == later["excluded_short_windows"],
                "adjacent support denominator mismatch")
        thresholds = {}
        extension = self.attrition_extension.report(self.lost,self.later-self.earlier-1)
        for threshold in crossing.THRESHOLDS:
            values = self.transitions[threshold]
            removed = self.attrition[threshold]
            require(set(values) <= set(TRANSITIONS) and set(removed) <= set(OUTCOMES)
                    and all(type(n) is int and n >= 0 for n in (*values.values(), *removed.values())),
                    "invalid adjacent support counts")
            matrix = {before: {after: values[before, after]
                               for after in OUTCOMES if (before, after) in TRANSITIONS}
                      for before in OUTCOMES}
            lost = {key: removed[key] for key in OUTCOMES}
            prior = {key: sum(matrix[key].values()) for key in OUTCOMES}
            current = {key: sum(row.get(key, 0) for row in matrix.values()) for key in OUTCOMES}
            require(sum(prior.values()) == sum(current.values()) == self.retained
                    and sum(lost.values()) == self.lost,
                    "adjacent support outcome count mismatch")
            require({key: prior[key]+lost[key] for key in OUTCOMES}
                    == earlier["thresholds"][threshold]["paired_outcomes"]
                    and current == later["thresholds"][threshold]["paired_outcomes"],
                    "adjacent support landmark marginal mismatch")
            timing_support = self.timing[threshold].report(
                matrix, prior, current, lost,
                earlier["thresholds"][threshold]["timing_error_support"],
                later["thresholds"][threshold]["timing_error_support"])
            thresholds[threshold] = {
                "retained_transitions": matrix,
                "retained_earlier_outcomes": prior,
                "retained_later_outcomes": current,
                "excluded_at_later_horizon_by_earlier_outcome": lost,
                "timing_transition_support": timing_support,
                "censored_transition_support": self.censored[threshold].report(
                    matrix, timing_support["earlier_retained_timing_support"],
                    later["thresholds"][threshold]["timing_error_support"],
                    timing_support["later_newly_matched_by_earlier_outcome"]),
                "attrition_observed_window_support": self.attrition_windows[threshold].report(
                    lost, timing_support["earlier_excluded_timing_support"], extension),
            }
        return {
            "earlier_horizon_ns": self.earlier, "later_horizon_ns": self.later,
            "retained_samples": self.retained, "excluded_between_horizons": self.lost,
            "already_ineligible_samples": self.ineligible, "thresholds": thresholds,
        }


def reconcile_support(total, groups):
    """Exact partition reconciliation of all cells, not merely marginals."""
    require(len(total) == len(LANDMARKS)-1
            and all(len(group) == len(total) for group in groups),
            "adjacent support inventory mismatch")
    for i, row in enumerate(total):
        parts = [group[i] for group in groups]
        for key in ("earlier_horizon_ns", "later_horizon_ns"):
            require(all(part[key] == row[key] for part in parts),
                    "adjacent support partition horizon mismatch")
        for key in ("retained_samples", "excluded_between_horizons", "already_ineligible_samples"):
            require(row[key] == sum(part[key] for part in parts),
                    "adjacent support partition denominator mismatch")
        for threshold in crossing.THRESHOLDS:
            target = row["thresholds"][threshold]
            subs = [part["thresholds"][threshold] for part in parts]
            for before, after in TRANSITIONS:
                require(target["retained_transitions"][before][after]
                        == sum(part["retained_transitions"][before][after] for part in subs),
                        "adjacent support partition transition mismatch")
            for field in ("retained_earlier_outcomes", "retained_later_outcomes",
                          "excluded_at_later_horizon_by_earlier_outcome"):
                for key in OUTCOMES:
                    require(target[field][key] == sum(part[field][key] for part in subs),
                            "adjacent support partition marginal mismatch")
            transition_timing.reconcile(target["timing_transition_support"],
                                        [p["timing_transition_support"] for p in subs])
            censored.reconcile(target["censored_transition_support"],
                               [p["censored_transition_support"] for p in subs])
            attrition.reconcile(target["attrition_observed_window_support"],
                                [p["attrition_observed_window_support"] for p in subs])


class Cohort:
    def __init__(self):
        self.samples = 0
        self.landmarks = [Landmark(horizon) for horizon in LANDMARKS]
        self.adjacent = [AdjacentSupport(a, b) for a, b in zip(LANDMARKS, LANDMARKS[1:])]

    def add(self, observed, predicted, duration):
        require(type(duration) is int and duration > 0, "invalid window")
        validate_times(observed, duration)
        validate_times(predicted, duration)
        self.samples += 1
        for point in self.landmarks:
            point.add(observed, predicted, duration)
        for pair in self.adjacent:
            pair.add(observed, predicted, duration)

    def report(self):
        rows = [point.report(self.samples) for point in self.landmarks]
        previous = self.samples
        for row in rows:
            require(row["eligible_samples"] <= previous, "increasing risk inventory")
            previous = row["eligible_samples"]
        # Outcomes need not be monotone across horizons: the eligible set
        # changes with duration. Only threshold nesting within a row holds.
        support = [pair.report(a, b) for pair, a, b in zip(self.adjacent, rows, rows[1:])]
        return {"samples": self.samples, "landmarks": rows,
                "adjacent_horizon_support": support}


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
        joint_errors.reconcile(row["joint_threshold_error_support"],
                               [p["joint_threshold_error_support"] for p in parts])
        triad_errors.reconcile(row["triad_error_support"], [p["triad_error_support"] for p in parts])
        progression.reconcile(row["threshold_progression_support"],
                              [p["threshold_progression_support"] for p in parts])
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
            errors.reconcile(a["timing_error_support"], [p["timing_error_support"] for p in b])
    reconcile_support(total["adjacent_horizon_support"],
                      [group["adjacent_horizon_support"] for group in groups])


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
        "adjacent_transitions_use_same_retained_samples": True,
        "attrition_classified_only_at_earlier_horizon": True,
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
