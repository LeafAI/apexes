#!/usr/bin/env python3
"""Offline empirical tail loss of independently selected fixed-cadence equity.

No distribution fit, future loss forecast, cash-flow adjustment or execution.
Losses are signed simple returns, including negative losses for gains.
"""
import argparse
from decimal import Decimal, localcontext, ROUND_HALF_EVEN
from fractions import Fraction
import json
from pathlib import Path
import sys

import acquire_depth_evidence as evidence
import evaluate_periodic_equity as periodic

# Exact rational comparisons avoid sorting on prematurely rounded ratios.
# Only the weighted tail sum and rendering use decimal arithmetic.
PRECISION = 256
require = periodic.require


def confidence_level(value):
    value = periodic.decimal(value)
    require(Decimal("0.5") <= value <= Decimal("0.999"),
            "confidence outside bounds")
    return Fraction(value)


def validate_selection(raw, selected):
    require(type(raw) is bytes and 0 < len(raw) <= periodic.MAX_INPUT,
            "report input outside bounds")
    require(type(selected) is str and periodic.HEX.fullmatch(selected)
            and periodic.digest(raw) == selected, "selected report digest mismatch")


def loss_samples(curve):
    # A Rust Decimal is exactly convertible to a rational with a bounded
    # denominator. Retain index rather than duplicating timestamp strings.
    values = [Fraction(equity) for _, equity in curve]
    return [(left-right)/left for left, right in zip(values, values[1:])]


def decimal_fraction(value):
    return Decimal(value.numerator) / Decimal(value.denominator)


def exact_render(value):
    with localcontext() as ctx:
        ctx.prec = PRECISION
        ctx.rounding = ROUND_HALF_EVEN
        return periodic.render(decimal_fraction(value))


def tail_metrics(losses, curve, confidence):
    count = len(losses)
    require(count == len(curve)-1 and count >= 2, "inconsistent return count")
    # The tail probability is selected exactly. A sample smaller than
    # one full observation is refused rather than reporting the worst
    # return as a deceptively precise high-confidence shortfall.
    mass = count * (1-confidence)
    require(mass >= 1, "insufficient return count for selected tail mass")
    whole = mass.numerator // mass.denominator
    fraction = mass - whole
    # Stable ties are resolved by earliest source return index. This
    # affects diagnostic timestamps, not quantile or expected shortfall.
    ordered = sorted(enumerate(losses), key=lambda item: (-item[1], item[0]))
    # Ascending nearest-rank quantile ceil(confidence * count).
    rank = count-whole
    var = ordered[whole][1]
    # Both integral and fractional mass use descending index floor(mass).
    # ES averages exactly mass observations, including a fractional
    # weight on the next-worst observation when necessary.
    with localcontext() as ctx:
        ctx.prec = PRECISION
        ctx.rounding = ROUND_HALF_EVEN
        total = sum((decimal_fraction(value) for _, value in ordered[:whole]),
                    Decimal(0))
        if fraction:
            total += decimal_fraction(fraction * ordered[whole][1])
        es = total / decimal_fraction(mass)
        shortfall = periodic.render(es)
    worst_index, worst_loss = ordered[0]
    greater = sum(value > var for value in losses)
    equal = sum(value == var for value in losses)
    return {
        "return_count": count,
        "loss_observations": sum(value > 0 for value in losses),
        "gain_observations": sum(value < 0 for value in losses),
        "zero_observations": sum(value == 0 for value in losses),
        "ascending_quantile_rank": rank,
        "historical_var": exact_render(var),
        "historical_expected_shortfall": shortfall,
        "strictly_above_var_count": greater,
        "equal_to_var_count": equal,
        "below_var_count": count-greater-equal,
        "tail_effective_observations": exact_render(mass),
        "tail_full_observations": whole,
        "tail_boundary_weight": exact_render(fraction),
        "tail_contributing_observations": whole + int(bool(fraction)),
        "worst_observed_loss": exact_render(worst_loss),
        "worst_return_start_utc": periodic.canonical_timestamp(curve[worst_index][0]),
        "worst_return_end_utc": periodic.canonical_timestamp(curve[worst_index+1][0]),
    }


def evaluate(raw, selected, *, period_seconds, confidence,
             reference_raw=None, reference_sha256=None):
    validate_selection(raw, selected)
    require((reference_raw is None) == (reference_sha256 is None),
            "incomplete reference selection")
    confidence = confidence_level(confidence)
    primary = periodic.parse_curve(raw, period_seconds)
    primary_losses = loss_samples(primary)
    primary_metrics = tail_metrics(primary_losses, primary, confidence)
    reference_metrics = None
    active_metrics = None
    if reference_raw is not None:
        validate_selection(reference_raw, reference_sha256)
        require(reference_sha256 != selected, "identical reference selection")
        reference = periodic.parse_curve(reference_raw, period_seconds)
        require(len(primary) == len(reference)
                and all(a[0] == b[0] for a, b in zip(primary, reference)),
                "reference sample horizon differs")
        reference_losses = loss_samples(reference)
        reference_metrics = tail_metrics(reference_losses, reference, confidence)
        # Active loss is reference return minus primary return, not the
        # difference between separately calculated VaR or ES values.
        active = [a-b for a, b in zip(primary_losses, reference_losses)]
        active_metrics = tail_metrics(active, primary, confidence)
    return {
        "schema_version": 1,
        "kind": "offline_fixed_cadence_empirical_tail_risk",
        "primary_sha256": selected,
        "reference_sha256": reference_sha256,
        "period_seconds": period_seconds,
        "sample_count": len(primary),
        "first_sample_utc": periodic.canonical_timestamp(primary[0][0]),
        "last_sample_utc": periodic.canonical_timestamp(primary[-1][0]),
        "confidence": exact_render(confidence),
        "tail_probability": exact_render(1-confidence),
        "loss_convention": "negative_simple_period_return",
        "quantile_method": "ascending_nearest_rank",
        "shortfall_method": "worst_fractional_empirical_tail",
        "active_loss_convention": "reference_return_minus_primary_return" if reference_metrics else None,
        "primary": primary_metrics,
        "reference": reference_metrics,
        "active": active_metrics,
        "source_equity_selected": True,
        "cash_flow_adjusted": False,
        "independent_source_provenance_verified": False,
        "strategy_reexecuted": False,
        "predictive_risk_qualified": False,
        "deployment_authorized": False,
    }


def evaluate_files(path, selected, *, period_seconds, confidence,
                   reference_path=None, reference_sha256=None):
    require((reference_path is None) == (reference_sha256 is None),
            "incomplete reference selection")
    raw = evidence.read_bytes(path, periodic.MAX_INPUT)
    reference_raw = (evidence.read_bytes(reference_path, periodic.MAX_INPUT)
                     if reference_path is not None else None)
    return evaluate(raw, selected, period_seconds=period_seconds, confidence=confidence,
                    reference_raw=reference_raw, reference_sha256=reference_sha256)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--period-seconds", type=int, required=True)
    parser.add_argument("--confidence", required=True)
    parser.add_argument("--reference", type=Path)
    parser.add_argument("--reference-sha256")
    args = parser.parse_args()
    try:
        result = evaluate_files(args.report, args.sha256, period_seconds=args.period_seconds,
                                confidence=args.confidence, reference_path=args.reference,
                                reference_sha256=args.reference_sha256)
    except (ValueError, TypeError, KeyError, OSError, ArithmeticError, RecursionError,
            evidence.AcquisitionError):
        print("Fixed-cadence empirical tail-risk evaluation refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
