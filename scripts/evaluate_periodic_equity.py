#!/usr/bin/env python3
"""Offline fixed-cadence evaluation of explicitly selected backtest equity bytes.

No strategy execution, price interpolation, cash-flow adjustment or provenance
claim. Legacy report metrics are not consumed or overwritten.
"""
import argparse
from datetime import datetime, timezone
from decimal import Decimal, localcontext, ROUND_HALF_EVEN
import hashlib
import json
from pathlib import Path
import re
import sys

import acquire_depth_evidence as evidence

MAX_INPUT = 16 * 1024 * 1024
MAX_POINTS = 100_000
MAX_PERIOD = 31_536_000
YEAR_SECONDS = 31_536_000
PRECISION = 160
HEX = re.compile(r"[0-9a-f]{64}")
DECIMAL = re.compile(r"-?(?:0|[1-9][0-9]{0,28})(?:\.[0-9]{1,28})?")
TIMESTAMP = re.compile(
    r"([0-9]{4}-[0-9]{2}-[0-9]{2}T(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9])"
    r"(?:\.([0-9]{1,9}))?(Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def decimal(value):
    # Accept the report's decimal-string form or exact JSON integer/decimal.
    # Reject exponents in strings, nonfinite numbers and excess Rust scale.
    require(type(value) in (str, int, Decimal), "invalid decimal type")
    require(len(str(value)) <= 60, "oversized decimal")
    if type(value) is Decimal:
        require(value.is_finite() and -28 <= value.as_tuple().exponent <= 0,
                "decimal scale outside bounds")
        value = format(value, "f")
    else:
        value = str(value)
    require(DECIMAL.fullmatch(value) is not None, "invalid decimal representation")
    require(int(value.replace(".", "").lstrip("-")) <= 2**96-1, "decimal coefficient overflow")
    return Decimal(value)


def timestamp(value):
    require(type(value) is str and len(value) <= 40, "invalid timestamp")
    match = TIMESTAMP.fullmatch(value)
    require(match is not None, "invalid timestamp")
    whole, fraction, zone = match.groups()
    at = datetime.fromisoformat(whole + ("+00:00" if zone == "Z" else zone))
    elapsed = at.astimezone(timezone.utc) - EPOCH
    return (elapsed.days * 86400 + elapsed.seconds) * 10**9 + int((fraction or "").ljust(9, "0"))


def canonical_timestamp(nanoseconds):
    from datetime import timedelta
    whole, fraction = divmod(nanoseconds, 10**9)
    utc = EPOCH + timedelta(seconds=whole)
    return utc.isoformat(timespec="seconds").removesuffix("+00:00") + (
        f".{fraction:09d}" if fraction else "") + "Z"


def period(value):
    require(type(value) is int and 1 <= value <= MAX_PERIOD, "period outside bounds")
    return value


def parse_curve(raw, period_seconds):
    cadence = period(period_seconds) * 10**9
    require(type(raw) is bytes and 0 < len(raw) <= MAX_INPUT, "input outside bounds")
    value = evidence.parse_json(raw)
    require(type(value) is dict and type(value.get("equity_curve")) is list,
            "expected retained backtest equity curve")
    rows = value["equity_curve"]
    require(3 <= len(rows) <= MAX_POINTS, "equity sample count outside bounds")
    result = []
    for row in rows:
        require(type(row) is list and len(row) == 2, "invalid equity sample")
        at, equity = timestamp(row[0]), decimal(row[1])
        require(equity > 0, "nonpositive equity")
        if result:
            require(at - result[-1][0] == cadence, "irregular or unordered equity samples")
        result.append((at, equity))
    return result


def mean(values):
    if all(item == values[0] for item in values):
        return values[0]
    return sum(values, Decimal(0)) / len(values)


def sample_deviation(values, average):
    # Bessel-corrected sample deviation, not population deviation.
    variance = sum(((item-average)**2 for item in values), Decimal(0)) / (len(values)-1)
    return variance.sqrt()


def ratio(numerator, denominator):
    return None if denominator == 0 else numerator / denominator


def render(value):
    # All computed ratios use the same 34-significant-digit output policy.
    # Zero is canonical; unavailable values are JSON null, not zero.
    if value is None:
        return None
    if value == 0:
        return "0"
    return format(value, ".34g")


def returns(curve):
    return [(right[1]-left[1])/left[1] for left, right in zip(curve, curve[1:])]


def max_drawdown(curve):
    peak = curve[0][1]
    maximum = Decimal(0)
    for _, equity in curve:
        peak = max(peak, equity)
        maximum = max(maximum, (peak-equity)/peak)
    return maximum


def metrics(curve, target, period_seconds, annualize):
    values = returns(curve)
    average = mean(values)
    deviation = sample_deviation(values, average)
    excess = [value-target for value in values]
    average_excess = mean(excess)
    downside = (sum((min(value, Decimal(0))**2 for value in excess), Decimal(0))
                / len(excess)).sqrt()
    sharpe = ratio(average_excess, deviation)
    sortino = ratio(average_excess, downside)
    result = {
        "initial_equity": format(curve[0][1], "f"),
        "final_equity": format(curve[-1][1], "f"),
        "equity_change": format(curve[-1][1]-curve[0][1], "f"),
        "total_return": render((curve[-1][1]-curve[0][1])/curve[0][1]),
        "mean_period_return": render(average),
        "sample_period_volatility": render(deviation),
        "mean_period_excess_return": render(average_excess),
        "target_downside_deviation": render(downside),
        "period_sharpe": render(sharpe),
        "period_sortino": render(sortino),
        "max_sampled_drawdown": render(max_drawdown(curve)),
        "positive_periods": sum(value > 0 for value in values),
        "negative_periods": sum(value < 0 for value in values),
        "flat_periods": sum(value == 0 for value in values),
        "below_target_periods": sum(value < 0 for value in excess),
    }
    if annualize:
        periods = Decimal(YEAR_SECONDS) / Decimal(period_seconds)
        scale = periods.sqrt()
        result["annualized"] = {
            "periods_per_365_day_year": render(periods),
            "volatility": render(deviation * scale),
            "sharpe": render(None if sharpe is None else sharpe * scale),
            "sortino": render(None if sortino is None else sortino * scale),
        }
    else:
        result["annualized"] = None
    return result, values


def comparison_metrics(primary, reference, period_seconds, annualize):
    active = [left-right for left, right in zip(primary, reference)]
    average = mean(active)
    tracking = sample_deviation(active, average)
    information = ratio(average, tracking)
    result = {
        "mean_active_period_return": render(average),
        "sample_period_tracking_error": render(tracking),
        "period_information_ratio": render(information),
        "outperforming_periods": sum(value > 0 for value in active),
        "underperforming_periods": sum(value < 0 for value in active),
        "equal_periods": sum(value == 0 for value in active),
    }
    if annualize:
        scale = (Decimal(YEAR_SECONDS)/Decimal(period_seconds)).sqrt()
        result["annualized"] = {
            "tracking_error": render(tracking*scale),
            "information_ratio": render(None if information is None else information*scale),
        }
    else:
        result["annualized"] = None
    return result


def evaluate(raw, selected, *, period_seconds, target, annualize=False,
             reference_raw=None, reference_sha256=None):
    require(type(selected) is str and HEX.fullmatch(selected) and digest(raw) == selected,
            "selected report digest mismatch")
    require(type(annualize) is bool, "invalid annualization selection")
    require((reference_raw is None) == (reference_sha256 is None), "incomplete reference selection")
    target = decimal(target)
    require(-1 < target <= 1, "period target outside bounds")
    primary = parse_curve(raw, period_seconds)
    reference = None
    if reference_raw is not None:
        require(type(reference_sha256) is str and HEX.fullmatch(reference_sha256)
                and reference_sha256 != selected and digest(reference_raw) == reference_sha256,
                "invalid or identical reference digest")
        reference = parse_curve(reference_raw, period_seconds)
        require([at for at, _ in primary] == [at for at, _ in reference],
                "reference sample horizon differs")
    with localcontext() as context:
        context.prec = PRECISION
        context.rounding = ROUND_HALF_EVEN
        result, values = metrics(primary, target, period_seconds, annualize)
        relative = None
        reference_metrics = None
        if reference is not None:
            reference_metrics, ref_values = metrics(reference, target, period_seconds, annualize)
            relative = comparison_metrics(values, ref_values, period_seconds, annualize)
    return {
        "schema_version": 1, "kind": "offline_fixed_cadence_equity_evaluation",
        "primary_sha256": selected, "reference_sha256": reference_sha256,
        "period_seconds": period_seconds, "sample_count": len(primary),
        "return_count": len(primary)-1,
        "first_sample_utc": canonical_timestamp(primary[0][0]),
        "last_sample_utc": canonical_timestamp(primary[-1][0]),
        "constant_target_per_period": format(target, "f"),
        "annualization_convention": "365_day_sqrt_time" if annualize else None,
        "primary": result, "reference": reference_metrics, "comparison": relative,
        "source_equity_selected": True, "cash_flow_adjusted": False,
        "independent_source_provenance_verified": False, "strategy_reexecuted": False,
        "deployment_authorized": False,
    }


def evaluate_files(path, selected, *, period_seconds, target, annualize=False,
                   reference_path=None, reference_sha256=None):
    require((reference_path is None) == (reference_sha256 is None), "incomplete reference selection")
    raw = evidence.read_bytes(path, MAX_INPUT)
    ref = evidence.read_bytes(reference_path, MAX_INPUT) if reference_path is not None else None
    return evaluate(raw, selected, period_seconds=period_seconds, target=target,
                    annualize=annualize, reference_raw=ref, reference_sha256=reference_sha256)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--period-seconds", type=int, required=True)
    parser.add_argument("--target-per-period", required=True)
    parser.add_argument("--annualize-365", action="store_true")
    parser.add_argument("--reference", type=Path)
    parser.add_argument("--reference-sha256")
    args = parser.parse_args()
    try:
        result = evaluate_files(args.report, args.sha256, period_seconds=args.period_seconds,
                                target=args.target_per_period, annualize=args.annualize_365,
                                reference_path=args.reference, reference_sha256=args.reference_sha256)
    except (ValueError, TypeError, KeyError, OSError, ArithmeticError, RecursionError,
            evidence.AcquisitionError):
        print("Fixed-cadence equity evaluation refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
