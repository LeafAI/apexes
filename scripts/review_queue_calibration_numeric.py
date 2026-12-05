#!/usr/bin/env python3
"""Independently check selected isolated-queue calibration arithmetic.

This bounded, offline rational reviewer deliberately refuses quantity
operations that would require Rust Decimal rounding. Score fractions
may round: compare with a fixed absolute tolerance. No execution,
source attestation, empirical calibration or trading authorization.
"""
import argparse
from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction
import json
from pathlib import Path
import re
import sys

import qualify_queue_calibration as base
import acquire_depth_evidence as evidence

MAX_COEFFICIENT = 2**96 - 1
MAX_GRID_WORK = 250_000
MAX_MARKET_ROWS = 250_000
MAX_RATIONAL_BITS = 4096
SCORE_TOLERANCE = Fraction(1, 10**20)
SCORE_FIELDS = ("mean_absolute_fill_fraction_error",
                "mean_predicted_fill_fraction", "mean_observed_fill_fraction")
COUNT_FIELDS = ("samples", "predicted_full_fills", "observed_full_fills",
                "full_fill_mismatches")
VENUES = {"Sse", "Szse", "Hkex", "Nasdaq", "Nyse", "Binance", "Okx",
          "Coinbase", "EthereumMainnet"}
OBS_FIELDS = {"order_id", "accepted_at", "observed_until", "side",
              "limit_price", "quantity", "observed_filled", "snapshot", "trades"}
SNAP_FIELDS = {"symbol", "venue", "bids", "asks", "is_snapshot", "timestamp"}
TRADE_FIELDS = {"symbol", "venue", "price", "quantity", "side", "trade_id", "timestamp"}
DECIMAL_TEXT = re.compile(r"-?[0-9]{1,29}(?:\.[0-9]{1,28})?")
require = base.require


def exact(value):
    """Parse only fixed-decimal, exactly representable input quantities."""
    require(type(value) in (str, int, Decimal), "invalid numeric value")
    if type(value) is str:
        require(DECIMAL_TEXT.fullmatch(value) is not None, "unsupported decimal text")
        value = Decimal(value)
    elif type(value) is int:
        require(abs(value) <= MAX_COEFFICIENT, "integer outside exact domain")
        return Fraction(value)
    require(value.is_finite(), "nonfinite decimal")
    sign, digits, exponent = value.as_tuple()
    # Bound before converting to Fraction: an adversarial exponent may
    # otherwise allocate a huge integer, even in a small JSON document.
    require(len(digits) <= 29 and -28 <= exponent <= 28, "decimal outside exact domain")
    coefficient = int("".join(map(str, digits)))
    if exponent > 0:
        coefficient *= 10**exponent
    require(coefficient <= MAX_COEFFICIENT, "decimal coefficient outside exact domain")
    return Fraction(value)


def representable(value):
    """Check that an exact intermediate fits a 96-bit, scale-28 decimal."""
    denominator = value.denominator
    twos = fives = 0
    while denominator % 2 == 0:
        denominator //= 2
        twos += 1
    while denominator % 5 == 0:
        denominator //= 5
        fives += 1
    scale = max(twos, fives)
    require(denominator == 1 and scale <= 28, "quantity needs decimal rounding")
    coefficient = abs(value.numerator) * 2**(scale-twos) * 5**(scale-fives)
    require(coefficient <= MAX_COEFFICIENT, "quantity exceeds exact decimal capacity")
    return value


def bounded(value):
    require(value.numerator.bit_length() <= MAX_RATIONAL_BITS
            and value.denominator.bit_length() <= MAX_RATIONAL_BITS,
            "rational score exceeds arithmetic budget")
    return value


def elapsed_ns(start, end):
    # The shared parser preserves nanoseconds and normalizes offsets.
    seconds = end[0] - start[0]
    return (seconds.days*86400 + seconds.seconds)*10**9 + end[1]-start[1]


def object_fields(value, required, optional=()):
    require(type(value) is dict and required <= set(value) <= required | set(optional),
            "unexpected numeric evidence fields")


def market_identity(value, root):
    require(value["symbol"] == root["symbol"] and value["venue"] == root["venue"],
            "inconsistent observation market")


def positive(value):
    result = exact(value)
    require(result > 0, "nonpositive quantity or price")
    return result


@dataclass(frozen=True)
class Sample:
    order_id: str
    quantity: Fraction
    observed: Fraction
    visible: Fraction
    traded: Fraction


class MarketBudget:
    def __init__(self):
        self.rows = 0
        self.trade_ids = set()

    def add(self, rows):
        require(type(rows) is list, "invalid market rows")
        self.rows += len(rows)
        require(self.rows <= MAX_MARKET_ROWS, "market row budget exceeded")


def levels(value, descending, budget):
    budget.add(value)
    require(bool(value), "empty depth")
    result = []
    previous = None
    for row in value:
        object_fields(row, {"price", "quantity"})
        price, quantity = positive(row["price"]), positive(row["quantity"])
        if previous is not None:
            require(price < previous if descending else price > previous,
                    "unsorted or duplicate price level")
        result.append((price, quantity))
        previous = price
    return result


def visible_volume(root, row, side, limit, accepted, budget):
    snapshot = row["snapshot"]
    object_fields(snapshot, SNAP_FIELDS, ("sequence", "source_range"))
    market_identity(snapshot, root)
    require(snapshot["is_snapshot"] is True and snapshot.get("source_range") is None,
            "expected full snapshot without incremental source range")
    sequence = snapshot.get("sequence")
    require(sequence is None or (type(sequence) is int and 0 <= sequence < 2**64),
            "invalid snapshot sequence")
    age = elapsed_ns(base.timestamp(snapshot["timestamp"]), accepted)
    require(0 <= age <= root["max_snapshot_age_ms"]*10**6, "noncausal or stale snapshot")
    bids = levels(snapshot["bids"], True, budget)
    asks = levels(snapshot["asks"], False, budget)
    require(bids[0][0] < asks[0][0], "crossed depth")
    if side == "Buy":
        require(bids[-1][0] <= limit < asks[0][0], "nonpassive or out-of-depth buy")
        selected = (quantity for price, quantity in bids if price >= limit)
    else:
        require(bids[0][0] < limit <= asks[-1][0], "nonpassive or out-of-depth sell")
        selected = (quantity for price, quantity in asks if price <= limit)
    visible = Fraction(0)
    for quantity in selected:
        visible = representable(visible + quantity)
    return visible


def traded_volume(root, row, side, limit, accepted, end, budget):
    trades = row["trades"]
    budget.add(trades)
    previous = accepted
    volume = Fraction(0)
    for trade in trades:
        object_fields(trade, TRADE_FIELDS)
        market_identity(trade, root)
        identifier = trade["trade_id"]
        require(base.bounded_string(identifier) and identifier not in budget.trade_ids,
                "invalid or duplicate trade identity")
        budget.trade_ids.add(identifier)
        timestamp = base.timestamp(trade["timestamp"])
        require(accepted < timestamp <= end and previous <= timestamp, "noncausal trade")
        previous = timestamp
        price, quantity = positive(trade["price"]), positive(trade["quantity"])
        aggressor = trade["side"]
        require(type(aggressor) is str and aggressor in ("Buy", "Sell"), "ambiguous aggressor")
        if (side == "Buy" and aggressor == "Sell" and price <= limit
                or side == "Sell" and aggressor == "Buy" and price >= limit):
            volume = representable(volume + quantity)
    return volume


def samples(root, orders, holdout_ids):
    require(type(root["venue"]) is str and root["venue"] in VENUES, "unsupported venue")
    budget = MarketBudget()
    training, holdout = [], []
    selected = set(holdout_ids)
    for order_id, row in orders.items():
        object_fields(row, OBS_FIELDS)
        side = row["side"]
        require(type(side) is str and side in ("Buy", "Sell"), "invalid passive side")
        limit, quantity = positive(row["limit_price"]), positive(row["quantity"])
        observed = exact(row["observed_filled"])
        accepted, end = base.timestamp(row["accepted_at"]), base.timestamp(row["observed_until"])
        visible = visible_volume(root, row, side, limit, accepted, budget)
        traded = traded_volume(root, row, side, limit, accepted, end, budget)
        require(0 <= observed <= min(quantity, traded), "invalid maker label quantity")
        sample = Sample(order_id, quantity, observed, visible, traded)
        (holdout if order_id in selected else training).append(sample)
    return training, holdout


def predict(sample, factor):
    ahead = representable(sample.visible * factor)
    residual = representable(sample.traded - min(ahead, sample.traded))
    return min(sample.quantity, residual)


def score(group, factor):
    predicted_sum = observed_sum = error_sum = Fraction(0)
    predicted_full = observed_full = mismatch = 0
    predictions = []
    for sample in group:
        predicted = predict(sample, factor)
        p = predicted / sample.quantity
        o = sample.observed / sample.quantity
        predicted_sum = bounded(predicted_sum + p)
        observed_sum = bounded(observed_sum + o)
        error_sum = bounded(error_sum + abs(p-o))
        full = predicted == sample.quantity
        actual = sample.observed == sample.quantity
        predicted_full += int(full)
        observed_full += int(actual)
        mismatch += int(full != actual)
        predictions.append(predicted)
    count = len(group)
    return {
        "samples": count,
        "mean_absolute_fill_fraction_error": bounded(error_sum/count),
        "mean_predicted_fill_fraction": bounded(predicted_sum/count),
        "mean_observed_fill_fraction": bounded(observed_sum/count),
        "predicted_full_fills": predicted_full,
        "observed_full_fills": observed_full,
        "full_fill_mismatches": mismatch,
    }, predictions


def compare_score(actual, expected):
    for field in COUNT_FIELDS:
        require(type(actual[field]) is int and actual[field] == expected[field],
                "numeric score count mismatch")
    for field in SCORE_FIELDS:
        require(abs(exact(actual[field])-expected[field]) <= SCORE_TOLERANCE,
                "numeric score fraction mismatch")


@dataclass(frozen=True)
class ReviewedGrid:
    summary: dict
    training: list
    holdout: list
    errors: dict
    selected: Fraction


def review_details(root, report):
    base.report_shape(root, report)
    _, orders, holdout_ids = base.input_shape(root)
    factors = sorted(exact(factor) for factor in root["factors"])
    require(len(orders)*len(factors) <= MAX_GRID_WORK, "factor/sample work budget exceeded")
    training, holdout = samples(root, orders, holdout_ids)
    errors = {}
    for factor, candidate in zip(factors, report["training_candidates"]):
        computed, _ = score(training, factor)
        compare_score(candidate["training"], computed)
        errors[factor] = computed[SCORE_FIELDS[0]]
    selected = exact(report["selected_factor"])
    best = min(errors.values())
    # A rounded Rust score can break an exact rational near-tie differently.
    # Structural review already enforces the reported grid tie rule.
    require(errors[selected]-best <= 2*SCORE_TOLERANCE, "selected factor outside exact near-minimum")
    holdout_score, predictions = score(holdout, selected)
    compare_score(report["holdout"], holdout_score)
    for sample, predicted, observed_row in zip(holdout, predictions, report["holdout_predictions"]):
        for field, computed in (("visible_ahead", sample.visible), ("eligible_volume", sample.traded),
                                ("predicted_filled", predicted)):
            require(exact(observed_row[field]) == computed, "numeric holdout quantity mismatch")
    summary = {
        "training_samples": len(training),
        "holdout_samples": len(holdout),
        "training_factors_checked": len(factors),
        "exact_training_minima": sum(error == best for error in errors.values()),
        "training_candidates_within_rounding_band": sum(
            error-best <= 2*SCORE_TOLERANCE for error in errors.values()),
        "selected_factor_is_exact_minimum": errors[selected] == best,
        "score_absolute_tolerance": "0.00000000000000000001",
    }
    return ReviewedGrid(summary, training, holdout, errors, selected)


def review_arithmetic(root, report):
    return review_details(root, report).summary


@contextmanager
def selected_inputs(root, selected):
    """Hold the same selected bytes across any independent arithmetic review."""
    require(base.valid_digest(selected), "invalid selected marker digest")
    with base.selected_directory(root) as read:
        marker = read("selection.json", base.MAX_SELECTION)
        require(base.digest(marker) == selected, "selected marker digest mismatch")
        value = evidence.parse_json(marker)
        require(type(value) is dict and set(value) == base.SELECTION_FIELDS, "invalid selection")
        raw = read("input.json", base.MAX_INPUT)
        report = read("report.json", base.MAX_REPORT)
        expected = base.selection_for(raw, report, value["binary_sha256"])
        require(base.selection_bytes(expected) == marker, "selection contract mismatch")
        yield value, evidence.parse_json(raw), evidence.parse_json(report)


def review(root, selected):
    with selected_inputs(root, selected) as (value, inputs, report):
        result = review_arithmetic(inputs, report)
    return {
        "schema_version": 1, "kind": "queue_calibration_numeric_review",
        "selection_sha256": selected, "input_sha256": value["input_sha256"],
        "report_sha256": value["report_sha256"], "binary_sha256": value["binary_sha256"],
        **result,
        "selected_bytes_verified": True, "bounded_numeric_comparison_performed": True,
        "calibration_reexecuted": False, "exact_rust_rounding_parity_verified": False,
        "independent_provenance_verified": False, "empirical_calibration_qualified": False,
        "deployment_authorized": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args()
    try:
        result = review(args.root, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, ArithmeticError, RecursionError,
            evidence.AcquisitionError):
        print("Queue calibration numeric review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
