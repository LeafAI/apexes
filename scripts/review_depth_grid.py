#!/usr/bin/env python3
"""Review retained depth alignment against each exact selected instrument grid.

This checks the selected normalized values, not historical exchange metadata,
tradeable order filters, frame authenticity, or upstream completeness.
"""
import argparse
from collections import Counter
from fractions import Fraction
import json
from pathlib import Path
import sys

import acquire_depth_evidence as acquisition
import qualify_paired_depth as paired
import review_depth_book as book
import review_depth_journal as journal
from review_queue_calibration_numeric import exact, bounded

require = journal.require
SIDES = ("bids", "asks")
KINDS = ("snapshot", "increment")
MAX_SEGMENTS = 100_000


def grid(value, market, symbol):
    """Admit the already selected instrument in the exact Decimal domain."""
    paired.validate_instrument_value(value, market, symbol)
    tick, lot, multiplier = (exact(value[key])
                             for key in ("tick_size", "lot_size", "multiplier"))
    require(tick > 0 and lot > 0 and multiplier > 0, "invalid instrument grid")
    return tick, lot, multiplier


def units(value, step):
    require(isinstance(value, Fraction) and isinstance(step, Fraction)
            and step > 0 and value >= 0, "invalid grid input")
    ratio = bounded(value/step)
    require(ratio.denominator == 1, "value outside selected instrument grid")
    return ratio.numerator


def decode_fraction(value):
    journal.fields(value, {"numerator", "denominator"})
    require(type(value["numerator"]) is str and type(value["denominator"]) is str,
            "invalid exact fraction")
    result = bounded(Fraction(int(value["numerator"]), int(value["denominator"])))
    require(book.fraction_json(result) == value, "noncanonical exact fraction")
    return result


class Rows:
    """Bounded counts and extrema over input rows, not cumulative liquidity."""
    def __init__(self):
        self.count = self.zero = 0
        self.min_ticks = self.max_ticks = None
        self.min_lots = self.max_lots = None
        self.sum_lots = 0

    def add(self, price_ticks, quantity_lots):
        require(type(price_ticks) is int and price_ticks > 0
                and type(quantity_lots) is int and quantity_lots >= 0,
                "invalid grid units")
        self.count += 1
        self.zero += int(quantity_lots == 0)
        self.min_ticks = price_ticks if self.min_ticks is None else min(self.min_ticks, price_ticks)
        self.max_ticks = price_ticks if self.max_ticks is None else max(self.max_ticks, price_ticks)
        if quantity_lots:
            self.min_lots = quantity_lots if self.min_lots is None else min(self.min_lots, quantity_lots)
            self.max_lots = quantity_lots if self.max_lots is None else max(self.max_lots, quantity_lots)
        self.sum_lots += quantity_lots

    def merge(self, other):
        self.count += other.count
        self.zero += other.zero
        self.sum_lots += other.sum_lots
        for field, op in (("min_ticks", min), ("max_ticks", max),
                          ("min_lots", min), ("max_lots", max)):
            value = getattr(other, field)
            if value is not None:
                prior = getattr(self, field)
                setattr(self, field, value if prior is None else op(prior, value))

    def signature(self):
        return (self.count, self.zero, self.min_ticks, self.max_ticks,
                self.min_lots, self.max_lots, self.sum_lots)

    def report(self):
        require(0 <= self.zero <= self.count, "grid row count mismatch")
        require((self.min_ticks is None) == (self.count == 0)
                and (self.max_ticks is None) == (self.count == 0)
                and (self.min_lots is None) == (self.count == self.zero)
                and (self.max_lots is None) == (self.count == self.zero),
                "grid extrema count mismatch")
        # Use strings for potentially large exact integer units.
        def wire(value):
            return str(value) if value is not None else None
        return {
            "rows": self.count,
            "zero_quantity_rows": self.zero,
            "positive_quantity_rows": self.count-self.zero,
            "minimum_price_ticks": wire(self.min_ticks),
            "maximum_price_ticks": wire(self.max_ticks),
            "minimum_positive_quantity_lots": wire(self.min_lots),
            "maximum_positive_quantity_lots": wire(self.max_lots),
            "sum_input_row_quantity_lots": wire(self.sum_lots),
        }


def segment_units(segment, tick, lot):
    low = units(decode_fraction(segment["minimum_spread"]), tick)
    high = units(decode_fraction(segment["maximum_spread"]), tick)
    require(0 < low <= high, "invalid reconstructed spread")
    top = {}
    for side in SIDES:
        value = segment["last_top"][side]
        p = units(decode_fraction(value["price"]), tick)
        q = units(decode_fraction(value["quantity"]), lot)
        require(p > 0 and q > 0, "invalid reconstructed top")
        top[side] = {"price_ticks": str(p), "quantity_lots": str(q)}
    final_spread = int(top["asks"]["price_ticks"])-int(top["bids"]["price_ticks"])
    require(low <= final_spread <= high, "inconsistent final spread")
    return {
        "start_index": segment["start_index"],
        "end_index_exclusive": segment["end_index_exclusive"],
        "minimum_spread_ticks": str(low),
        "maximum_spread_ticks": str(high),
        "final_spread_ticks": str(final_spread),
        "final_top": top,
    }


def inspect_grid(events, selection, instrument, reconstructed):
    tick, lot, multiplier = grid(instrument, selection["market"], selection["symbol"])
    require(type(events) is list and 0 < len(events) <= book.MAX_EVENTS,
            "grid event budget exceeded")
    require(type(reconstructed["segments"]) is list
            and 0 < len(reconstructed["segments"]) <= MAX_SEGMENTS,
            "grid segment budget exceeded")
    total = Rows()
    by_side = {side: Rows() for side in SIDES}
    by_kind = {kind: Rows() for kind in KINDS}
    by_side_kind = {side: {kind: Rows() for kind in KINDS} for side in SIDES}
    event_counts = Counter()
    zero_row_increments = 0
    for event in events:
        value, _, invalidation = journal.depth(event, selection["symbol"])
        if invalidation:
            event_counts["invalidation"] += 1
            continue
        kind = "snapshot" if value["is_snapshot"] else "increment"
        event_counts[kind] += 1
        zero_row_increments += int(kind == "increment" and not value["bids"] and not value["asks"])
        for side in SIDES:
            for price, quantity in book.levels(value[side], side, value["is_snapshot"]):
                p = units(price, tick)
                q = units(quantity, lot)
                total.add(p, q)
                require(total.count <= book.MAX_TOTAL_LEVELS, "grid level budget exceeded")
                by_side[side].add(p, q)
                by_kind[kind].add(p, q)
                by_side_kind[side][kind].add(p, q)
    require(sum(event_counts.values()) == len(events), "grid event count mismatch")
    require(event_counts["snapshot"] == reconstructed["snapshots"]
            and event_counts["increment"] == reconstructed["increments"]
            and event_counts["invalidation"] == reconstructed["invalidations"]
            and total.count == reconstructed["normalized_level_rows"], "grid reconstruction mismatch")
    require(total.count > 0 and by_kind["snapshot"].zero == 0,
            "invalid snapshot grid rows")
    for groups in (by_side.values(), by_kind.values(),
                   (by_side_kind[s][k] for s in SIDES for k in KINDS)):
        merged = Rows()
        for group in groups:
            merged.merge(group)
        require(merged.signature() == total.signature(), "grid partition mismatch")
    for side in SIDES:
        operations = reconstructed["level_operations"][side]
        require(by_side[side].count == sum(operations.values())
                and by_side[side].zero == operations["deleted"]+operations["absent_delete"],
                "grid deletion accounting mismatch")
    segments = [segment_units(segment, tick, lot) for segment in reconstructed["segments"]]
    require(len(segments) == event_counts["snapshot"], "grid segment count mismatch")
    return {
        "selected_grid": {
            "tick_size": book.fraction_json(tick),
            "lot_size": book.fraction_json(lot),
            "multiplier": book.fraction_json(multiplier),
        },
        "events": {key:event_counts[key] for key in ("snapshot","increment","invalidation")},
        "increments_without_level_rows": zero_row_increments,
        "overall": total.report(),
        "by_side": {side: rows.report() for side, rows in by_side.items()},
        "by_event_kind": {kind: rows.report() for kind, rows in by_kind.items()},
        "by_side_and_event_kind": {
            side:{kind: rows.report() for kind, rows in groups.items()}
            for side,groups in by_side_kind.items()
        },
        "segments": segments,
        "sum_input_quantities_are_retained_liquidity": False,
        "selected_instrument_grid_alignment_verified": True,
        "historical_exchange_grid_attested": False,
    }


def inspect(bundle, raw, selection, instrument):
    result = book.inspect(bundle, raw, selection)
    return {**result, "grid": inspect_grid(bundle["events"], selection,
                                         instrument, result["book"])}


def verify(root, selected):
    result = journal.verify(root, selected, instrument_bundle_inspector=inspect)
    return {
        **result, "kind": "paired_depth_selected_instrument_grid_review",
        "normalized_book_contract_verified": True,
        "retained_level_reconstruction_performed": True,
        "selected_instrument_grid_alignment_verified": True,
        "historical_exchange_grid_attested": False,
        "exchange_order_filter_compliance_verified": False,
        "original_exchange_frames_verified": False,
        "execution_replay_equivalence_verified": False,
        "continuous_market_coverage_verified": False,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = verify(args.root, args.sha256)
    except (acquisition.AcquisitionError, OSError, ValueError, TypeError, KeyError,
            AttributeError, ArithmeticError, RecursionError):
        print("Paired depth selected grid review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
