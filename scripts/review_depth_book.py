#!/usr/bin/env python3
"""Bounded independent reconstruction of retained raw public depth.

This checks the collector's normalized level/merge contract, not exchange
frame authenticity, the Rust execution replay, or unseen market liquidity.
"""
import argparse
from collections import Counter
from fractions import Fraction
import heapq
import json
from pathlib import Path
import sys

import acquire_depth_evidence as acquisition
import review_depth_journal as journal
import depth_quote_transitions as quotes
import depth_quote_gap_support as quote_gaps
import depth_quote_quantity_gap_support as quantity_gaps
import depth_quote_imbalance_gap_support as imbalance_gaps
import depth_relative_spread_support as relative_spread
from review_queue_calibration_numeric import exact

require = journal.require
MAX_BOOK_LEVELS = 20_000
MAX_SNAPSHOT_LEVELS = 1_000
MAX_EVENT_LEVELS = 100_000
MAX_TOTAL_LEVELS = 2_000_000
MAX_EVENTS = 500_000
SIDES = ("bids", "asks")
CHANGES = ("inserted", "replaced", "unchanged", "deleted", "absent_delete")


def fraction_json(value):
    return {"numerator": str(value.numerator), "denominator": str(value.denominator)}


def levels(rows, side, snapshot):
    require(type(rows) is list and len(rows) <= (
        MAX_SNAPSHOT_LEVELS if snapshot else MAX_EVENT_LEVELS), "depth level budget exceeded")
    previous = None
    for row in rows:
        journal.fields(row, {"price", "quantity"})
        price, quantity = exact(row["price"]), exact(row["quantity"])
        require(price > 0 and quantity >= 0 and (not snapshot or quantity > 0),
                "invalid normalized depth level")
        if previous is not None:
            require(price < previous if side == "bids" else price > previous,
                    "unsorted or duplicate depth price")
        previous = price
        yield price, quantity


class Side:
    """Dictionary plus lazy best-price heap, with bounded heap compaction."""
    def __init__(self, name):
        self.name = name
        self.sign = -1 if name == "bids" else 1
        self.values = {}
        self.heap = []
        self.changes = Counter()

    def apply(self, rows, snapshot):
        if snapshot:
            self.values.clear()
            self.heap.clear()
        for price, quantity in levels(rows, self.name, snapshot):
            old = self.values.get(price)
            if quantity == 0:
                if old is None:
                    self.changes["absent_delete"] += 1
                else:
                    del self.values[price]
                    self.changes["deleted"] += 1
            elif old is None:
                self.values[price] = quantity
                heapq.heappush(self.heap, self.sign*price)
                self.changes["inserted"] += 1
            elif old == quantity:
                self.changes["unchanged"] += 1
            else:
                self.values[price] = quantity
                self.changes["replaced"] += 1
        require(len(self.values) <= MAX_BOOK_LEVELS, "retained book side exceeds level limit")
        # A removed price may be reinserted before its stale heap entry
        # reaches the top. Duplicate entries do not alter the best price,
        # but compaction prevents unbounded growth in that case.
        if len(self.heap) > 2*len(self.values)+64:
            self.heap = [self.sign*price for price in self.values]
            heapq.heapify(self.heap)

    def best(self):
        while self.heap:
            price = self.sign*self.heap[0]
            if price in self.values:
                return price, self.values[price]
            heapq.heappop(self.heap)
        raise ValueError("retained book has an empty side")

    def clear(self):
        self.values.clear()
        self.heap.clear()


class Segment:
    def __init__(self, index, stamp, sequence, timing=None, quantity_timing=None, imbalance_timing=None, relative_timing=None):
        self.start = index
        self.last = index
        self.first_stamp = stamp
        self.last_stamp = stamp
        self.snapshot_sequence = sequence
        self.final_sequence = sequence
        self.events = 0
        self.top_changes = Counter()
        self.previous = None
        self.minimum_spread = self.maximum_spread = None
        self.maximum_levels = {side: 0 for side in SIDES}
        self.minimum_levels = {side: MAX_BOOK_LEVELS for side in SIDES}
        self.last_top = None
        self.quote_transitions = quotes.Segment()
        self.timing = timing
        self.quantity_timing = quantity_timing
        self.imbalance_timing = imbalance_timing
        self.imbalance_inventory = imbalance_gaps.Inventory()
        self.relative_timing = relative_timing
        self.relative_inventory = relative_spread.Inventory()
        self.largest_observation_gap_ns = 0

    def add(self, index, stamp, seq, sides):
        top = {side: sides[side].best() for side in SIDES}
        spread = top["asks"][0]-top["bids"][0]
        self.quote_transitions.add(top)
        self.imbalance_inventory.add(top)
        self.relative_inventory.add(top)
        if self.previous is not None:
            kind = quote_gaps.KINDS[0 if self.events == 1 else 1]
            if self.timing is not None:
                self.timing.add(kind, stamp-self.last_stamp, self.previous, top)
            if self.quantity_timing is not None:
                self.quantity_timing.add(kind, stamp-self.last_stamp, self.previous, top)
            if self.imbalance_timing is not None:
                self.imbalance_timing.add(kind, stamp-self.last_stamp, self.previous, top)
            if self.relative_timing is not None:
                self.relative_timing.add(kind, stamp-self.last_stamp, self.previous, top)
        require(spread > 0, "retained book is locked or crossed")
        for side in SIDES:
            count = len(sides[side].values)
            self.minimum_levels[side] = min(self.minimum_levels[side], count)
            self.maximum_levels[side] = max(self.maximum_levels[side], count)
            if self.previous is not None:
                before = self.previous[side]
                after = top[side]
                self.top_changes[side+"_price"] += int(before[0] != after[0])
                self.top_changes[side+"_level"] += int(before != after)
        self.minimum_spread = spread if self.minimum_spread is None else min(self.minimum_spread, spread)
        self.maximum_spread = spread if self.maximum_spread is None else max(self.maximum_spread, spread)
        self.largest_observation_gap_ns = max(self.largest_observation_gap_ns, stamp-self.last_stamp)
        self.last, self.last_stamp, self.final_sequence = index, stamp, seq
        self.events += 1
        self.previous = top
        self.last_top = top

    def report(self):
        require(self.events >= 2, "unbridged book segment")
        return {
            "start_index": self.start, "end_index_exclusive": self.last+1,
            "events": self.events, "snapshot_sequence": self.snapshot_sequence,
            "final_sequence": self.final_sequence,
            "recorded_observation_span_ns": self.last_stamp-self.first_stamp,
            "largest_within_segment_observation_gap_ns": self.largest_observation_gap_ns,
            "minimum_levels": self.minimum_levels, "maximum_levels": self.maximum_levels,
            "minimum_spread": fraction_json(self.minimum_spread),
            "maximum_spread": fraction_json(self.maximum_spread),
            "best_price_changes": {side: self.top_changes[side+"_price"] for side in SIDES},
            "best_level_changes": {side: self.top_changes[side+"_level"] for side in SIDES},
            "last_top": {side: {"price": fraction_json(price), "quantity": fraction_json(quantity)}
                         for side, (price, quantity) in self.last_top.items()},
        }


def reconstruct(events, selection):
    require(type(events) is list and 0 < len(events) <= MAX_EVENTS,
            "book event budget exceeded")
    sides = {side: Side(side) for side in SIDES}
    chain = journal.Segments(selection["market"])
    segments = []
    quote_totals = quotes.Totals()
    quote_timing = quote_gaps.Support()
    quantity_timing = quantity_gaps.Support()
    imbalance_timing = imbalance_gaps.Support()
    imbalance_endpoints = imbalance_gaps.Endpoints()
    relative_timing = relative_spread.Support()
    relative_endpoints = relative_spread.Endpoints()
    active = None
    total_rows = invalidations = snapshots = increments = 0

    def close():
        if active is not None:
            summary = active.report()
            quote_totals.merge(active.quote_transitions.finish(
                summary["events"], summary["best_price_changes"], summary["best_level_changes"]))
            imbalance_endpoints.add(active.imbalance_inventory, summary["events"], active.last_top)
            relative_endpoints.add(active.relative_inventory, summary["events"], active.last_top)
            segments.append(summary)

    for index, event in enumerate(events):
        d, stamp, invalidation = journal.depth(event, selection["symbol"])
        chain.add(index, d, stamp, invalidation)
        if invalidation:
            close()
            active = None
            for side in sides.values():
                side.clear()
            invalidations += 1
            continue
        if d["is_snapshot"]:
            require(d.get("source_range") is None, "snapshot has native delta range")
            require(active is None, "snapshot without reset")
            active = Segment(index, stamp, d["sequence"], quote_timing, quantity_timing, imbalance_timing, relative_timing)
            snapshots += 1
        else:
            require(active is not None, "increment before snapshot")
            increments += 1
        total_rows += len(d["bids"])+len(d["asks"])
        require(total_rows <= MAX_TOTAL_LEVELS, "total depth level budget exceeded")
        for name, side in sides.items():
            side.apply(d[name], d["is_snapshot"])
        active.add(index, stamp, d["sequence"], sides)
    close()
    expected = chain.finish()
    require(len(segments) == len(expected["segments"]) == snapshots and
            sum(segment["events"] for segment in segments) == snapshots+increments and
            snapshots+increments+invalidations == len(events), "book accounting mismatch")
    for actual, declared in zip(segments, expected["segments"]):
        require(all(actual[key] == declared[key] for key in (
            "start_index", "end_index_exclusive", "snapshot_sequence", "final_sequence")),
            "book segment mismatch")
    changes = {name: {kind: side.changes[kind] for kind in CHANGES}
               for name, side in sides.items()}
    require(sum(sum(counts.values()) for counts in changes.values()) == total_rows,
            "level operation accounting mismatch")
    price_changes = {s:sum(segment["best_price_changes"][s] for segment in segments) for s in SIDES}
    level_changes = {s:sum(segment["best_level_changes"][s] for segment in segments) for s in SIDES}
    quote_report = quote_totals.report(snapshots,increments,price_changes,level_changes)
    gap_report = quote_timing.report(
        quote_report, snapshots, increments,
        sum(segment["recorded_observation_span_ns"] for segment in segments),
        max((segment["largest_within_segment_observation_gap_ns"] for segment in segments),
            default=0))
    quantity_report = quantity_timing.report(quote_report, gap_report)
    imbalance_report = imbalance_timing.report(gap_report, quantity_report, imbalance_endpoints, snapshots, increments)
    return {
        "quote_transitions": quote_report,
        "quote_gap_support": gap_report,
        "quote_quantity_gap_support": quantity_report,
        "quote_imbalance_gap_support": imbalance_report,
        "relative_spread_support": relative_timing.report(gap_report, imbalance_report, relative_endpoints, snapshots, increments),
        "snapshots": snapshots, "increments": increments, "invalidations": invalidations,
        "normalized_level_rows": total_rows, "level_operations": changes, "segments": segments,
    }


def inspect(bundle, raw, selection):
    accounting = journal.inspect(bundle, raw, selection)
    book = reconstruct(bundle["events"], selection)
    require(book["invalidations"] == accounting["invalidations"] and
            len(book["segments"]) == accounting["segment_count"], "journal and book differ")
    return {**accounting, "book": book}


def verify(root, selected):
    result = journal.verify(root, selected, bundle_inspector=inspect)
    return {**result, "kind": "paired_depth_book_reconstruction_review",
            "normalized_book_contract_verified": True,
            "retained_level_reconstruction_performed": True,
            "original_exchange_frames_verified": False,
            "exchange_tick_and_lot_alignment_verified": False,
            "execution_replay_equivalence_verified": False,
            "continuous_market_coverage_verified": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = verify(args.root, args.sha256)
    except (acquisition.AcquisitionError, OSError, ValueError, TypeError, KeyError,
            AttributeError, ArithmeticError, RecursionError):
        print("Paired depth book review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
