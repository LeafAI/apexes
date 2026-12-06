#!/usr/bin/env python3
"""Compare selected retained inventory endpoints across invalidation gaps."""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys

import acquire_depth_evidence as acquisition
import review_depth_availability as availability
import review_depth_book as book
import review_depth_grid as grid
import review_depth_inventory as inventory
import review_depth_journal as journal
import depth_reset_quote_support as quote_support

require = journal.require
SIDES = book.SIDES
CLASSES = ("removed", "introduced", "unchanged", "increased", "decreased")
METRICS = ("levels", "lots", "tick_lots")


def endpoint(levels):
    return {"levels": len(levels), "lots": sum(levels.values()),
            "tick_lots": sum(price * quantity for price, quantity in levels.items())}


def encode(values):
    return {key: value if key == "levels" else str(value)
            for key, value in values.items()}


def compare(before, after):
    """Compare endpoints only, without imputing any path between them."""
    counts = Counter()
    retained = added = removed = retained_weighted = added_weighted = removed_weighted = 0
    for price in before.keys() | after.keys():
        old, new = before.get(price, 0), after.get(price, 0)
        require(type(price) is int and price > 0 and type(old) is int
                and type(new) is int and min(old, new) >= 0
                and max(old, new) > 0, "invalid endpoint level")
        if not old:
            kind = "introduced"
        elif not new:
            kind = "removed"
        elif old == new:
            kind = "unchanged"
        elif new > old:
            kind = "increased"
        else:
            kind = "decreased"
        counts[kind] += 1
        common = min(old, new)
        retained += common
        added += new - common
        removed += old - common
        retained_weighted += price * common
        added_weighted += price * (new - common)
        removed_weighted += price * (old - common)
    left, right = endpoint(before), endpoint(after)
    shared = sum(counts[k] for k in ("unchanged", "increased", "decreased"))
    require(left["levels"] == shared + counts["removed"]
            and right["levels"] == shared + counts["introduced"],
            "endpoint level conservation mismatch")
    require(left["lots"] == retained + removed and right["lots"] == retained + added
            and left["tick_lots"] == retained_weighted + removed_weighted
            and right["tick_lots"] == retained_weighted + added_weighted,
            "endpoint quantity conservation mismatch")
    return {"before": encode(left), "after": encode(right),
            "price_level_classes": {key: counts[key] for key in CLASSES},
            "shared_price_minimum_lots": str(retained),
            "before_minus_common_lots": str(removed),
            "after_minus_common_lots": str(added),
            "shared_price_minimum_tick_lots": str(retained_weighted),
            "before_minus_common_tick_lots": str(removed_weighted),
            "after_minus_common_tick_lots": str(added_weighted)}


class Totals:
    def __init__(self):
        self.count = 0
        self.before = Counter()
        self.after = Counter()
        self.classes = Counter()
        self.quantities = Counter()

    def add(self, result):
        self.count += 1
        for name in METRICS:
            self.before[name] += int(result["before"][name])
            self.after[name] += int(result["after"][name])
        self.classes.update(result["price_level_classes"])
        for key, value in result.items():
            if key not in ("before", "after", "price_level_classes"):
                self.quantities[key] += int(value)

    def report(self):
        common = sum(self.classes[k] for k in ("unchanged", "increased", "decreased"))
        require(self.before["levels"] == common + self.classes["removed"]
                and self.after["levels"] == common + self.classes["introduced"],
                "aggregate endpoint level mismatch")
        for suffix in ("lots", "tick_lots"):
            retained = self.quantities["shared_price_minimum_" + suffix]
            require(self.before[suffix] == retained + self.quantities["before_minus_common_" + suffix]
                    and self.after[suffix] == retained + self.quantities["after_minus_common_" + suffix],
                    "aggregate endpoint quantity mismatch")
        return {"pairs": self.count,
                "before": encode({k: self.before[k] for k in METRICS}),
                "after": encode({k: self.after[k] for k in METRICS}),
                "price_level_classes": {k: self.classes[k] for k in CLASSES},
                **{prefix + suffix: str(self.quantities[prefix + suffix])
                   for prefix in ("shared_price_minimum_", "before_minus_common_",
                                  "after_minus_common_") for suffix in ("lots", "tick_lots")}}


def diagnostics(events, selection, instrument, validated):
    tick, lot, _ = grid.grid(instrument, selection["market"], selection["symbol"])
    require(type(events) is list and 0 < len(events) <= book.MAX_EVENTS,
            "reset event budget exceeded")
    active = pending = None
    gap_start = gap_last = None
    gap_count = rows = snapshots = closed = 0
    first_valid = last_valid = None
    groups = Counter()
    totals = {side: Totals() for side in SIDES}
    discarded = {side: Counter() for side in SIDES}
    unpaired = {side: Counter() for side in SIDES}
    intervals = availability.Gaps()
    gap_intervals = availability.Gaps()
    examples = []
    quote_pairs = quote_support.Support()
    gap_events = paired_invalidations = unpaired_invalidations = 0
    previous = None
    for index, event in enumerate(events):
        value, stamp, invalid = journal.depth(event, selection["symbol"])
        require(previous is None or previous <= stamp, "reset observation ordering mismatch")
        previous = stamp
        if invalid:
            if gap_start is None:
                gap_start = stamp
                gap_count += 1
                if active is not None:
                    pending = active
                    active = None
                    closed += 1
                    for side in SIDES:
                        pending[side].reconcile()
                        discarded[side].update(endpoint(pending[side].levels))
            gap_last = stamp
            gap_events += 1
            continue
        snapshot = value["is_snapshot"]
        if snapshot:
            require(active is None, "snapshot without reset")
            active = {side: inventory.Inventory() for side in SIDES}
            snapshots += 1
        else:
            require(active is not None and gap_start is None, "increment without active book")
        for side, state in active.items():
            for price, quantity in book.levels(value[side], side, snapshot):
                rows += 1
                require(rows <= book.MAX_TOTAL_LEVELS, "reset level row budget exceeded")
                state.apply(grid.units(price, tick), grid.units(quantity, lot), snapshot)
            state.observe()
        if snapshot and gap_start is not None:
            if pending is None:
                require(first_valid is None, "unexpected unpaired recovery")
                groups["leading"] += 1
                unpaired_invalidations += gap_events
            else:
                groups["paired"] += 1
                require(last_valid is not None and last_valid <= gap_start <= gap_last <= stamp,
                        "reset interval mismatch")
                intervals.add(stamp - last_valid)
                gap_intervals.add(stamp - gap_start)
                old_top = quote_support.best(pending,tick,lot)
                new_top = quote_support.best(active,tick,lot)
                segment = validated["book"]["segments"][snapshots-2]
                require(segment["end_index_exclusive"] == index-gap_events, "reset quote segment ordinal mismatch")
                quote_support.reconcile_top(old_top,segment["last_top"])
                quote_pairs.add(old_top,new_top,last_valid,gap_start,gap_last,stamp,gap_events)
                paired_invalidations += gap_events
                sides = {}
                for side in SIDES:
                    result = compare(pending[side].levels, active[side].levels)
                    totals[side].add(result)
                    sides[side] = result
                if len(examples) < 32:
                    examples.append({"recovery_event_index": index,
                                     "last_valid_to_snapshot_ns": stamp - last_valid,
                                     "first_invalidation_to_snapshot_ns": stamp - gap_start,
                                     "by_side": sides})
            pending = None
            gap_start = gap_last = None
            gap_events = 0
        first_valid = stamp if first_valid is None else first_valid
        last_valid = stamp
    if gap_start is not None:
        groups["trailing"] += 1
        unpaired_invalidations += gap_events
        require(pending is not None, "no valid inventory before trailing gap")
        for side in SIDES:
            unpaired[side].update(endpoint(pending[side].levels))
    require(sum(groups.values()) == gap_count == validated["gap_count"]
            and snapshots == validated["segment_count"], "reset gap inventory mismatch")
    expected = validated["inventory"]
    require(closed == expected["by_side"]["bids"]["reset_closed_segments"]
            == groups["paired"] + groups["trailing"], "reset closed segment mismatch")
    require(rows == validated["book"]["normalized_level_rows"], "reset level inventory mismatch")
    require(intervals.count == gap_intervals.count == groups["paired"], "reset duration count mismatch")
    require(paired_invalidations + unpaired_invalidations == validated["book"]["invalidations"],
            "reset quote invalidation accounting mismatch")
    quote_report = quote_pairs.report(groups["paired"],paired_invalidations,intervals.report(),gap_intervals.report())
    result = {}
    for side in SIDES:
        total = totals[side].report()
        for key in METRICS:
            require(discarded[side][key] == int(expected["by_side"][side]["discarded_at_reset"][key])
                    == int(total["before"][key]) + unpaired[side][key],
                    "discarded reset endpoint mismatch")
        require(total["pairs"] == groups["paired"], "reset pair count mismatch")
        result[side] = {**total, "unpaired_discarded": encode({k: unpaired[side][k] for k in METRICS})}
    return {"gap_groups": {key: groups[key] for key in ("leading", "paired", "trailing")},
            "last_valid_to_snapshot_ns": intervals.report(),
            "first_invalidation_to_snapshot_ns": gap_intervals.report(),
            "quote_endpoint_support": quote_report,
            "by_side": result, "examples": examples,
            "examples_truncated": groups["paired"] > len(examples),
            "endpoint_overlap_proves_order_identity": False,
            "endpoint_difference_proves_order_flow": False,
            "gap_duration_measures_exchange_outage": False}


def inspect(bundle, raw, selection, instrument):
    result = inventory.inspect(bundle, raw, selection, instrument)
    return {**result, "reset_support": diagnostics(bundle["events"], selection, instrument, result)}


def verify(root, selected):
    result = journal.verify(root, selected, instrument_bundle_inspector=inspect)
    return {**result, "kind": "paired_depth_reset_support_review",
            "selected_reset_endpoint_accounting_verified": True,
            "selected_inventory_conservation_verified": True,
            "batch_payload_hashes_recomputed": True,
            "ordered_replay_hashes_recomputed": True,
            "partition_hashes_recomputed": True,
            "selected_instrument_grid_alignment_verified": True,
            "recorded_pair_support": availability.pair_support(result["markets"]),
            "original_exchange_frames_verified": False,
            "continuous_market_coverage_verified": False,
            "historical_exchange_grid_attested": False,
            "execution_replay_equivalence_verified": False,
            "market_order_flow_inferred": False,
            "cross_market_inventory_aggregated": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = verify(args.root, args.sha256)
    except (acquisition.AcquisitionError, OSError, ValueError, TypeError, KeyError,
            AttributeError, ArithmeticError, RecursionError):
        print("Paired depth reset support review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
