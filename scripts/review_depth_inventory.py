#!/usr/bin/env python3
"""Reconcile exact retained L2 inventory across snapshot, delta and reset boundaries."""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys

import acquire_depth_evidence as acquisition
import review_depth_availability as availability
import review_depth_book as book
import review_depth_grid as grid
import review_depth_journal as journal
import review_depth_payload as payload

require = journal.require
SIDES = book.SIDES
OPERATIONS = ("seed", "insert", "increase", "decrease", "unchanged", "delete", "absent_delete")
ADDITIONS = ("seed", "insert", "increase")
REMOVALS = ("decrease", "delete")
EVENT_EFFECTS = ("both_sides", "bids_only", "asks_only", "neither_side")


class Inventory:
    """One segment's side in exact selected tick and lot units."""
    def __init__(self):
        self.levels = {}
        self.counts = Counter()
        self.lots = Counter()
        self.tick_lots = Counter()
        self.input_lots = 0
        self.quantity = self.weighted = 0
        self.minimum = self.maximum = None

    def apply(self, price, quantity, snapshot):
        require(type(price) is int and price > 0 and type(quantity) is int
                and quantity >= 0, "invalid inventory units")
        previous = self.levels.get(price, 0)
        if snapshot:
            require(previous == 0 and quantity > 0, "invalid inventory seed")
            kind = "seed"
        elif quantity == 0:
            kind = "delete" if previous else "absent_delete"
        elif previous == 0:
            kind = "insert"
        elif quantity > previous:
            kind = "increase"
        elif quantity < previous:
            kind = "decrease"
        else:
            kind = "unchanged"
        change = quantity-previous
        self.counts[kind] += 1
        self.input_lots += quantity
        self.lots[kind] += abs(change)
        self.tick_lots[kind] += price*abs(change)
        self.quantity += change
        self.weighted += price*change
        if quantity:
            self.levels[price] = quantity
        else:
            self.levels.pop(price, None)
        return change != 0

    def observe(self):
        require(0 < len(self.levels) <= book.MAX_BOOK_LEVELS and self.quantity > 0
                and self.weighted > 0, "invalid inventory side")
        self.minimum = self.quantity if self.minimum is None else min(self.minimum, self.quantity)
        self.maximum = self.quantity if self.maximum is None else max(self.maximum, self.quantity)

    def reconcile(self):
        require(self.quantity == sum(self.levels.values())
                and self.weighted == sum(p*q for p,q in self.levels.items()),
                "inventory state mismatch")
        for totals, ending in ((self.lots,self.quantity),(self.tick_lots,self.weighted)):
            require(sum(totals[k] for k in ADDITIONS)-sum(totals[k] for k in REMOVALS)
                    == ending, "inventory conservation mismatch")
        require(self.counts["seed"]+self.counts["insert"]-self.counts["delete"] == len(self.levels),
                "inventory level conservation mismatch")
        require(self.minimum is not None and self.minimum <= self.quantity <= self.maximum,
                "inventory observation extrema mismatch")


class Totals:
    def __init__(self):
        self.counts = Counter()
        self.lots = Counter()
        self.tick_lots = Counter()
        self.input_lots = 0
        self.segments = self.closed = 0
        self.reset_levels = self.reset_lots = self.reset_weighted = 0
        self.final_levels = self.final_lots = self.final_weighted = 0
        self.minimum = self.maximum = None

    def add(self, side, reset):
        side.reconcile()
        self.segments += 1
        self.counts.update(side.counts)
        self.lots.update(side.lots)
        self.tick_lots.update(side.tick_lots)
        self.input_lots += side.input_lots
        self.minimum = side.minimum if self.minimum is None else min(self.minimum,side.minimum)
        self.maximum = side.maximum if self.maximum is None else max(self.maximum,side.maximum)
        if reset:
            self.closed += 1
            self.reset_levels += len(side.levels)
            self.reset_lots += side.quantity
            self.reset_weighted += side.weighted
        else:
            require(self.segments == self.closed+1, "duplicate open segment")
            self.final_levels = len(side.levels)
            self.final_lots = side.quantity
            self.final_weighted = side.weighted

    def report(self, expected, selected_grid):
        c = self.counts
        require(self.segments-self.closed in (0,1), "invalid terminal inventory")
        require({"inserted": c["seed"]+c["insert"], "replaced": c["increase"]+c["decrease"],
                 "unchanged": c["unchanged"], "deleted": c["delete"],
                 "absent_delete": c["absent_delete"]} == expected,
                "inventory and book operations differ")
        require(sum(c.values()) == selected_grid["rows"]
                and c["delete"]+c["absent_delete"] == selected_grid["zero_quantity_rows"]
                and self.input_lots == int(selected_grid["sum_input_row_quantity_lots"]),
                "inventory and grid rows differ")
        require(c["seed"]+c["insert"]-c["delete"] == self.reset_levels+self.final_levels,
                "aggregate level conservation mismatch")
        for totals, reset, final in ((self.lots,self.reset_lots,self.final_lots),
                                    (self.tick_lots,self.reset_weighted,self.final_weighted)):
            require(sum(totals[k] for k in ADDITIONS)-sum(totals[k] for k in REMOVALS)
                    == reset+final, "aggregate inventory conservation mismatch")
        return {"segments": self.segments, "reset_closed_segments": self.closed,
                "operation_counts": {k:c[k] for k in OPERATIONS},
                "absolute_changed_lots": {k:str(self.lots[k]) for k in OPERATIONS},
                "absolute_changed_tick_lots": {k:str(self.tick_lots[k]) for k in OPERATIONS},
                "sum_input_quantity_lots": str(self.input_lots),
                "discarded_at_reset": {"levels":self.reset_levels, "lots":str(self.reset_lots),
                                       "tick_lots":str(self.reset_weighted)},
                "terminal_retained": {"levels":self.final_levels,"lots":str(self.final_lots),
                                      "tick_lots":str(self.final_weighted)},
                "minimum_observed_inventory_lots": str(self.minimum),
                "maximum_observed_inventory_lots": str(self.maximum)}


def inventory(events, selection, instrument, reconstructed, aligned):
    tick, lot, _ = grid.grid(instrument,selection["market"],selection["symbol"])
    require(type(events) is list and 0 < len(events) <= book.MAX_EVENTS,
            "inventory event budget exceeded")
    totals = {name:Totals() for name in SIDES}
    active = None
    segments = iter(aligned["segments"])
    start = None
    counts = Counter()
    effects = Counter()
    total_rows = 0
    last = None

    def finish(reset):
        nonlocal active
        require(active is not None, "missing inventory segment")
        expected = next(segments,None)
        require(expected is not None and expected["start_index"] == start
                and expected["end_index_exclusive"] == last+1,"inventory segment mismatch")
        for name, side in active.items():
            best = (max if name == "bids" else min)(side.levels)
            require(expected["final_top"][name] == {
                "price_ticks":str(best),"quantity_lots":str(side.levels[best])},
                "inventory final top mismatch")
            totals[name].add(side,reset)
        active = None

    for index,event in enumerate(events):
        value,_,invalid = journal.depth(event,selection["symbol"])
        if invalid:
            counts["invalidation"] += 1
            if active is not None:
                finish(True)
            else:
                counts["invalidation_without_active_segment"] += 1
            continue
        snapshot = value["is_snapshot"]
        if snapshot:
            require(active is None,"inventory snapshot without reset")
            active = {name:Inventory() for name in SIDES}
            start = index
            counts["snapshot"] += 1
        else:
            require(active is not None,"inventory increment before snapshot")
            counts["increment"] += 1
        changed = []
        for name,side in active.items():
            effect = False
            for price,quantity in book.levels(value[name],name,snapshot):
                total_rows += 1
                require(total_rows <= book.MAX_TOTAL_LEVELS,"inventory row budget exceeded")
                effect |= side.apply(grid.units(price,tick),grid.units(quantity,lot),snapshot)
            side.observe()
            changed.append(effect)
        if not snapshot:
            effects[{(True,True):"both_sides",(True,False):"bids_only",
                     (False,True):"asks_only",(False,False):"neither_side"}[tuple(changed)]] += 1
        last = index
    terminal_active = active is not None
    if terminal_active:
        finish(False)
    require(next(segments,None) is None,"unreconciled inventory segments")
    require(all(counts[k] == reconstructed[k+"s"] for k in ("snapshot","increment","invalidation"))
            and total_rows == reconstructed["normalized_level_rows"]
            and sum(effects.values()) == counts["increment"],"inventory event accounting mismatch")
    require(all(t.segments == counts["snapshot"] and t.closed == counts["invalidation"]
                -counts["invalidation_without_active_segment"] for t in totals.values()),
            "inventory reset accounting mismatch")
    return {"events": {key:counts[key] for key in
                       ("snapshot","increment","invalidation","invalidation_without_active_segment")},
            "increment_effects":{key:effects[key] for key in EVENT_EFFECTS},
            "terminal_active_segment":terminal_active,
            "by_side":{name:total.report(reconstructed["level_operations"][name],
                                         aligned["by_side"][name]) for name,total in totals.items()},
            "tick_lots_are_execution_notional":False,
            "quantity_decreases_are_trades_or_cancellations":False}


def inspect(bundle,raw,selection,instrument):
    result = payload.inspect(bundle,raw,selection,instrument)
    return {**result,"inventory":inventory(bundle["events"],selection,instrument,
                                            result["book"],result["grid"])}


def verify(root,selected):
    result = journal.verify(root,selected,instrument_bundle_inspector=inspect)
    return {**result,"kind":"paired_depth_inventory_conservation_review",
            "selected_inventory_conservation_verified":True,
            "batch_payload_hashes_recomputed":True,"ordered_replay_hashes_recomputed":True,
            "partition_hashes_recomputed":True,"selected_instrument_grid_alignment_verified":True,
            "recorded_pair_support":availability.pair_support(result["markets"]),
            "original_exchange_frames_verified":False,"continuous_market_coverage_verified":False,
            "historical_exchange_grid_attested":False,"execution_replay_equivalence_verified":False,
            "market_order_flow_inferred":False,"cross_market_inventory_aggregated":False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--sha256",required=True)
    args=parser.parse_args(argv)
    try:
        result=verify(args.root,args.sha256)
    except (acquisition.AcquisitionError,OSError,ValueError,TypeError,KeyError,
            AttributeError,ArithmeticError,RecursionError):
        print("Paired depth inventory review refused",file=sys.stderr)
        return 1
    print(json.dumps(result,sort_keys=True,indent=2))
    return 0


if __name__=="__main__":
    sys.exit(main())
