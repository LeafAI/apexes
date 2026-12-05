#!/usr/bin/env python3
"""Describe retained depth observation support, not live market availability."""
import argparse
from collections import Counter
from fractions import Fraction
import json
from pathlib import Path
import sys

import acquire_depth_evidence as acquisition
import review_depth_grid as grid
import review_depth_book as book
import review_depth_journal as journal

require = journal.require
KINDS = ("snapshot_to_first_increment", "between_increments",
         "last_increment_to_invalidation", "between_invalidations",
         "invalidation_to_snapshot")
RANGES = ("overlap", "adjacent", "numeric_gap")


def ratio(numerator, denominator):
    require(0 <= numerator <= denominator, "invalid time share")
    return book.fraction_json(Fraction(numerator, denominator)) if denominator else None


class Gaps:
    """Bounded exact sums/extrema; equal timestamps retain zero intervals."""
    def __init__(self):
        self.count = self.total = self.zero = 0
        self.minimum = self.maximum = None

    def add(self, value):
        require(type(value) is int and value >= 0, "negative observation interval")
        self.count += 1
        self.total += value
        self.zero += int(value == 0)
        self.minimum = value if self.minimum is None else min(value, self.minimum)
        self.maximum = value if self.maximum is None else max(value, self.maximum)

    def report(self):
        require(0 <= self.zero <= self.count and
                (self.minimum is None) == (self.count == 0) and
                (self.maximum is None) == (self.count == 0),
                "invalid interval accounting")
        if self.count:
            require(self.minimum*self.count <= self.total <= self.maximum*self.count,
                    "invalid interval extrema")
        return {"count": self.count, "zero_count": self.zero, "sum_ns": self.total,
                "min_ns": self.minimum, "max_ns": self.maximum,
                "mean_ns": book.fraction_json(Fraction(self.total,self.count))
                if self.count else None}


def transition(before, after):
    names = {("snapshot","increment"):KINDS[0],
             ("increment","increment"):KINDS[1],
             ("increment","invalidation"):KINDS[2],
             ("invalidation","invalidation"):KINDS[3],
             ("invalidation","snapshot"):KINDS[4]}
    require((before,after) in names, "unexpected retained event transition")
    return names[before,after]


def native_range(source, prior):
    """Compare numeric labels only; a numeric gap is not a missing frame."""
    first,last = source["first"],source["last"]
    require(last > prior, "nonadvancing native range")
    advance = last-prior
    width = last-first+1
    overlap = max(0, prior-first+1)
    gap = max(0, first-prior-1)
    require(width-overlap+gap == advance, "native range arithmetic mismatch")
    return ("overlap" if overlap else "numeric_gap" if gap else "adjacent",
            advance,width,overlap,gap)


def intervals(data):
    """Retain half-open ranges bounded by first and last bridged increments."""
    result = []
    for row in data:
        first,last = row["first_increment_ns"],row["last_increment_ns"]
        require(type(first) is int and type(last) is int and first <= last,
                "invalid bridged interval")
        if result:
            require(result[-1][1] <= first, "overlapping bridged intervals")
        if first < last:
            result.append((first,last))
    return result


def overlap(left, right):
    """Linear intersection of nonoverlapping interval lists, no extrapolation."""
    for rows in (left,right):
        require(all(a < b for a,b in rows) and
                all(a[1] <= b[0] for a,b in zip(rows,rows[1:])),
                "invalid overlap input")
    i=j=duration=pieces=0
    while i<len(left) and j<len(right):
        a,b=left[i],right[j]
        start,end=max(a[0],b[0]),min(a[1],b[1])
        if start<end:
            duration += end-start
            pieces += 1
        if a[1]<=b[1]:
            i+=1
        if b[1]<=a[1]:
            j+=1
    return duration,pieces


def inspect_support(events, selection, reconstructed):
    require(type(events) is list and 0 < len(events) <= book.MAX_EVENTS,
            "availability event budget exceeded")
    gaps = {key:Gaps() for key in KINDS}
    native = Counter()
    native_totals = Counter()
    native_by_position = {key:Counter() for key in ("first_increment","later_increment")}
    native_counts = Counter()
    spans = []
    previous = prior = None
    first_stamp = last_stamp = None
    active = None
    kinds = Counter()

    def finish():
        require(active is not None and active["increments"] > 0,"unbridged snapshot")
        active["snapshot_to_first_increment_ns"] = active["first_increment_ns"]-active["snapshot_ns"]
        active["bridged_observation_span_ns"] = active["last_increment_ns"]-active["first_increment_ns"]
        spans.append(active)

    for index,event in enumerate(events):
        d,stamp,invalid = journal.depth(event,selection["symbol"])
        kind = "invalidation" if invalid else "snapshot" if d["is_snapshot"] else "increment"
        kinds[kind] += 1
        if first_stamp is None:
            first_stamp = stamp
        if previous is not None:
            gaps[transition(previous,kind)].add(stamp-last_stamp)
        previous,last_stamp = kind,stamp
        if invalid:
            if active is not None:
                finish()
                active = None
            prior = None
            continue
        if kind == "snapshot":
            require(active is None,"snapshot without reset")
            active = {"start_index":index,"end_index_exclusive":index+1,
                      "snapshot_ns":stamp,"snapshot_sequence":d["sequence"],
                      "increments":0}
        else:
            require(active is not None and prior is not None,"increment before snapshot")
            position = "first_increment" if not active["increments"] else "later_increment"
            relation,advance,width,old,gap = native_range(d["source_range"],prior)
            native[relation] += 1
            native_by_position[position][relation] += 1
            native_counts[position] += 1
            for key,value in (("advance",advance),("width",width),("overlap",old),("gap",gap)):
                native_totals[key] += value
            if position=="first_increment":
                active["first_increment_ns"] = stamp
            active.update(last_increment_ns=stamp,end_index_exclusive=index+1,
                          increments=active["increments"]+1)
        prior=d["sequence"]
        active["final_sequence"]=prior
    if active is not None:
        finish()
    span=last_stamp-first_stamp
    require(sum(g.count for g in gaps.values())==len(events)-1
            and sum(g.total for g in gaps.values())==span,"time partition mismatch")
    require(kinds["snapshot"]==reconstructed["snapshots"]==len(spans)
            and kinds["increment"]==reconstructed["increments"]
            and kinds["invalidation"]==reconstructed["invalidations"],"event accounting mismatch")
    require(len(spans)==len(reconstructed["segments"]),"segment count mismatch")
    for actual,expected in zip(spans,reconstructed["segments"]):
        require(all(actual[key]==expected[key] for key in
                    ("start_index","end_index_exclusive","snapshot_sequence","final_sequence"))
                and actual["increments"]+1==expected["events"]
                and actual["snapshot_to_first_increment_ns"]+
                    actual["bridged_observation_span_ns"]==expected["recorded_observation_span_ns"],
                "segment support mismatch")
    bridged=sum(b-a for a,b in intervals(spans))
    require(bridged==gaps["between_increments"].total
            and sum(s["snapshot_to_first_increment_ns"] for s in spans)==gaps[KINDS[0]].total,
            "bridged span mismatch")
    require(sum(native.values())==kinds["increment"]
            and native_counts["first_increment"]==len(spans)
            and all(sum(native_by_position[pos].values())==count
                    for pos,count in native_counts.items())
            and all(sum(group[k] for group in native_by_position.values())==native[k] for k in RANGES)
            and native_totals["width"]-native_totals["overlap"]+native_totals["gap"]==native_totals["advance"],
            "native range accounting mismatch")
    return {"first_recorded_ns":first_stamp,"last_recorded_ns":last_stamp,
            "recorded_span_ns":span,"adjacent_intervals":{key:g.report() for key,g in gaps.items()},
            "bridged_observation_span_ns":bridged,
            "bridged_share_of_recorded_span":ratio(bridged,span),
            "segments":spans,
            "native_range_diagnostics":{
                "relation_counts":{key:native[key] for key in RANGES},
                "by_increment_position":{pos:{k:counts[k] for k in RANGES}
                                         for pos,counts in native_by_position.items()},
                "sum_numeric_sequence_advance":str(native_totals["advance"]),
                "sum_native_range_width":str(native_totals["width"]),
                "sum_range_labels_at_or_below_prior":str(native_totals["overlap"]),
                "sum_numeric_labels_between_prior_and_range":str(native_totals["gap"]),
                "numeric_gaps_are_missing_frames":False},
            "recorded_spans_are_continuous_market_availability":False}


def inspect(bundle,raw,selection,instrument):
    result=grid.inspect(bundle,raw,selection,instrument)
    return {**result,"observation_support":inspect_support(bundle["events"],selection,result["book"])}


def pair_support(markets):
    require([row["market"] for row in markets]==["spot","usd_m_perpetual"],"wrong market order")
    a,b=(row["observation_support"] for row in markets)
    left,right=intervals(a["segments"]),intervals(b["segments"])
    common,pieces=overlap(left,right)
    union=a["bridged_observation_span_ns"]+b["bridged_observation_span_ns"]-common
    wall=max(0,min(a["last_recorded_ns"],b["last_recorded_ns"])-
             max(a["first_recorded_ns"],b["first_recorded_ns"]))
    require(0<=common<=min(wall,a["bridged_observation_span_ns"],b["bridged_observation_span_ns"])
            and union>=common,"paired support mismatch")
    return {"recorded_span_intersection_ns":wall,"bridged_span_intersection_ns":common,
            "bridged_span_intersection_pieces":pieces,"bridged_span_union_ns":union,
            "bridged_intersection_share_of_union":ratio(common,union),
            "bridged_intersection_share_of_recorded_span_intersection":ratio(common,wall),
            "cross_market_clock_synchronization_verified":False,
            "simultaneous_market_availability_verified":False}


def verify(root,selected):
    result=journal.verify(root,selected,instrument_bundle_inspector=inspect)
    return {**result,"kind":"paired_depth_recorded_availability_review",
            "recorded_observation_support_verified":True,
            "selected_instrument_grid_alignment_verified":True,
            "recorded_pair_support":pair_support(result["markets"]),
            "original_exchange_frames_verified":False,"continuous_market_coverage_verified":False,
            "historical_exchange_grid_attested":False,"execution_replay_equivalence_verified":False}


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--sha256",required=True)
    args=parser.parse_args(argv)
    try:
        result=verify(args.root,args.sha256)
    except (acquisition.AcquisitionError,OSError,ValueError,TypeError,KeyError,
            AttributeError,ArithmeticError,RecursionError):
        print("Paired depth recorded availability review refused",file=sys.stderr)
        return 1
    print(json.dumps(result,sort_keys=True,indent=2))
    return 0


if __name__=="__main__":
    sys.exit(main())
