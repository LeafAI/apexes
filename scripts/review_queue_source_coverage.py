#!/usr/bin/env python3
"""Diagnose retained market and maker-fill coverage, not upstream completeness."""
import argparse
from bisect import bisect_right
from collections import Counter
from fractions import Fraction
import json
from pathlib import Path
import sys

import acquire_depth_evidence as evidence
import qualify_queue_calibration as base
import review_queue_calibration_numeric as numeric
import review_queue_source_closure as closure
from review_queue_fit_diagnostics import rational

require = numeric.require


def ns(a, b):
    return numeric.elapsed_ns(a, b)


def distribution(values):
    """Exact integer extrema and nearest-rank median; no floating point."""
    if not values:
        return {"count": 0, "minimum": None, "median_lower": None, "maximum": None}
    values = sorted(values)
    require(all(type(v) is int and v >= 0 for v in values), "invalid coverage duration")
    return {"count": len(values), "minimum": values[0],
            "median_lower": values[(len(values)-1)//2], "maximum": values[-1]}


def eligible(side, limit, trade):
    return (side == "Buy" and trade[2] == "Sell" and trade[3] <= limit
            or side == "Sell" and trade[2] == "Buy" and trade[3] >= limit)


class Cohort:
    def __init__(self):
        self.counts = Counter()
        self.ages = []
        self.windows = []
        self.first_trade = []
        self.last_trade = []
        self.first_fill = []
        self.last_fill = []
        self.max_trade_gaps = []
        self.eligible_gaps = []
        self.fill_gaps = []
        self.eligible_volume = Fraction(0)
        self.observed_volume = Fraction(0)

    def add(self, row, snapshot, trades, order, limit_age):
        accepted = base.timestamp(row["accepted_at"])
        horizon = base.timestamp(row["observed_until"])
        age = ns(snapshot[0], accepted)
        require(0 <= age <= limit_age, "snapshot age outside admission bound")
        duration = ns(accepted, horizon)
        self.ages.append(age)
        self.windows.append(duration)
        self.counts["samples"] += 1
        self.counts["snapshot_age_at_limit"] += int(age == limit_age)
        self.counts["snapshot_sequence_missing"] += int(snapshot[1] is None)
        self.counts["trade_rows"] += len(trades)
        self.counts["empty_trade_windows"] += int(not trades)
        limit = numeric.positive(row["limit_price"])
        matches = [t for t in trades if eligible(row["side"], limit, t)]
        self.counts["eligible_trade_rows"] += len(matches)
        self.counts["ineligible_trade_rows"] += len(trades)-len(matches)
        self.counts["windows_without_eligible_trades"] += int(not matches)
        self.counts["trades_at_horizon"] += sum(t[0] == horizon for t in trades)
        self.counts["equal_timestamp_trade_transitions"] += sum(
            a[0] == b[0] for a,b in zip(trades,trades[1:]))
        self.eligible_volume = numeric.bounded(self.eligible_volume +
                                               sum((t[4] for t in matches), Fraction(0)))
        points = [accepted, *(t[0] for t in trades), horizon]
        self.max_trade_gaps.append(max(ns(a,b) for a,b in zip(points,points[1:])))
        eligible_points = [accepted, *(t[0] for t in matches), horizon]
        self.eligible_gaps.append(max(ns(a,b) for a,b in zip(eligible_points,eligible_points[1:])))
        if trades:
            self.first_trade.append(ns(accepted,trades[0][0]))
            self.last_trade.append(ns(trades[-1][0],horizon))
        fills = order["fills"]
        self.counts["maker_fill_rows"] += len(fills)
        self.counts["zero_fill_samples"] += int(not fills)
        self.counts["multiple_fill_samples"] += int(len(fills)>1)
        observed = numeric.exact(row["observed_filled"])
        self.observed_volume = numeric.bounded(self.observed_volume+observed)
        self.counts["full_fill_samples"] += int(observed == numeric.exact(row["quantity"]))
        fill_points = [accepted, *(base.timestamp(fill["timestamp"]) for fill in fills), horizon]
        self.fill_gaps.append(max(ns(a,b) for a,b in zip(fill_points,fill_points[1:])))
        if fills:
            self.first_fill.append(ns(accepted,base.timestamp(fills[0]["timestamp"])))
            self.last_fill.append(ns(base.timestamp(fills[-1]["timestamp"]),horizon))
            self.counts["fills_at_horizon"] += sum(
                base.timestamp(fill["timestamp"]) == horizon for fill in fills)

    def report(self):
        keys = ("samples", "snapshot_age_at_limit", "snapshot_sequence_missing",
                "trade_rows", "empty_trade_windows", "eligible_trade_rows",
                "ineligible_trade_rows", "windows_without_eligible_trades",
                "trades_at_horizon", "equal_timestamp_trade_transitions",
                "maker_fill_rows", "zero_fill_samples", "multiple_fill_samples",
                "full_fill_samples", "fills_at_horizon")
        require(self.counts["trade_rows"] == self.counts["eligible_trade_rows"]
                + self.counts["ineligible_trade_rows"], "trade classification mismatch")
        require(len(self.ages) == len(self.windows) == len(self.max_trade_gaps)
                == len(self.eligible_gaps) == len(self.fill_gaps)
                == self.counts["samples"], "sample duration mismatch")
        return {**{key:self.counts[key] for key in keys},
                "snapshot_age_ns":distribution(self.ages),
                "window_duration_ns":distribution(self.windows),
                "acceptance_to_first_trade_ns":distribution(self.first_trade),
                "last_trade_to_horizon_ns":distribution(self.last_trade),
                "maximum_recorded_print_gap_per_window_ns":distribution(self.max_trade_gaps),
                "maximum_eligible_print_gap_per_window_ns":distribution(self.eligible_gaps),
                "maximum_recorded_fill_gap_per_window_ns":distribution(self.fill_gaps),
                "acceptance_to_first_fill_ns":distribution(self.first_fill),
                "last_fill_to_horizon_ns":distribution(self.last_fill),
                "eligible_volume_including_all_selected_prints":rational(self.eligible_volume),
                "observed_maker_fill_volume":rational(self.observed_volume)}


def coverage(inputs, report, market, orders):
    """Called inside the source closure's pinned lifetime after reconciliation."""
    start,end,snapshots,trades = closure.market_index(market,inputs)
    _,_,holdout_ids = base.input_shape(inputs)
    holdout = set(holdout_ids)
    order_rows = {row["order_id"]:row for row in orders["orders"]}
    snap_times = [row[0] for row in snapshots]
    trade_times = [row[0] for row in trades]
    groups = {name:Cohort() for name in ("training","holdout")}
    used = set()
    covered = 0
    outside = Counter()
    cursor = 0
    previous = start
    gaps = []
    for ordinal,row in enumerate(inputs["observations"]):
        accepted,horizon = (base.timestamp(row[key]) for key in ("accepted_at","observed_until"))
        i = bisect_right(snap_times,accepted)-1
        require(i >= 0 and i not in used,"selected snapshot accounting mismatch")
        used.add(i)
        lo,hi = bisect_right(trade_times,accepted),bisect_right(trade_times,horizon)
        require(cursor <= lo <= hi,"overlapping print windows")
        outside["before_first_window" if ordinal == 0 else "between_windows"] += lo-cursor
        gaps.append(ns(previous,accepted))
        previous,cursor = horizon,hi
        covered += ns(accepted,horizon)
        group = groups["holdout" if row["order_id"] in holdout else "training"]
        group.add(row,snapshots[i],trades[lo:hi],order_rows[row["order_id"]],
                  inputs["max_snapshot_age_ms"]*10**6)
    outside["after_last_window"] = len(trades)-cursor
    gaps.append(ns(previous,end))
    total = ns(start,end)
    require(covered + sum(gaps) == total,"receipt duration accounting mismatch")
    result = {name:group.report() for name,group in groups.items()}
    require(sum(row["trade_rows"] for row in result.values())+sum(outside.values())
            == len(trades),"receipt print accounting mismatch")
    return {"cohorts":result,"receipt_window_ns":total,
            "sample_window_duration_ns":covered,
            "outside_sample_window_duration_ns":sum(gaps),
            "outside_sample_gaps_ns":distribution(gaps),
            "sample_duration_fraction_of_receipt":rational(Fraction(covered,total)),
            "retained_trade_rows_outside_windows":{key:outside[key] for key in
                ("before_first_window","between_windows","after_last_window")},
            "unselected_snapshot_rows":len(snapshots)-len(used),
            "snapshot_interval_ns":distribution([ns(a,b) for a,b in zip(snap_times,snap_times[1:])]),
            "retained_print_interval_ns":distribution([ns(a,b) for a,b in zip(trade_times,trade_times[1:])]),
            "outside_window_prints_are_missing_data":False,
            "recorded_print_gaps_prove_feed_loss":False,
            "snapshot_sequence_continuity_verified":False,
            "fill_latency_measures_exchange_execution_latency":False,
            "market_completeness_verified":False}


def review(root, expected):
    result = closure.review(root, expected, diagnostics=coverage)
    return {**result,"kind":"queue_calibration_source_coverage_review"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--sha256",required=True)
    args = parser.parse_args(argv)
    try:
        result = review(args.root,args.sha256)
    except (OSError,ValueError,TypeError,KeyError,ArithmeticError,RecursionError,
            evidence.AcquisitionError):
        print("Queue calibration source coverage review refused",file=sys.stderr)
        return 1
    print(json.dumps(result,sort_keys=True,indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
