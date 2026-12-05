#!/usr/bin/env python3
"""Bind selected queue calibration samples to separate normalized source receipts."""
import argparse
from bisect import bisect_right
from fractions import Fraction
import json
from pathlib import Path
import sys

import acquire_depth_evidence as evidence
from depth_evidence_pinning import pinned_directory
import qualify_queue_calibration as base
import review_queue_calibration_numeric as numeric

require = numeric.require
MAX_MARKET_BYTES = 64*1024*1024
MAX_ORDER_BYTES = 32*1024*1024
MAX_SOURCE_MARKER = 4096
MAX_ROWS = numeric.MAX_MARKET_ROWS
FIELDS = {"schema_version", "kind", "calibration_sha256", "market_sha256", "orders_sha256"}


def schema(value, fields, kind):
    numeric.object_fields(value, fields | {"schema_version", "kind"})
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == kind, "unsupported source receipt schema")


def identity(value, inputs, source):
    numeric.market_identity(value, inputs)
    require(value["source"] == inputs[source], "receipt source mismatch")


def snapshot(value, inputs, budget):
    numeric.object_fields(value, numeric.SNAP_FIELDS, ("sequence", "source_range"))
    numeric.market_identity(value, inputs)
    require(value["is_snapshot"] is True and value.get("source_range") is None,
            "expected normalized full snapshot")
    seq = value.get("sequence")
    require(seq is None or (type(seq) is int and 0 <= seq < 2**64), "invalid snapshot sequence")
    bids = numeric.levels(value["bids"], True, budget)
    asks = numeric.levels(value["asks"], False, budget)
    require(bids[0][0] < asks[0][0], "crossed source snapshot")
    return (base.timestamp(value["timestamp"]), seq, bids, asks)


def trade(value, inputs):
    numeric.object_fields(value, numeric.TRADE_FIELDS)
    numeric.market_identity(value, inputs)
    require(base.bounded_string(value["trade_id"]) and value["side"] in ("Buy", "Sell"),
            "invalid source trade")
    return (base.timestamp(value["timestamp"]), value["trade_id"], value["side"],
            numeric.positive(value["price"]), numeric.positive(value["quantity"]))


def market_index(value, inputs):
    schema(value, {"source", "venue", "symbol", "start", "end_inclusive",
                   "snapshots", "trades"}, "queue_normalized_market_receipt")
    identity(value, inputs, "market_source")
    start, end = base.timestamp(value["start"]), base.timestamp(value["end_inclusive"])
    require(start < end, "invalid market receipt window")
    budget = numeric.MarketBudget()
    budget.add(value["snapshots"])
    budget.add(value["trades"])
    snapshots = [snapshot(row, inputs, budget) for row in value["snapshots"]]
    trades = [trade(row, inputs) for row in value["trades"]]
    require(all(start <= row[0] <= end for row in snapshots+trades), "market row outside receipt window")
    require(all(a[0] < b[0] for a,b in zip(snapshots,snapshots[1:])),
            "ambiguous or unordered source snapshots")
    require(all(a[0] <= b[0] for a,b in zip(trades,trades[1:])),
            "unordered source trades")
    require(len({row[1] for row in trades}) == len(trades), "duplicate source trade ID")
    return start,end,snapshots,trades


def order_index(value, inputs):
    schema(value, {"source", "venue", "symbol", "orders"}, "queue_normalized_order_receipt")
    identity(value, inputs, "order_fill_source")
    orders = value["orders"]
    require(type(orders) is list and len(orders) == len(inputs["observations"]),
            "order receipt count mismatch")
    indexed = {}
    fill_ids = set()
    total = 0
    for row in orders:
        numeric.object_fields(row, {"order_id","accepted_at","observed_until","side",
                                    "limit_price","quantity","state_at_horizon","fills"})
        key = row["order_id"]
        require(base.bounded_string(key) and key not in indexed, "duplicate or invalid order receipt")
        start, end = base.timestamp(row["accepted_at"]), base.timestamp(row["observed_until"])
        require(start < end and row["side"] in ("Buy","Sell"), "invalid order receipt scope")
        quantity, limit = numeric.positive(row["quantity"]), numeric.positive(row["limit_price"])
        fills = row["fills"]
        require(type(fills) is list, "invalid fill rows")
        total += len(fills)
        require(total <= MAX_ROWS, "fill row budget exceeded")
        filled = Fraction(0)
        previous = start
        for fill in fills:
            numeric.object_fields(fill, {"fill_id","timestamp","price","quantity","liquidity"})
            ident = fill["fill_id"]
            require(base.bounded_string(ident) and ident not in fill_ids, "duplicate or invalid fill ID")
            fill_ids.add(ident)
            at = base.timestamp(fill["timestamp"])
            require(start < at <= end and previous <= at, "noncausal fill receipt")
            previous = at
            require(fill["liquidity"] == "maker" and numeric.positive(fill["price"]) == limit,
                    "nonmaker or different-price fill receipt")
            filled = numeric.representable(filled+numeric.positive(fill["quantity"]))
            require(filled <= quantity, "fill exceeds accepted quantity")
        require(row["state_at_horizon"] == ("filled" if filled == quantity else "resting"),
                "incompatible receipt horizon state")
        indexed[key] = (start,end,row["side"],limit,quantity,filled,len(fills))
    return indexed,total


def reconcile(inputs, report, market, orders):
    grid = numeric.review_details(inputs, report)
    start,end,snapshots,trades = market_index(market, inputs)
    order_rows,fill_count = order_index(orders, inputs)
    snapshot_times = [row[0] for row in snapshots]
    trade_times = [row[0] for row in trades]
    budget = numeric.MarketBudget()
    holdout = {sample.order_id for sample in grid.holdout}
    counts = {name: {"samples":0,"trade_rows":0,"maker_fill_rows":0,
                     "zero_fill_samples":0,"full_fill_samples":0}
              for name in ("training","holdout")}
    used_snapshots = set()
    used_trades = 0
    for row in inputs["observations"]:
        accepted, horizon = base.timestamp(row["accepted_at"]), base.timestamp(row["observed_until"])
        require(start <= accepted < horizon <= end, "sample outside selected market receipt")
        index = bisect_right(snapshot_times, accepted)-1
        require(index >= 0, "no causal selected snapshot")
        require(snapshot(row["snapshot"], inputs, budget) == snapshots[index],
                "calibration snapshot differs from latest selected full snapshot")
        require(index not in used_snapshots, "snapshot reused across samples")
        used_snapshots.add(index)
        lo,hi = bisect_right(trade_times,accepted),bisect_right(trade_times,horizon)
        # Retained order at equal timestamps is significant. Ineligible
        # prints must be included too, not just the eligible volume.
        actual = [trade(item,inputs) for item in row["trades"]]
        require(actual == trades[lo:hi], "calibration trade window differs from selected receipt")
        used_trades += hi-lo
        expected = (accepted,horizon,row["side"],numeric.exact(row["limit_price"]),
                    numeric.exact(row["quantity"]),numeric.exact(row["observed_filled"]))
        receipt = order_rows.pop(row["order_id"],None)
        require(receipt is not None and receipt[:6] == expected, "calibration maker label differs from receipt")
        out = counts["holdout" if row["order_id"] in holdout else "training"]
        out["samples"] += 1
        out["trade_rows"] += hi-lo
        out["maker_fill_rows"] += receipt[6]
        out["zero_fill_samples"] += int(receipt[5] == 0)
        out["full_fill_samples"] += int(receipt[5] == receipt[4])
    require(not order_rows and used_trades <= len(trades)
            and sum(v["maker_fill_rows"] for v in counts.values()) == fill_count,
            "source receipt accounting mismatch")
    return {"sample_counts":counts,"market_snapshot_rows":len(snapshots),
            "selected_snapshot_rows":len(used_snapshots),
            "market_trade_rows":len(trades),"selected_trade_rows":used_trades,
            "trade_rows_outside_sample_windows":len(trades)-used_trades,
            "maker_fill_rows":fill_count}


def review(root, expected, *, diagnostics=None):
    require(base.valid_digest(expected), "invalid selected source digest")
    # All six leaves remain pinned until all arithmetic and source
    # reconciliation succeeds, including final exact-byte rechecks.
    with pinned_directory(root) as directory:
        for name in ("source-selection.json","selection.json","input.json","report.json",
                     "market.json","orders.json"):
            directory.pin(name)
        marker = evidence.parse_json(directory.read("source-selection.json",MAX_SOURCE_MARKER,expected))
        numeric.object_fields(marker,FIELDS)
        require(type(marker["schema_version"]) is int and marker["schema_version"] == 1
                and marker["kind"] == "queue_calibration_source_selection", "invalid source selection")
        require(all(base.valid_digest(marker[k]) for k in
                    ("calibration_sha256","market_sha256","orders_sha256")), "invalid source digest")
        selected = directory.read("selection.json",base.MAX_SELECTION,marker["calibration_sha256"])
        selection = evidence.parse_json(selected)
        numeric.object_fields(selection,base.SELECTION_FIELDS)
        raw = directory.read("input.json",base.MAX_INPUT,selection["input_sha256"])
        report = directory.read("report.json",base.MAX_REPORT,selection["report_sha256"])
        require(base.selection_bytes(base.selection_for(raw,report,selection["binary_sha256"])) == selected,
                "calibration selection contract mismatch")
        market = directory.read("market.json",MAX_MARKET_BYTES,marker["market_sha256"])
        orders = directory.read("orders.json",MAX_ORDER_BYTES,marker["orders_sha256"])
        result = reconcile(evidence.parse_json(raw),evidence.parse_json(report),
                           evidence.parse_json(market),evidence.parse_json(orders))
        if diagnostics is not None:
            result["coverage_diagnostics"] = diagnostics(
                evidence.parse_json(raw), evidence.parse_json(report),
                evidence.parse_json(market), evidence.parse_json(orders))
    return {"schema_version":1,"kind":"queue_calibration_source_closure_review",
            "source_selection_sha256":expected,"calibration_selection_sha256":marker["calibration_sha256"],
            "market_sha256":marker["market_sha256"],"orders_sha256":marker["orders_sha256"],
            **result,"selected_bytes_verified":True,"normalized_receipts_reconciled":True,
            "independent_provenance_verified":False,"market_completeness_verified":False,
            "continuous_order_lifecycle_verified":False,"queue_position_verified":False,
            "empirical_calibration_qualified":False,"deployment_authorized":False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--sha256",required=True)
    args = parser.parse_args(argv)
    try:
        result = review(args.root,args.sha256)
    except (OSError,ValueError,TypeError,KeyError,ArithmeticError,RecursionError,evidence.AcquisitionError):
        print("Queue calibration source closure review refused",file=sys.stderr)
        return 1
    print(json.dumps(result,sort_keys=True,indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
