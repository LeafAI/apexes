#!/usr/bin/env python3
"""Exact retained Spot fill comparison, with no network or database authority.

The local trade projection, original window report, selection and venue
capture manifest must be independently pinned. This does not attest the
account mapping, venue source or capture completeness.
"""
import argparse
from contextlib import ExitStack
from pathlib import Path
import re
import sys
import uuid

import attest_execution_export as attestation
import canary_audit as audit
import review_spot_trade_aggregates as aggregate

require = audit.require
fields = attestation.exact_fields
MAX_EVIDENCE = 64 * 1024 * 1024
MAX_LOCAL_TRADES = 50000
SCOPE = "recorded_oms_trade_evidence_in_connected_schema_window"
TRADE_FIELDS = frozenset(("fill_id", "order_id", "exchange_trade_id",
                         "exchange_order_id", "instrument", "price",
                         "quantity", "fee", "fee_currency", "filled_at"))


def identity(value):
    require(type(value) is str and len(value) == 36
            and str(uuid.UUID(value)) == value, "invalid local UUID")
    return value


def exchange_id(value):
    require(type(value) is str and re.fullmatch(r"0|[1-9][0-9]{0,18}", value),
            "invalid Spot exchange identity")
    aggregate.integer(int(value))
    return value


def timestamp_ms(value):
    seconds, nanos = attestation.timestamp(value)
    require(nanos % 1000000 == 0, "retained timestamp is not millisecond exact")
    return aggregate.integer(seconds * 1000 + nanos // 1000000)


def fee_asset(value, amount):
    if value is None:
        require(amount == 0, "nonzero fee requires native asset")
        return None
    asset = aggregate.asset(value)
    # Zero has no economic asset. Preserve the convention explicitly in
    # the receipt; do not invent a currency for a missing zero fee asset.
    return asset if amount else None


def local_rows(evidence_raw, report_raw, selected, statement, *, product="Spot"):
    require(product in ("Spot", "Perpetual"), "unsupported selected trade product")
    evidence = audit.parse(evidence_raw, MAX_EVIDENCE)
    fields(evidence, ("schema_version", "scope", "report", "trades"))
    require(type(evidence["schema_version"]) is int
            and evidence["schema_version"] == 1 and evidence["scope"] == SCOPE,
            "unsupported local evidence envelope")
    original = audit.parse(report_raw, attestation.MAX_REPORT)
    # Canonical typed comparison avoids Python bool == int equivalence.
    require(audit.canonical(evidence["report"]) == audit.canonical(original),
            "embedded report differs from independently selected report")
    report = original["report"]["value"]
    symbols = {capture["symbol"] for capture in selected["captures"]}
    expected_qty, expected_fees = aggregate.oms_amounts(report_raw, symbols, product=product)
    first, last = aggregate.window_ms(statement["window"])
    rows = attestation.rows(evidence["trades"])
    require(len(rows) <= MAX_LOCAL_TRADES, "local trade evidence exceeds capacity")
    retained = {}
    quantities, fees = {}, {}
    fill_ids = []
    order_ids = set()
    local_to_remote, remote_to_local = {}, {}
    for row in rows:
        fields(row, TRADE_FIELDS)
        fill_id = identity(row["fill_id"])
        order_id = identity(row["order_id"])
        fill_ids.append(fill_id)
        order_ids.add(order_id)
        instrument = row["instrument"]
        fields(instrument, ("venue", "asset_class", "symbol", "side"))
        symbol = aggregate.asset(instrument["symbol"])
        side = instrument["side"]
        require(instrument["venue"] == "Binance" and instrument["asset_class"] == product
                and symbol in symbols and side in ("Buy", "Sell"),
                "local trade outside selected product scope")
        trade_id = exchange_id(row["exchange_trade_id"])
        exchange_order = exchange_id(row["exchange_order_id"])
        key = (symbol, trade_id)
        require(key not in retained, "duplicate local exchange trade identity")
        remote_order = (symbol, exchange_order, side)
        require(local_to_remote.setdefault(order_id, remote_order) == remote_order,
                "one local order maps to inconsistent exchange orders")
        require(remote_to_local.setdefault((symbol, exchange_order), order_id) == order_id,
                "one exchange order maps to multiple local orders")
        instant = timestamp_ms(row["filled_at"])
        require(first <= instant < last, "local trade outside window")
        price = aggregate.quantity(row["price"], positive=True)
        quantity = aggregate.quantity(row["quantity"], positive=True)
        fee = aggregate.quantity(row["fee"])
        asset = fee_asset(row["fee_currency"], fee)
        retained[key] = {
            "fill_id": fill_id, "order_id": order_id,
            "exchange_order_id": exchange_order, "side": side,
            "price": price, "quantity": quantity, "fee": fee,
            "fee_asset": asset, "time_ms": instant,
        }
        aggregate.add_quantity(quantities, (symbol, side), 1, quantity)
        if fee:
            aggregate.add_fee(fees, asset, fee)
    require(fill_ids == sorted(set(fill_ids)) and fill_ids == report["fill_ids"],
            "local fill identities differ from exact sorted report projection")
    expected_orders = attestation.rows(report["filled_order_ids"])
    require(sorted(order_ids) == expected_orders, "local order identities differ from report")
    require(quantities == expected_qty and fees == expected_fees,
            "local trade amounts differ from retained aggregate report")
    return retained


def venue_rows(selected, capture_loader, *, include_quote=False):
    retained = {}
    captures = []
    budget = aggregate.CaptureBudget()
    for capture in aggregate.ordered_captures(selected):
        symbol = capture["symbol"]
        raw = capture_loader(aggregate.capture_key(selected, capture), capture["response_sha256"])
        require(attestation.sha(raw) == capture["response_sha256"],
                "venue response digest mismatch")
        # Reuse the strict aggregate wire/query validation. No second,
        # looser admission path is permitted for identity reconciliation.
        count = budget.admit(raw, capture, {}, {})
        for row in audit.parse(raw, aggregate.MAX_PAGE_BYTES):
            fee = aggregate.quantity(row["commission"])
            key = (symbol, str(row["id"]))
            require(key not in retained, "duplicate selected venue identity")
            retained[key] = {
                "exchange_order_id": str(row["orderId"]),
                "side": "Buy" if row["isBuyer"] else "Sell",
                "price": aggregate.quantity(row["price"], positive=True),
                "quantity": aggregate.quantity(row["qty"], positive=True),
                "fee": fee, "fee_asset": fee_asset(row["commissionAsset"], fee),
                "time_ms": row["time"],
            }
            if include_quote:
                # Retain the wire amount independently of the modeled product.
                retained[key]["quote_quantity"] = aggregate.quantity(row["quoteQty"], positive=True)
        captures.append(aggregate.coverage_row(selected, capture, count))
    return retained, captures


MATCH_FIELDS = ("exchange_order_id", "side", "price", "quantity", "fee", "fee_asset", "time_ms")
DECIMALS = frozenset(("price", "quantity", "fee"))


def display(key, value):
    return aggregate.decimal_text(value) if key in DECIMALS else value


def compare_rows(local, venue):
    differences = []
    matched = 0
    local_only = venue_only = changed = 0
    for symbol, trade_id in sorted(local.keys() | venue.keys(), key=lambda k: (k[0], int(k[1]))):
        key = symbol, trade_id
        left, right = local.get(key), venue.get(key)
        row = {"symbol": symbol, "exchange_trade_id": trade_id}
        if left is None:
            venue_only += 1
            differences.append({**row, "kind": "venue_only",
                                "venue_exchange_order_id": right["exchange_order_id"]})
        elif right is None:
            local_only += 1
            differences.append({**row, "kind": "oms_only", "fill_id": left["fill_id"],
                                "order_id": left["order_id"],
                                "oms_exchange_order_id": left["exchange_order_id"]})
        else:
            mismatches = [
                {"field": field, "oms": display(field, left[field]), "venue": display(field, right[field])}
                for field in MATCH_FIELDS if left[field] != right[field]
            ]
            if mismatches:
                changed += 1
                differences.append({**row, "kind": "changed_trade",
                                    "fill_id": left["fill_id"], "order_id": left["order_id"],
                                    "differences": mismatches})
            else:
                matched += 1
    return {"matched_count": matched, "oms_only_count": local_only,
            "venue_only_count": venue_only, "changed_count": changed,
            "differences": differences,
            "selected_trade_identity_match": not differences}


def compare(selection_raw, report_raw, evidence_raw, manifest_raw, capture_loader):
    statement = attestation.validate_export(selection_raw, report_raw)
    require(statement["report_kind"] == "window", "windowed export required")
    selection = attestation.selected(selection_raw)
    require(selection.get("expected_journal_sha256") == statement["journal_sha256"],
            "independently selected full journal digest required")
    selected = aggregate.manifest(manifest_raw, statement)
    local = local_rows(evidence_raw, report_raw, selected, statement)
    venue, captures = venue_rows(selected, capture_loader)
    result = compare_rows(local, venue)
    return {
        "schema_version": 1, "kind": "binance_spot_retained_trade_identity_review",
        "selection_sha256": statement["selection_sha256"],
        "report_sha256": statement["report_sha256"],
        "trade_evidence_sha256": attestation.sha(evidence_raw),
        "manifest_sha256": attestation.sha(manifest_raw),
        "database_identity_sha256": statement["database_identity_sha256"],
        "journal_sha256": statement["journal_sha256"],
        "account_scope_sha256": selected["account_scope_sha256"],
        "window": statement["window"],
        "oms_reported_exit_code": statement["reported_exit_code"],
        "captures": captures, "oms_trade_count": len(local), "venue_trade_count": len(venue),
        "zero_fee_asset_ignored": True, **result,
        "account_scope_independently_verified": False,
        "venue_source_authenticity_verified": False,
        "venue_coverage_verified": False,
        "external_exchange_reconciled": False,
        "regulatory_certification": False,
    }


def run(args):
    with ExitStack() as stack:
        def read(path, limit, pin):
            return stack.enter_context(audit.pinned_regular(path, limit, pin))[0]
        selection = read(args.selection, attestation.MAX_SELECTION, args.selection_sha256)
        report = read(args.report, attestation.MAX_REPORT, args.report_sha256)
        evidence = read(args.trade_evidence, MAX_EVIDENCE, args.trade_evidence_sha256)
        manifest = read(args.manifest, aggregate.MAX_MANIFEST_BYTES, args.manifest_sha256)

        def load(symbol, pin):
            return read(args.capture_dir / aggregate.capture_filename(symbol),
                        aggregate.MAX_PAGE_BYTES, pin)
        receipt = compare(selection, report, evidence, manifest, load)
    audit.write_exclusive(args.output, audit.canonical(receipt))
    return 0 if receipt["selected_trade_identity_match"] and receipt["oms_reported_exit_code"] == 0 else 2


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "report", "trade-evidence", "manifest"):
        parser.add_argument("--" + name, required=True, type=Path)
        parser.add_argument("--" + name + "-sha256", required=True)
    parser.add_argument("--capture-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        return run(args)
    except (OSError, ValueError, TypeError, OverflowError, RecursionError):
        print("Spot trade identity review refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
