#!/usr/bin/env python3
"""Compare retained Binance Spot myTrades responses to a windowed OMS export.

This checks aggregates, not per-trade identity, account attestation or venue
coverage. No credentials, network requests or database writes are used.
"""
import argparse
from contextlib import ExitStack
from pathlib import Path
import re
import sys
import uuid

import attest_execution_export as attestation
import canary_audit as audit

MAX_SYMBOLS = 64
PAGE_LIMIT = 1000
MAX_PAGE_BYTES = 2 * 1024 * 1024
MAX_MANIFEST_BYTES = 32768
DAY_MS = 86400000
# Exact fixed-point units, independent of Python decimal context.
SCALE = 10**28
MAX_COEFFICIENT = 2**96 - 1
require = audit.require
fields = attestation.exact_fields


def asset(value):
    require(type(value) is str and re.fullmatch(r"[A-Z0-9]{1,32}", value),
            "invalid asset or symbol")
    return value


def integer(value, minimum=0, maximum=2**63 - 1):
    require(type(value) is int and minimum <= value <= maximum,
            "invalid integer")
    return value


def quantity(value, positive=False):
    require(type(value) is str and len(value) <= 58 and
            re.fullmatch(r"(?:0|[1-9][0-9]*)(?:[.][0-9]{1,28})?", value),
            "invalid exact decimal")
    whole, _, fraction = value.partition(".")
    coefficient = int(whole + fraction)
    require(coefficient <= MAX_COEFFICIENT, "decimal coefficient exceeds producer range")
    units = coefficient * 10**(28 - len(fraction))
    require(not positive or units > 0, "nonpositive trade quantity or price")
    return units


def decimal_text(units):
    sign = "-" if units < 0 else ""
    whole, fraction = divmod(abs(units), SCALE)
    return sign + str(whole) + (("." + f"{fraction:028d}".rstrip("0")) if fraction else "")


def window_ms(window):
    start, end = attestation.interval(window)
    require(start[1] % 1000000 == 0 and end[1] % 1000000 == 0,
            "window requires exact millisecond boundaries")
    first = start[0]*1000 + start[1]//1000000
    last = end[0]*1000 + end[1]//1000000
    require(0 <= first < last <= 2**63 - 1 and last - first <= DAY_MS,
            "window outside supported Spot query range")
    return first, last


def manifest(raw, statement):
    value = audit.parse(raw, MAX_MANIFEST_BYTES)
    fields(value, ("schema_version", "kind", "account_scope_sha256",
                   "database_identity_sha256", "journal_sha256",
                   "report_sha256", "selection_sha256", "window", "captures"))
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == "binance_spot_mytrades_selection",
            "unsupported capture selection")
    audit.sha(value["account_scope_sha256"])
    for key in ("database_identity_sha256", "journal_sha256", "report_sha256", "selection_sha256"):
        require(audit.sha(value[key]) == statement[key], "capture selection differs from OMS export")
    first, last = window_ms(value["window"])
    require(statement["report_kind"] == "window" and
            (first, last) == window_ms(statement["window"]), "window mismatch")
    captures = value["captures"]
    require(type(captures) is list and 1 <= len(captures) <= MAX_SYMBOLS,
            "invalid selected symbol count")
    symbols = set()
    for capture in captures:
        fields(capture, ("symbol", "endpoint", "start_time_ms",
                         "end_time_ms_inclusive", "limit", "response_sha256"))
        symbol = asset(capture["symbol"])
        require(symbol not in symbols, "duplicate selected symbol")
        symbols.add(symbol)
        require(capture["endpoint"] == "/api/v3/myTrades" and
                integer(capture["start_time_ms"]) == first and
                integer(capture["end_time_ms_inclusive"]) == last - 1 and
                integer(capture["limit"]) == PAGE_LIMIT,
                "capture query differs from exact half-open selection")
        audit.sha(capture["response_sha256"])
    return value


TRADE_FIELDS = frozenset(("symbol", "id", "orderId", "orderListId", "price", "qty",
                         "quoteQty", "commission", "commissionAsset", "time",
                         "isBuyer", "isMaker", "isBestMatch"))


def add_quantity(totals, key, count, units):
    prior_count, prior_units = totals.get(key, (0, 0))
    totals[key] = (prior_count + count, prior_units + units)


def add_fee(totals, key, units):
    if units:
        totals[key] = totals.get(key, 0) + units


def venue_page(raw, capture, quantities, fees):
    page = audit.parse(raw, MAX_PAGE_BYTES)
    require(type(page) is list and len(page) < PAGE_LIMIT,
            "invalid or saturated venue page; select a smaller window")
    seen = set()
    for trade in page:
        fields(trade, TRADE_FIELDS)
        require(trade["symbol"] == capture["symbol"], "unexpected venue symbol")
        trade_id = integer(trade["id"])
        require(trade_id not in seen, "duplicate venue trade ID within symbol")
        seen.add(trade_id)
        integer(trade["orderId"])
        integer(trade["orderListId"], -1)
        instant = integer(trade["time"])
        require(capture["start_time_ms"] <= instant <= capture["end_time_ms_inclusive"],
                "venue trade outside selected window")
        require(all(type(trade[key]) is bool for key in ("isBuyer", "isMaker", "isBestMatch")),
                "invalid venue trade flags")
        quantity(trade["price"], positive=True)
        quantity(trade["quoteQty"], positive=True)
        units = quantity(trade["qty"], positive=True)
        fee = quantity(trade["commission"])
        fee_asset = asset(trade["commissionAsset"])
        side = "Buy" if trade["isBuyer"] else "Sell"
        add_quantity(quantities, (capture["symbol"], side), 1, units)
        add_fee(fees, fee_asset, fee)
    return len(page)


def oms_amounts(raw, symbols):
    report = audit.parse(raw, attestation.MAX_REPORT)["report"]["value"]
    amounts = report["amounts"]
    require(amounts is not None, "OMS amounts unavailable")
    fields(amounts, ("quantities", "fees_by_asset"))
    rows = attestation.rows(amounts["quantities"])
    require(len(rows) <= 2*len(symbols), "unexpected OMS instrument scope")
    quantities = {}
    for entry in rows:
        fields(entry, ("instrument", "fill_count", "quantity"))
        instrument = entry["instrument"]
        fields(instrument, ("venue", "asset_class", "symbol", "side"))
        symbol = asset(instrument["symbol"])
        side = instrument["side"]
        require(instrument["venue"] == "Binance" and instrument["asset_class"] == "Spot"
                and symbol in symbols and side in ("Buy", "Sell"),
                "OMS amounts include an unselected or non-Spot instrument")
        key = (symbol, side)
        require(key not in quantities, "duplicate OMS instrument/side")
        quantities[key] = (integer(entry["fill_count"], 1), quantity(entry["quantity"], positive=True))
    fill_ids = attestation.rows(report["fill_ids"])
    require(len(fill_ids) == sum(value[0] for value in quantities.values()), "OMS fill count mismatch")
    require(len(fill_ids) == len(set(fill_ids)) and all(
        type(value) is str and str(uuid.UUID(value)) == value for value in fill_ids
    ), "invalid or duplicate OMS fill identity")
    require(type(amounts["fees_by_asset"]) is dict and len(amounts["fees_by_asset"]) <= MAX_SYMBOLS*2,
            "invalid OMS native fees")
    fees = {}
    for key, value in amounts["fees_by_asset"].items():
        add_fee(fees, asset(key), quantity(value))
    return quantities, fees


def compare(selection_raw, report_raw, manifest_raw, capture_loader):
    statement = attestation.validate_export(selection_raw, report_raw)
    require(statement["report_kind"] == "window", "windowed export required")
    selected = manifest(manifest_raw, statement)
    symbols = {item["symbol"] for item in selected["captures"]}
    local_qty, local_fees = oms_amounts(report_raw, symbols)
    venue_qty, venue_fees = {}, {}
    coverage = []
    for capture in sorted(selected["captures"], key=lambda item: item["symbol"]):
        raw = capture_loader(capture["symbol"], capture["response_sha256"])
        require(attestation.sha(raw) == capture["response_sha256"], "venue response digest mismatch")
        count = venue_page(raw, capture, venue_qty, venue_fees)
        coverage.append({"symbol": capture["symbol"], "response_sha256": capture["response_sha256"],
                         "retained_rows": count})
    quantities = []
    for symbol, side in sorted(local_qty.keys() | venue_qty.keys()):
        local_count, local_units = local_qty.get((symbol, side), (0, 0))
        venue_count, venue_units = venue_qty.get((symbol, side), (0, 0))
        quantities.append({"symbol": symbol, "side": side,
                           "oms_fill_count": local_count, "venue_trade_count": venue_count,
                           "oms_quantity": decimal_text(local_units), "venue_quantity": decimal_text(venue_units),
                           "quantity_delta_oms_minus_venue": decimal_text(local_units - venue_units),
                           "matched": (local_count, local_units) == (venue_count, venue_units)})
    fees = []
    for key in sorted(local_fees.keys() | venue_fees.keys()):
        local, venue = local_fees.get(key, 0), venue_fees.get(key, 0)
        fees.append({"asset": key, "oms_fee": decimal_text(local), "venue_fee": decimal_text(venue),
                     "fee_delta_oms_minus_venue": decimal_text(local - venue), "matched": local == venue})
    matched = all(row["matched"] for row in quantities + fees)
    return {
        "schema_version": 1, "kind": "binance_spot_retained_trade_aggregate_review",
        "manifest_sha256": attestation.sha(manifest_raw),
        "account_scope_sha256": selected["account_scope_sha256"],
        "database_identity_sha256": statement["database_identity_sha256"],
        "journal_sha256": statement["journal_sha256"],
        "report_sha256": statement["report_sha256"],
        "selection_sha256": statement["selection_sha256"],
        "window": statement["window"],
        "oms_reported_exit_code": statement["reported_exit_code"],
        "captures": coverage, "quantities": quantities, "native_fees": fees,
        "aggregate_match": matched,
        "per_trade_identity_reconciled": False,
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
        selection_raw = read(args.selection, attestation.MAX_SELECTION, args.selection_sha256)
        report_raw = read(args.report, attestation.MAX_REPORT, args.report_sha256)
        manifest_raw = read(args.manifest, MAX_MANIFEST_BYTES, args.manifest_sha256)

        def load(symbol, pin):
            return read(args.capture_dir / (asset(symbol) + ".json"), MAX_PAGE_BYTES, pin)
        receipt = compare(selection_raw, report_raw, manifest_raw, load)
    audit.write_exclusive(args.output, audit.canonical(receipt))
    return 0 if receipt["aggregate_match"] and receipt["oms_reported_exit_code"] == 0 else 2


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "report", "manifest"):
        parser.add_argument("--" + name, required=True, type=Path)
        parser.add_argument("--" + name + "-sha256", required=True)
    parser.add_argument("--capture-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        return run(args)
    except (OSError, ValueError, TypeError, OverflowError, RecursionError):
        print("Spot aggregate review refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
