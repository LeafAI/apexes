#!/usr/bin/env python3
"""Review independently pinned retained linear USD-M trades against native OMS evidence.

One-way declared scope only. No venue access, inferred pair, actual P&L
reconciliation, account coverage, or trading authority.
"""
import argparse
from contextlib import ExitStack
from pathlib import Path
import sys

import attest_execution_export as attest
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_spot_trade_identities as identities
import review_spot_trade_quote as turnover

require = audit.require
fields = attest.exact_fields
KIND = "binance_usdm_selected_linear_contracts"
MAX_MAPPING = 32 * 1024
MAX_RECEIPT = 64 * 1024 * 1024
TRADE_FIELDS = frozenset(("symbol", "id", "orderId", "side", "positionSide",
                         "price", "qty", "quoteQty", "commission", "commissionAsset",
                         "realizedPnl", "time", "buyer", "maker"))
OPTIONAL_TRADE_FIELDS = frozenset(("pair", "baseQty", "marginAsset"))


def validate_trade_row_fields(row):
    require(type(row) is dict and TRADE_FIELDS <= set(row)
            and set(row) <= (TRADE_FIELDS | OPTIONAL_TRADE_FIELDS),
            "unsupported report fields")
    for key in OPTIONAL_TRADE_FIELDS:
        if key in row:
            require(type(row[key]) is str, "invalid optional USD-M trade field")


def contracts(raw, selected, statement):
    value = audit.parse(raw, MAX_MAPPING)
    fields(value, ("schema_version", "kind", "account_scope_sha256",
                   "database_identity_sha256", "journal_sha256", "window", "contracts"))
    require(audit.canonical(value) == raw, "noncanonical linear contract selection")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == KIND, "unsupported linear contract selection")
    require(audit.sha(value["account_scope_sha256"]) == selected["account_scope_sha256"],
            "contract selection differs from account scope")
    for key in ("database_identity_sha256", "journal_sha256"):
        require(audit.sha(value[key]) == statement[key], "contract selection differs from journal")
    require(audit.canonical(value["window"]) == audit.canonical(statement["window"]),
            "contract selection differs from window")
    rows = value["contracts"]
    require(type(rows) is list and 1 <= len(rows) <= aggregate.MAX_SYMBOLS,
            "invalid contract count")
    result = {}
    last = None
    for row in rows:
        fields(row, ("symbol", "base_asset", "quote_asset", "multiplier", "position_mode"))
        symbol, base, quote = (aggregate.asset(row[key]) for key in
                               ("symbol", "base_asset", "quote_asset"))
        require(base != quote and quote in ("USDT", "USDC") and symbol == base + quote,
                "invalid declared linear pair")
        require(row["multiplier"] == "1" and row["position_mode"] == "one_way",
                "unsupported multiplier or position mode")
        require(last is None or symbol > last, "duplicate or unordered selected contract")
        result[symbol] = (base, quote)
        last = symbol
    require(set(result) == {capture["symbol"] for capture in selected["captures"]},
            "contract selection must cover exactly selected symbols")
    return result


def signed_amount(value):
    require(type(value) is str, "invalid signed amount")
    if value.startswith("-"):
        return -aggregate.quantity(value[1:])
    return aggregate.quantity(value)


def venue_rows(selected, load):
    retained, captures = {}, []
    total_bytes = 0
    for capture in aggregate.ordered_captures(selected):
        symbol = capture["symbol"]
        raw = load(aggregate.capture_key(selected, capture), capture["response_sha256"])
        require(attest.sha(raw) == capture["response_sha256"], "venue response digest mismatch")
        total_bytes += len(raw)
        require(total_bytes <= aggregate.MAX_CAPTURE_BYTES, "selected capture bytes exceed capacity")
        page = audit.parse(raw, aggregate.MAX_PAGE_BYTES)
        require(type(page) is list and len(page) < aggregate.PAGE_LIMIT,
                "invalid or saturated USD-M response")
        require(len(retained) + len(page) <= aggregate.MAX_RETAINED_TRADES,
                "selected trade count exceeds capacity")
        for row in page:
            validate_trade_row_fields(row)
            require(row["symbol"] == symbol, "unexpected USD-M symbol")
            key = (symbol, str(aggregate.integer(row["id"])))
            require(key not in retained, "duplicate USD-M trade identity")
            side = row["side"]
            require(side in ("BUY", "SELL") and row["positionSide"] == "BOTH"
                    and type(row["buyer"]) is bool and row["buyer"] == (side == "BUY")
                    and type(row["maker"]) is bool, "unsupported side or position mode")
            instant = aggregate.integer(row["time"])
            require(capture["start_time_ms"] <= instant <= capture["end_time_ms_inclusive"],
                    "USD-M trade outside selected window")
            fee = aggregate.quantity(row["commission"])
            fee_asset = aggregate.asset(row["commissionAsset"])
            retained[key] = {
                "exchange_order_id": str(aggregate.integer(row["orderId"])),
                "side": "Buy" if side == "BUY" else "Sell",
                "price": aggregate.quantity(row["price"], positive=True),
                "quantity": aggregate.quantity(row["qty"], positive=True),
                "quote_quantity": aggregate.quantity(row["quoteQty"], positive=True),
                "fee": fee, "fee_asset": identities.fee_asset(fee_asset, fee),
                "time_ms": instant,
                "realized_pnl": signed_amount(row["realizedPnl"]),
                "maker": row["maker"],
            }
        captures.append(aggregate.coverage_row(selected, capture, len(page)))
    return retained, captures


def retained_pnl(venue, pairs):
    """Only venue-reported P&L; keep gains/losses as well as signed net."""
    by_pair, by_asset = {}, {}
    rows = []
    for (symbol, trade_id), row in sorted(venue.items(), key=lambda item: (item[0][0], int(item[0][1]))):
        base, quote = pairs[symbol]
        pnl = row["realized_pnl"]
        rows.append({"symbol": symbol, "exchange_trade_id": trade_id,
                     "quote_asset": quote, "realized_pnl": aggregate.decimal_text(pnl),
                     "maker": row["maker"]})
        for totals, key in ((by_pair, (symbol, base, quote)), (by_asset, (quote,))):
            values = totals.setdefault(key, [0, 0, 0, 0, 0, 0])
            values[0] += 1
            values[1] += pnl > 0
            values[2] += pnl < 0
            values[3] += pnl == 0
            values[4] += max(pnl, 0)
            values[5] += max(-pnl, 0)

    def amounts(v):
        count, gains, losses, zeros, gain_amount, loss_amount = v
        return {"trade_count": count, "gain_count": gains, "loss_count": losses,
                "zero_count": zeros, "gross_positive": aggregate.decimal_text(gain_amount),
                "gross_loss_magnitude": aggregate.decimal_text(loss_amount),
                "signed_net": aggregate.decimal_text(gain_amount - loss_amount)}

    return (rows, [{"symbol": symbol, "base_asset": base, "quote_asset": quote, **amounts(v)}
                   for (symbol, base, quote), v in sorted(by_pair.items())],
            [{"quote_asset": quote, **amounts(v)} for (quote,), v in sorted(by_asset.items())])


def fees(local, venue):
    left, right = {}, {}
    for rows, totals in ((local, left), (venue, right)):
        for row in rows.values():
            aggregate.add_fee(totals, row["fee_asset"], row["fee"])
    return [{"asset": asset, "oms_fee": aggregate.decimal_text(left.get(asset, 0)),
             "venue_fee": aggregate.decimal_text(right.get(asset, 0)),
             "matched": left.get(asset, 0) == right.get(asset, 0)}
            for asset in sorted(left.keys() | right.keys())]


def compare(selection_raw, report_raw, evidence_raw, manifest_raw, contracts_raw, load):
    statement = attest.validate_export(selection_raw, report_raw)
    require(statement["report_kind"] == "window", "windowed export required")
    require(attest.selected(selection_raw).get("expected_journal_sha256") == statement["journal_sha256"],
            "independently selected full journal digest required")
    selected = aggregate.manifest(manifest_raw, statement, product="Perpetual")
    pairs = contracts(contracts_raw, selected, statement)
    local = identities.local_rows(evidence_raw, report_raw, selected, statement, product="Perpetual")
    venue, captures = venue_rows(selected, load)
    identity = identities.compare_rows(local, venue)
    by_pair, by_asset = turnover.total_rows(local, venue, pairs)
    trades = turnover.trade_rows(local, venue, pairs)
    pnl_rows, pnl_by_pair, pnl_by_asset = retained_pnl(venue, pairs)
    result = {
        "schema_version": 1, "kind": "binance_usdm_retained_trade_review",
        **{key: statement[key] for key in ("selection_sha256", "report_sha256",
                                            "database_identity_sha256", "journal_sha256", "window")},
        "trade_evidence_sha256": attest.sha(evidence_raw),
        "manifest_sha256": attest.sha(manifest_raw),
        "contracts_sha256": attest.sha(contracts_raw),
        "account_scope_sha256": selected["account_scope_sha256"],
        "oms_reported_exit_code": statement["reported_exit_code"],
        "captures": captures,
        "selected_contracts": [{"symbol": symbol, "base_asset": base, "quote_asset": quote,
                                "multiplier": "1", "position_mode": "one_way"}
                               for symbol, (base, quote) in pairs.items()],
        "oms_trade_count": len(local), "venue_trade_count": len(venue),
        "identity_review": identity,
        "gross_quote_by_pair_side": by_pair, "gross_quote_by_asset_side": by_asset,
        "native_fees": fees(local, venue), **trades,
        "venue_reported_realized_pnl_rows": pnl_rows,
        "venue_reported_realized_pnl_by_pair": pnl_by_pair,
        "venue_reported_realized_pnl_by_asset": pnl_by_asset,
        "zero_fee_asset_ignored": True,
        "contract_scope_independently_authenticated": False,
        "account_scope_independently_verified": False,
        "venue_source_authenticity_verified": False,
        "venue_coverage_verified": False,
        "actual_oms_quote_debit_verified": False,
        "realized_pnl_reconciled": False,
        "fee_netting_applied": False,
        "fx_conversion_applied": False,
        "funding_reconciled": False,
        "external_exchange_reconciled": False,
        "regulatory_certification": False,
        "trading_authorization": False,
    }
    require(len(audit.canonical(result)) <= MAX_RECEIPT, "USD-M review exceeds output bound")
    return result


def run(args):
    with ExitStack() as stack:
        def read(path, limit, pin):
            return stack.enter_context(audit.pinned_regular(path, limit, pin))[0]
        selection = read(args.selection, attest.MAX_SELECTION, args.selection_sha256)
        report = read(args.report, attest.MAX_REPORT, args.report_sha256)
        evidence = read(args.trade_evidence, identities.MAX_EVIDENCE, args.trade_evidence_sha256)
        manifest = read(args.manifest, aggregate.MAX_MANIFEST_BYTES, args.manifest_sha256)
        selected = read(args.contracts, MAX_MAPPING, args.contracts_sha256)

        def load(key, pin):
            return read(args.capture_dir / aggregate.capture_filename(key), aggregate.MAX_PAGE_BYTES, pin)

        receipt = compare(selection, report, evidence, manifest, selected, load)
    audit.write_exclusive(args.output, audit.canonical(receipt))
    return 0 if (receipt["selected_trade_quote_match"]
                 and receipt["identity_review"]["selected_trade_identity_match"]
                 and receipt["oms_reported_exit_code"] == 0) else 2


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "report", "trade-evidence", "manifest", "contracts"):
        parser.add_argument("--" + name, required=True, type=Path)
        parser.add_argument("--" + name + "-sha256", required=True)
    parser.add_argument("--capture-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        return run(args)
    except (OSError, ValueError, TypeError, OverflowError, RecursionError):
        print("USD-M retained trade review refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
