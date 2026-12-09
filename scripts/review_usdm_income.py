#!/usr/bin/env python3
"""Compare retained account-wide USD-M income records to selected trade evidence.

All sources are explicitly pinned offline. No account-balance reconciliation,
exchange authenticity, funding accrual model, or trading authority is implied.
"""
import argparse
from contextlib import ExitStack
from pathlib import Path
import re
import sys

import attest_execution_export as attest
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_spot_trade_identities as identities
import review_usdm_trade_evidence as trades

require = audit.require
fields = attest.exact_fields
KIND = "binance_usdm_unfiltered_income_selection"
TRADE_KINDS = frozenset(("COMMISSION", "REALIZED_PNL"))
MAX_INCOME_ROWS = 20000
MAX_RECEIPT = 64 * 1024 * 1024
INCOME_FIELDS = ("symbol", "incomeType", "income", "asset", "info", "time", "tranId", "tradeId")


def manifest(raw, trade_receipt):
    value = audit.parse(raw, aggregate.MAX_MANIFEST_BYTES)
    fields(value, ("schema_version", "kind", "account_scope_sha256", "database_identity_sha256",
                   "journal_sha256", "selection_sha256", "report_sha256",
                   "trade_evidence_sha256", "trade_manifest_sha256", "contracts_sha256",
                   "window", "captures"))
    require(audit.canonical(value) == raw, "noncanonical income selection")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == KIND, "unsupported income selection")
    for key in ("account_scope_sha256", "database_identity_sha256", "journal_sha256",
                "selection_sha256", "report_sha256", "trade_evidence_sha256", "contracts_sha256"):
        require(audit.sha(value[key]) == trade_receipt[key], "income selection differs from trade evidence")
    require(audit.sha(value["trade_manifest_sha256"]) == trade_receipt["manifest_sha256"],
            "income selection differs from trade manifest")
    require(audit.canonical(value["window"]) == audit.canonical(trade_receipt["window"]),
            "income selection differs from trade window")
    first, last = aggregate.window_ms(value["window"])
    captures = value["captures"]
    require(type(captures) is list and 1 <= len(captures) <= aggregate.MAX_CAPTURES,
            "invalid income capture count")
    cursor = first
    for row in captures:
        fields(row, ("endpoint", "start_time_ms", "end_time_ms_inclusive", "limit",
                     "symbol_filter", "income_type_filter", "page", "response_sha256"))
        start = aggregate.integer(row["start_time_ms"])
        end = aggregate.integer(row["end_time_ms_inclusive"])
        require(start == cursor and start <= end < last, "income partition gap, overlap or order")
        require(row["endpoint"] == "/fapi/v1/income"
                and row["symbol_filter"] is None and row["income_type_filter"] is None
                and aggregate.integer(row["page"]) == 1
                and aggregate.integer(row["limit"]) == aggregate.PAGE_LIMIT,
                "income selection must declare an unfiltered first page")
        audit.sha(row["response_sha256"])
        cursor = end + 1
    require(cursor == last, "income partitions do not cover selected window")
    return value


def capture_key(row):
    return f"INCOME.{row['start_time_ms']}.{row['end_time_ms_inclusive']}"


def income_rows(selection, load):
    rows, coverage, seen = [], [], set()
    raw_bytes = 0
    for capture in selection["captures"]:
        raw = load(capture_key(capture), capture["response_sha256"])
        require(attest.sha(raw) == capture["response_sha256"], "income response digest mismatch")
        raw_bytes += len(raw)
        require(raw_bytes <= aggregate.MAX_CAPTURE_BYTES, "income capture bytes exceed capacity")
        page = audit.parse(raw, aggregate.MAX_PAGE_BYTES)
        require(type(page) is list and len(page) < aggregate.PAGE_LIMIT,
                "invalid or saturated income page")
        require(len(rows) + len(page) <= MAX_INCOME_ROWS, "income row count exceeds capacity")
        for wire in page:
            fields(wire, INCOME_FIELDS)
            symbol = wire["symbol"]
            require(type(symbol) is str, "invalid income symbol")
            if symbol:
                aggregate.asset(symbol)
            kind = wire["incomeType"]
            require(type(kind) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", kind),
                    "invalid income kind")
            transaction = aggregate.integer(wire["tranId"], 1)
            identity = (kind, transaction)
            require(identity not in seen, "duplicate income transaction identity")
            seen.add(identity)
            instant = aggregate.integer(wire["time"])
            require(capture["start_time_ms"] <= instant <= capture["end_time_ms_inclusive"],
                    "income record outside partition")
            # Do not project incidental exchange info strings, even in errors.
            require(type(wire["info"]) is str and len(wire["info"]) <= 4096,
                    "invalid income info")
            trade_id = wire["tradeId"]
            require(type(trade_id) is str, "invalid income trade ID")
            if trade_id:
                identities.exchange_id(trade_id)
            if kind in TRADE_KINDS:
                require(bool(symbol) and bool(trade_id), "trade income requires symbol and trade ID")
            elif kind == "FUNDING_FEE":
                require(bool(symbol) and not trade_id, "funding income requires symbol without trade ID")
            amount = trades.signed_amount(wire["income"])
            require(kind != "COMMISSION" or amount <= 0, "positive commission outside supported scope")
            rows.append({"symbol": symbol, "income_kind": kind, "transaction_id": str(transaction),
                         "trade_id": trade_id or None, "asset": aggregate.asset(wire["asset"]),
                         "time_ms": instant, "amount": amount})
        coverage.append({"start_time_ms": capture["start_time_ms"],
                         "end_time_ms_inclusive": capture["end_time_ms_inclusive"],
                         "response_sha256": capture["response_sha256"], "retained_rows": len(page)})
    rows.sort(key=lambda row: (row["time_ms"], row["income_kind"], int(row["transaction_id"])))
    return rows, coverage


def public_row(row):
    return {**row, "amount": aggregate.decimal_text(row["amount"])}


def expected_income(venue, pairs):
    result = {}
    for (symbol, trade_id), trade in venue.items():
        quote = pairs[symbol][1]
        result[(symbol, trade_id, "COMMISSION")] = (-trade["fee"], trade["fee_asset"])
        result[(symbol, trade_id, "REALIZED_PNL")] = (trade["realized_pnl"], quote)
    return result


def trade_comparisons(expected, rows):
    groups = {}
    for row in rows:
        if row["income_kind"] in TRADE_KINDS:
            key = (row["symbol"], row["trade_id"], row["income_kind"])
            groups.setdefault(key, []).append(row)
    results = []
    counts = {key: 0 for key in ("matched", "zero_omitted", "missing_nonzero",
                                  "amount_mismatch", "asset_mismatch", "unexpected",
                                  "multiple_rows", "zero_fee_asset_unqualified")}
    for key in sorted(expected.keys() | groups.keys(), key=lambda k: (k[0], int(k[1]), k[2])):
        symbol, trade_id, kind = key
        observed = groups.get(key, [])
        planned = expected.get(key)
        expected_amount, expected_asset = planned if planned is not None else (None, None)
        if planned is None:
            state = "unexpected"
        elif not observed:
            state = "zero_omitted" if expected_amount == 0 else "missing_nonzero"
        elif len(observed) != 1:
            # Do not silently sum split or duplicated payments, including
            # offsetting entries with different transaction identities.
            state = "multiple_rows"
        else:
            row = observed[0]
            if expected_asset is not None and row["asset"] != expected_asset:
                state = "asset_mismatch"
            elif row["amount"] != expected_amount:
                state = "amount_mismatch"
            elif expected_asset is None:
                state = "zero_fee_asset_unqualified"
            else:
                state = "matched"
        counts[state] += 1
        results.append({"symbol": symbol, "trade_id": trade_id, "income_kind": kind,
                        "expected_asset": expected_asset,
                        "expected_amount": aggregate.decimal_text(expected_amount)
                        if expected_amount is not None else None,
                        "income_rows": [public_row(row) for row in observed], "comparison": state})
    return results, counts


def totals(rows):
    result = {}
    for row in rows:
        key = row["income_kind"], row["asset"]
        count, credits, debits = result.get(key, (0, 0, 0))
        amount = row["amount"]
        result[key] = (count+1, credits+max(amount, 0), debits+max(-amount, 0))
    return [{"income_kind": kind, "asset": asset, "row_count": count,
             "gross_credit": aggregate.decimal_text(credits),
             "gross_debit_magnitude": aggregate.decimal_text(debits),
             "signed_net": aggregate.decimal_text(credits-debits)}
            for (kind, asset), (count, credits, debits) in sorted(result.items())]


def compare(selection_raw, report_raw, evidence_raw, trade_manifest_raw, contracts_raw,
            income_manifest_raw, load_trade, load_income):
    trade_pages = {}
    def retained_trade(key, pin):
        if key not in trade_pages:
            trade_pages[key] = load_trade(key, pin)
        return trade_pages[key]
    receipt = trades.compare(selection_raw, report_raw, evidence_raw, trade_manifest_raw,
                             contracts_raw, retained_trade)
    statement = attest.validate_export(selection_raw, report_raw)
    trade_selection = aggregate.manifest(trade_manifest_raw, statement, product="Perpetual")
    pairs = trades.contracts(contracts_raw, trade_selection, statement)
    venue, _ = trades.venue_rows(trade_selection, retained_trade)
    selected = manifest(income_manifest_raw, receipt)
    rows, coverage = income_rows(selected, load_income)
    comparisons, counts = trade_comparisons(expected_income(venue, pairs), rows)
    other = []
    funding = []
    for row in rows:
        if row["income_kind"] in TRADE_KINDS:
            continue
        if row["income_kind"] == "FUNDING_FEE" and row["symbol"] in pairs and row["asset"] == pairs[row["symbol"]][1]:
            funding.append(public_row(row))
        else:
            other.append(public_row(row))
    result = {
        "schema_version": 1, "kind": "binance_usdm_retained_income_review",
        **{key: receipt[key] for key in ("selection_sha256", "report_sha256", "trade_evidence_sha256",
                                        "manifest_sha256", "contracts_sha256", "database_identity_sha256",
                                        "journal_sha256", "account_scope_sha256", "window",
                                        "oms_reported_exit_code")},
        "income_manifest_sha256": attest.sha(income_manifest_raw),
        "recomputed_trade_review_sha256": attest.sha(audit.canonical(receipt)),
        "selected_trade_identity_match": receipt["identity_review"]["selected_trade_identity_match"],
        "selected_trade_quote_match": receipt["selected_trade_quote_match"],
        "income_captures": coverage,
        "income_row_count": len(rows),
        "trade_income_comparisons": comparisons,
        "comparison_counts": counts,
        "selected_trade_income_match": not any(n for k, n in counts.items() if k not in ("matched", "zero_omitted")),
        "selected_funding_rows": funding,
        "other_unreconciled_rows": other,
        "native_income_totals_by_kind_asset": totals(rows),
        "zero_fee_asset_ignored_in_trade_evidence": True,
        "unfiltered_query_scope_declared": True,
        "account_scope_independently_verified": False,
        "income_source_authenticity_verified": False,
        "income_coverage_verified": False,
        "funding_reconciled": False,
        "opening_closing_balances_reconciled": False,
        "actual_realized_pnl_reconciled": False,
        "external_exchange_reconciled": False,
        "fx_conversion_applied": False,
        "regulatory_certification": False,
        "trading_authorization": False,
    }
    require(len(audit.canonical(result)) <= MAX_RECEIPT, "income review exceeds output bound")
    return result


def run(args):
    with ExitStack() as stack:
        def read(path, maximum, pin):
            return stack.enter_context(audit.pinned_regular(path, maximum, pin))[0]
        selection = read(args.selection, attest.MAX_SELECTION, args.selection_sha256)
        report = read(args.report, attest.MAX_REPORT, args.report_sha256)
        evidence = read(args.trade_evidence, identities.MAX_EVIDENCE, args.trade_evidence_sha256)
        trade_manifest = read(args.manifest, aggregate.MAX_MANIFEST_BYTES, args.manifest_sha256)
        contracts = read(args.contracts, trades.MAX_MAPPING, args.contracts_sha256)
        income_manifest = read(args.income_manifest, aggregate.MAX_MANIFEST_BYTES, args.income_manifest_sha256)

        def load(directory):
            def capture(key, pin):
                # Each capture is independently pinned, so no need to retain
                # hundreds of open file/directory descriptors across review.
                with audit.pinned_regular(directory / aggregate.capture_filename(key),
                                          aggregate.MAX_PAGE_BYTES, pin) as (raw, _):
                    return raw
            return capture
        result = compare(selection, report, evidence, trade_manifest, contracts,
                         income_manifest, load(args.capture_dir), load(args.income_dir))
    audit.write_exclusive(args.output, audit.canonical(result))
    return 0 if (result["selected_trade_identity_match"] and result["selected_trade_quote_match"]
                 and result["selected_trade_income_match"] and not result["other_unreconciled_rows"]
                 and result["oms_reported_exit_code"] == 0) else 2


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "report", "trade-evidence", "manifest", "contracts", "income-manifest"):
        parser.add_argument("--"+name, required=True, type=Path)
        parser.add_argument("--"+name+"-sha256", required=True)
    parser.add_argument("--capture-dir", required=True, type=Path)
    parser.add_argument("--income-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    try:
        return run(parser.parse_args(argv))
    except (OSError, ValueError, TypeError, OverflowError, RecursionError):
        print("USD-M retained income review refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
