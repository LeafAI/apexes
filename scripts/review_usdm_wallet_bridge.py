#!/usr/bin/env python3
"""Compare independently selected USD-M wallet boundaries and retained income.

Exact native-asset arithmetic only. Capture intervals are not atomic snapshots
or proof of actual account identity, completeness, settlement or authority.
"""
import argparse
from contextlib import ExitStack
from pathlib import Path
import sys

import attest_execution_export as attest
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_spot_trade_identities as identities
import review_usdm_income as income
import review_usdm_trade_evidence as trades

require = audit.require
fields = attest.exact_fields
KIND = "binance_usdm_selected_wallet_boundaries"
MAX_WALLET_BYTES = 256 * 1024
MAX_SELECTION_BYTES = 64 * 1024
MAX_ASSETS = 128
MAX_REQUEST_MS = 5000
MAX_RECEIPT = 64 * 1024 * 1024
WALLET_FIELDS = frozenset(("asset", "balance", "crossWalletBalance", "crossUnPnl",
                           "availableBalance", "maxWithdrawAmount", "marginAvailable", "updateTime"))


def asset(value):
    result = aggregate.asset(value)
    require(len(result) <= 24, "unsupported wallet asset")
    return result


def selection(raw, receipt, contract_quotes):
    value = audit.parse(raw, MAX_SELECTION_BYTES)
    fields(value, ("schema_version", "kind", "account_scope_sha256",
                   "database_identity_sha256", "journal_sha256", "selection_sha256",
                   "report_sha256", "trade_evidence_sha256", "trade_manifest_sha256",
                   "contracts_sha256", "income_manifest_sha256", "window",
                   "selected_assets", "opening", "closing"))
    require(audit.canonical(value) == raw, "noncanonical wallet selection")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == KIND, "unsupported wallet selection")
    for key in ("account_scope_sha256", "database_identity_sha256", "journal_sha256",
                "selection_sha256", "report_sha256", "trade_evidence_sha256",
                "contracts_sha256", "income_manifest_sha256"):
        require(audit.sha(value[key]) == receipt[key], "wallet selection differs from income review")
    require(audit.sha(value["trade_manifest_sha256"]) == receipt["manifest_sha256"],
            "wallet selection differs from trade manifest")
    require(audit.canonical(value["window"]) == audit.canonical(receipt["window"]),
            "wallet selection differs from window")
    selected = value["selected_assets"]
    require(type(selected) is list and 1 <= len(selected) <= MAX_ASSETS,
            "invalid selected wallet asset count")
    selected = [asset(name) for name in selected]
    require(selected == sorted(set(selected)) and set(contract_quotes) <= set(selected),
            "invalid selected wallet asset inventory")
    first, last = aggregate.window_ms(value["window"])
    for name, boundary in (("opening", first), ("closing", last)):
        row = value[name]
        fields(row, ("endpoint", "boundary_time_ms", "requested_at_ms", "received_at_ms",
                     "response_sha256", "asset_filter"))
        require(row["endpoint"] == "/fapi/v2/balance" and row["asset_filter"] is None,
                "wallet capture must declare unfiltered USD-M balance route")
        require(aggregate.integer(row["boundary_time_ms"]) == boundary,
                "incorrect wallet boundary")
        requested, received = (aggregate.integer(row[key]) for key in
                               ("requested_at_ms", "received_at_ms"))
        require(requested <= boundary <= received and received-requested <= MAX_REQUEST_MS,
                "wallet capture interval outside selected boundary")
        audit.sha(row["response_sha256"])
    require(value["opening"]["received_at_ms"] <= value["closing"]["requested_at_ms"],
            "wallet capture intervals overlap")
    return value


def wallet(raw, capture):
    require(attest.sha(raw) == capture["response_sha256"], "wallet capture digest mismatch")
    rows = audit.parse(raw, MAX_WALLET_BYTES)
    require(type(rows) is list and 1 <= len(rows) <= MAX_ASSETS,
            "invalid wallet row count")
    result = {}
    for row in rows:
        # Match the existing gateway's selected named fields. Incidental
        # private account alias and future extra fields are not projected.
        require(type(row) is dict and WALLET_FIELDS <= row.keys(), "invalid wallet row")
        name = asset(row["asset"])
        require(name not in result, "duplicate wallet asset")
        observed = aggregate.integer(row["updateTime"])
        require(observed <= capture["received_at_ms"] and type(row["marginAvailable"]) is bool,
                "invalid wallet timestamp or margin flag")
        amounts = {key: trades.signed_amount(row[wire]) for key, wire in
                   (("wallet_balance", "balance"), ("cross_wallet", "crossWalletBalance"),
                    ("cross_unrealized_pnl", "crossUnPnl"), ("available", "availableBalance"),
                    ("max_withdraw", "maxWithdrawAmount"))}
        require(amounts["max_withdraw"] >= 0, "negative maximum withdrawal")
        result[name] = {**amounts, "margin_available": row["marginAvailable"],
                        "venue_updated_at_ms": observed or None}
    return result


def public_wallet(row):
    if row is None:
        return None
    return {key: value if key in ("margin_available", "venue_updated_at_ms")
            else aggregate.decimal_text(value) for key, value in row.items()}


def bridge(opening, closing, totals, selected):
    # Income review aggregates are recomputed internally from original
    # bytes, never accepted as caller-supplied receipt data. They can
    # exceed individual Decimal coefficient bounds; use exact integers.
    def units(text):
        sign = -1 if text.startswith("-") else 1
        whole, _, fraction = text.lstrip("-").partition(".")
        require(len(fraction) <= 28, "income total exceeds exact scale")
        return sign * (int(whole)*aggregate.SCALE + int(fraction or "0") * 10**(28-len(fraction)))

    by_asset = {}
    for row in totals:
        by_asset.setdefault(row["asset"], []).append(row)
    result = []
    counts = {key: 0 for key in ("matched", "delta_mismatch", "missing_opening",
                                 "missing_closing", "missing_both", "unselected_asset")}
    for name in sorted(set(selected) | opening.keys() | closing.keys() | by_asset.keys()):
        start, end = opening.get(name), closing.get(name)
        flows = by_asset.get(name, [])
        retained = sum(units(row["signed_net"]) for row in flows)
        credit = sum(units(row["gross_credit"]) for row in flows)
        debit = sum(units(row["gross_debit_magnitude"]) for row in flows)
        require(retained == credit-debit, "inconsistent recomputed income totals")
        delta = end["wallet_balance"]-start["wallet_balance"] if start is not None and end is not None else None
        unexplained = delta-retained if delta is not None else None
        if name not in selected:
            state = "unselected_asset"
        elif start is None and end is None:
            state = "missing_both"
        elif start is None:
            state = "missing_opening"
        elif end is None:
            state = "missing_closing"
        else:
            state = "matched" if unexplained == 0 else "delta_mismatch"
        counts[state] += 1
        result.append({"asset": name, "selected": name in selected,
                       "opening": public_wallet(start), "closing": public_wallet(end),
                       "income_by_kind": flows,
                       "retained_gross_credit": aggregate.decimal_text(credit),
                       "retained_gross_debit_magnitude": aggregate.decimal_text(debit),
                       "retained_signed_income": aggregate.decimal_text(retained),
                       "observed_wallet_delta": aggregate.decimal_text(delta) if delta is not None else None,
                       "wallet_delta_minus_retained_income": aggregate.decimal_text(unexplained)
                       if unexplained is not None else None,
                       "comparison": state})
    return result, counts


def compare(selection_raw, report_raw, evidence_raw, manifest_raw, contracts_raw,
            income_manifest_raw, wallet_selection_raw, load_trade, load_income, load_wallet):
    receipt = income.compare(selection_raw, report_raw, evidence_raw, manifest_raw, contracts_raw,
                             income_manifest_raw, load_trade, load_income)
    statement = attest.validate_export(selection_raw, report_raw)
    trade_selection = aggregate.manifest(manifest_raw, statement, product="Perpetual")
    pairs = trades.contracts(contracts_raw, trade_selection, statement)
    selected = selection(wallet_selection_raw, receipt, [quote for _, quote in pairs.values()])
    boundaries = {}
    for name in ("opening", "closing"):
        capture = selected[name]
        boundaries[name] = wallet(load_wallet(name, capture["response_sha256"]), capture)
    rows, counts = bridge(boundaries["opening"], boundaries["closing"],
                          receipt["native_income_totals_by_kind_asset"], selected["selected_assets"])
    result = {
        "schema_version": 1, "kind": "binance_usdm_retained_wallet_bridge",
        **{key: receipt[key] for key in ("selection_sha256", "report_sha256", "trade_evidence_sha256",
                                        "manifest_sha256", "contracts_sha256", "income_manifest_sha256",
                                        "database_identity_sha256", "journal_sha256",
                                        "account_scope_sha256", "window", "oms_reported_exit_code")},
        "wallet_selection_sha256": attest.sha(wallet_selection_raw),
        "recomputed_income_review_sha256": attest.sha(audit.canonical(receipt)),
        "selected_trade_identity_match": receipt["selected_trade_identity_match"],
        "selected_trade_quote_match": receipt["selected_trade_quote_match"],
        "selected_trade_income_match": receipt["selected_trade_income_match"],
        "other_unreconciled_income_count": len(receipt["other_unreconciled_rows"]),
        "selected_funding_count": len(receipt["selected_funding_rows"]),
        "selected_assets": selected["selected_assets"],
        "opening_capture": selected["opening"],
        "closing_capture": selected["closing"],
        "opening_row_count": len(boundaries["opening"]),
        "closing_row_count": len(boundaries["closing"]),
        "native_wallet_bridge": rows, "comparison_counts": counts,
        "selected_wallet_arithmetic_match": not any(n for state, n in counts.items() if state != "matched"),
        "wallet_field": "balance",
        "capture_intervals_atomic": False,
        "boundary_state_independently_authenticated": False,
        "wallet_source_authenticity_verified": False,
        "account_scope_independently_verified": False,
        "income_coverage_verified": False,
        "wallet_coverage_verified": False,
        "actual_wallet_balances_reconciled": False,
        "actual_funding_reconciled": False,
        "actual_realized_pnl_reconciled": False,
        "external_exchange_reconciled": False,
        "available_margin_inferred": False,
        "fx_conversion_applied": False,
        "regulatory_certification": False,
        "trading_authorization": False,
    }
    require(len(audit.canonical(result)) <= MAX_RECEIPT, "wallet bridge exceeds output bound")
    return result


def run(args):
    with ExitStack() as stack:
        def read(path, maximum, pin):
            return stack.enter_context(audit.pinned_regular(path, maximum, pin))[0]
        selection_raw = read(args.selection, attest.MAX_SELECTION, args.selection_sha256)
        report = read(args.report, attest.MAX_REPORT, args.report_sha256)
        evidence = read(args.trade_evidence, identities.MAX_EVIDENCE, args.trade_evidence_sha256)
        manifest = read(args.manifest, aggregate.MAX_MANIFEST_BYTES, args.manifest_sha256)
        contracts = read(args.contracts, trades.MAX_MAPPING, args.contracts_sha256)
        income_manifest = read(args.income_manifest, aggregate.MAX_MANIFEST_BYTES, args.income_manifest_sha256)
        wallet_selection = read(args.wallet_selection, MAX_SELECTION_BYTES, args.wallet_selection_sha256)

        def captures(directory):
            def load(key, pin):
                with audit.pinned_regular(directory / aggregate.capture_filename(key),
                                          aggregate.MAX_PAGE_BYTES, pin) as (raw, _):
                    return raw
            return load

        def load_wallet(name, pin):
            require(name in ("opening", "closing"), "invalid wallet capture name")
            return read(args.wallet_dir / (name+".json"), MAX_WALLET_BYTES, pin)

        result = compare(selection_raw, report, evidence, manifest, contracts, income_manifest,
                         wallet_selection, captures(args.capture_dir), captures(args.income_dir),
                         load_wallet)
    audit.write_exclusive(args.output, audit.canonical(result))
    return 0 if (result["selected_trade_identity_match"] and result["selected_trade_quote_match"]
                 and result["selected_trade_income_match"] and result["selected_wallet_arithmetic_match"]
                 and not result["other_unreconciled_income_count"]
                 and result["oms_reported_exit_code"] == 0) else 2


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "report", "trade-evidence", "manifest", "contracts",
                 "income-manifest", "wallet-selection"):
        parser.add_argument("--"+name, required=True, type=Path)
        parser.add_argument("--"+name+"-sha256", required=True)
    for name in ("capture-dir", "income-dir", "wallet-dir", "output"):
        parser.add_argument("--"+name, required=True, type=Path)
    try:
        return run(parser.parse_args(argv))
    except (OSError, ValueError, TypeError, OverflowError, RecursionError):
        print("USD-M retained wallet bridge refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
