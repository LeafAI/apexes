#!/usr/bin/env python3
"""Value selected USD-M ending positions against pinned historical mark prices.

Replays selected USD-M one-way positions from an explicit opening basis and
computes exact rational unrealized mark-to-market P&L and marked notional at
the pinned window end. Never claims venue completeness, regulatory approval,
or live liquidation authority.
"""
import argparse
from contextlib import ExitStack
from fractions import Fraction
from pathlib import Path
import sys

import attest_execution_export as attest
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_spot_trade_identities as identities
import review_usdm_realized_pnl as pnl_review
import review_usdm_trade_evidence as trade_review

require = audit.require
fields = attest.exact_fields
KIND = "binance_usdm_historical_mark_prices"
RECEIPT_KIND = "usdm_historical_mark_to_market_review"
MAX_MARKS_BYTES = 4 * 1024 * 1024
MAX_RECEIPT = 64 * 1024 * 1024


def validate_marks(raw, receipt, pairs):
    value = audit.parse(raw, MAX_MARKS_BYTES)
    fields(value, ("schema_version", "kind", "account_scope_sha256",
                   "database_identity_sha256", "journal_sha256", "selection_sha256",
                   "report_sha256", "contracts_sha256", "window", "marks"))
    require(audit.canonical(value) == raw, "noncanonical historical marks")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == KIND, "unsupported historical marks")
    for key in ("account_scope_sha256", "database_identity_sha256", "journal_sha256",
                "selection_sha256", "report_sha256", "contracts_sha256"):
        require(value[key] == receipt[key],
                "historical marks differ from selected evidence")
    require(audit.canonical(value["window"]) == audit.canonical(receipt["window"]),
            "historical marks differ from selected window")
    rows = value["marks"]
    require(type(rows) is list and len(rows) == len(pairs),
            "historical marks must cover all selected contracts")
    result = {}
    previous = None
    for row in rows:
        fields(row, ("symbol", "quote_asset", "mark_at", "mark_price", "source"))
        symbol = aggregate.asset(row["symbol"])
        require(symbol in pairs and row["quote_asset"] == pairs[symbol]
                and (previous is None or symbol > previous),
                "invalid historical mark instrument scope")
        require(row["mark_at"] == value["window"]["end_exclusive"],
                "historical mark timestamp must match window end")
        price = pnl_review.units(aggregate.quantity(row["mark_price"]))
        require(price > 0, "historical mark price must be positive")
        source = row["source"]
        require(type(source) is str and 1 <= len(source) <= 128,
                "invalid historical mark source")
        result[symbol] = (price, source)
        previous = symbol
    require(set(result) == set(pairs), "historical marks incomplete")
    return result


def evaluate(basis, local, marks):
    positions = []
    totals_by_quote = {}
    for symbol, (quote, opening_quantity, opening_average, order) in basis.items():
        q, avg = opening_quantity, opening_average
        for trade_id in order:
            row = local[(symbol, trade_id)]
            q, avg, _, _ = pnl_review.apply_fill(
                q, avg, row["side"],
                pnl_review.units(row["quantity"]),
                pnl_review.units(row["price"]),
            )
        mark_price, source = marks[symbol]
        unrealized = pnl_review.bounded(
            pnl_review.bounded(mark_price - avg) * q
        ) if q != 0 else Fraction()
        marked_notional = pnl_review.bounded(abs(q) * mark_price)
        positions.append({
            "symbol": symbol,
            "quote_asset": quote,
            "ending_signed_quantity": pnl_review.exact(q),
            "ending_average_entry_price": pnl_review.exact(avg),
            "mark_price": pnl_review.exact(mark_price),
            "mark_source": source,
            "marked_notional": pnl_review.exact(marked_notional),
            "unrealized_pnl": pnl_review.exact(unrealized),
        })
        prev_u, prev_n = totals_by_quote.get(quote, (Fraction(), Fraction()))
        totals_by_quote[quote] = (
            pnl_review.bounded(prev_u + unrealized),
            pnl_review.bounded(prev_n + marked_notional),
        )
    totals = {
        quote: {
            "total_unrealized_pnl": pnl_review.exact(u),
            "total_marked_notional": pnl_review.exact(n),
        }
        for quote, (u, n) in sorted(totals_by_quote.items())
    }
    return positions, totals


def run(args):
    with ExitStack() as stack:
        def read(path, maximum, pin):
            return stack.enter_context(audit.pinned_regular(path, maximum, pin))[0]

        selection = read(args.selection, attest.MAX_SELECTION, args.selection_sha256)
        report = read(args.report, attest.MAX_REPORT, args.report_sha256)
        evidence = read(args.trade_evidence, identities.MAX_EVIDENCE, args.trade_evidence_sha256)
        manifest = read(args.manifest, aggregate.MAX_MANIFEST_BYTES, args.manifest_sha256)
        contracts = read(args.contracts, trade_review.MAX_MAPPING, args.contracts_sha256)
        basis_bytes = read(args.opening_basis, pnl_review.MAX_BASIS_BYTES, args.opening_basis_sha256)
        marks_bytes = read(args.marks, MAX_MARKS_BYTES, args.marks_sha256)

        def load(key, pin):
            return read(args.capture_dir / aggregate.capture_filename(key),
                        aggregate.MAX_PAGE_BYTES, pin)

        receipt = trade_review.compare(selection, report, evidence, manifest, contracts, load)
        statement = attest.validate_export(selection, report)
        selected = aggregate.manifest(manifest, statement, product="Perpetual")
        local = identities.local_rows(evidence, report, selected, statement, product="Perpetual")
        basis = pnl_review.opening_basis(basis_bytes, receipt, local)
        pairs = {row["symbol"]: row["quote_asset"] for row in receipt["selected_contracts"]}
        marks = validate_marks(marks_bytes, receipt, pairs)
        positions, totals = evaluate(basis, local, marks)
        output = {
            "schema_version": 1,
            "kind": RECEIPT_KIND,
            "account_scope_sha256": receipt["account_scope_sha256"],
            "database_identity_sha256": receipt["database_identity_sha256"],
            "journal_sha256": receipt["journal_sha256"],
            "selection_sha256": receipt["selection_sha256"],
            "report_sha256": receipt["report_sha256"],
            "trade_evidence_sha256": receipt["trade_evidence_sha256"],
            "contracts_sha256": receipt["contracts_sha256"],
            "opening_basis_sha256": attest.sha(basis_bytes),
            "historical_marks_sha256": attest.sha(marks_bytes),
            "window": receipt["window"],
            "positions": positions,
            "totals_by_quote_asset": totals,
            "regulatory_certification": False,
            "submission_authorized": False,
        }
        encoded = audit.canonical(output)
        require(len(encoded) <= MAX_RECEIPT, "mark-to-market receipt exceeds capacity")
    audit.write_exclusive(args.output, encoded)
    return output


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "report", "trade-evidence", "manifest",
                 "contracts", "opening-basis", "marks"):
        parser.add_argument("--" + name, required=True, type=Path)
        parser.add_argument("--" + name + "-sha256", required=True)
    parser.add_argument("--capture-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    try:
        result = run(parser.parse_args(argv))
    except (OSError, ValueError, TypeError, OverflowError, RecursionError):
        sys.stderr.write("USD-M historical mark-to-market review refused\n")
        return 1
    sys.stdout.buffer.write(audit.canonical(result) + b"\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
