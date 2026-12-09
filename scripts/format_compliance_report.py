#!/usr/bin/env python3
"""Format pinned OMS post-trade artifacts into deterministic JSON and CSV summaries.

Produces an operator-ready compliance bundle with full SHA-256 provenance pins.
Never claims regulatory certification, external custody, or submission authority.
"""
import argparse
from contextlib import ExitStack
import csv
import io
from pathlib import Path
import sys

import attest_execution_export as attest
import canary_audit as audit

require = audit.require
KIND = "apexes_post_trade_compliance_bundle"
MAX_BUNDLE_BYTES = 64 * 1024 * 1024


def csv_safe(value):
    text = "" if value is None else str(value)
    if text and text[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + text
    return text


def format_bundle(selection_raw, report_raw, refusals_raw=None,
                  realized_pnl_raw=None, mtm_raw=None):
    statement = attest.validate_export(selection_raw, report_raw)
    report_obj = audit.parse(report_raw, attest.MAX_REPORT)
    body = report_obj["report"]["value"]
    input_pins = {
        "selection_sha256": statement["selection_sha256"],
        "report_sha256": statement["report_sha256"],
    }
    rows = [
        ("summary", "database_identity_sha256", statement["database_identity_sha256"], ""),
        ("summary", "journal_sha256", statement["journal_sha256"], ""),
        ("summary", "reconciled", str(body.get("reconciled", False)).lower(), ""),
        ("summary", "order_count", str(body.get("order_count", 0)), ""),
        ("summary", "fill_count", str(body.get("fill_count", 0)), ""),
    ]

    refusal_summary = None
    if refusals_raw is not None:
        ref = audit.parse(refusals_raw, attest.MAX_REPORT)
        ref_report = ref["report"]["report"]["value"]
        require(ref["report"]["database_identity_sha256"] == statement["database_identity_sha256"]
                and ref_report["journal_sha256"] == statement["journal_sha256"],
                "refusals export differs from selected journal")
        input_pins["refusals_sha256"] = attest.sha(refusals_raw)
        refusal_summary = []
        for item in ref.get("rejected_orders", []):
            inst = item["instrument"]
            entry = {
                "order_id": item["order_id"],
                "venue": inst["venue"],
                "asset_class": inst["asset_class"],
                "symbol": inst["symbol"],
                "side": inst["side"],
                "refusal_kind": item.get("refusal_kind"),
                "gateway_reason_sha256": item.get("gateway_reason_sha256"),
                "gateway_reason": item.get("gateway_reason"),
            }
            refusal_summary.append(entry)
            rows.append((
                "rejected_order",
                f"{inst['symbol']}:{inst['side']}:{item['order_id']}",
                item.get("refusal_kind") or "unclassified",
                item.get("gateway_reason") or item.get("gateway_reason_sha256") or "",
            ))

    realized_summary = None
    if realized_pnl_raw is not None:
        pnl = audit.parse(realized_pnl_raw, MAX_BUNDLE_BYTES)
        require(pnl["database_identity_sha256"] == statement["database_identity_sha256"]
                and pnl["journal_sha256"] == statement["journal_sha256"],
                "realized P&L review differs from selected journal")
        input_pins["realized_pnl_sha256"] = attest.sha(realized_pnl_raw)
        realized_summary = pnl.get("modeled_totals_by_quote_asset", [])
        for item in realized_summary:
            rows.append((
                "realized_pnl",
                item["quote_asset"],
                item["modeled_signed_net"].get("exact_decimal") or "",
                "exact_rational",
            ))

    mtm_summary = None
    if mtm_raw is not None:
        mtm = audit.parse(mtm_raw, MAX_BUNDLE_BYTES)
        require(mtm["database_identity_sha256"] == statement["database_identity_sha256"]
                and mtm["journal_sha256"] == statement["journal_sha256"],
                "mark-to-market review differs from selected journal")
        input_pins["mark_to_market_sha256"] = attest.sha(mtm_raw)
        mtm_summary = mtm.get("totals_by_quote_asset", {})
        for quote, vals in sorted(mtm_summary.items()):
            rows.append((
                "mark_to_market_unrealized",
                quote,
                vals["total_unrealized_pnl"].get("exact_decimal") or "",
                vals["total_marked_notional"].get("exact_decimal") or "",
            ))

    bundle = {
        "schema_version": 1,
        "kind": KIND,
        "database_identity_sha256": statement["database_identity_sha256"],
        "journal_sha256": statement["journal_sha256"],
        "window": statement.get("window"),
        "oms_reported_exit_code": statement["reported_exit_code"],
        "reconciled": bool(body.get("reconciled", False)),
        "order_count": body.get("order_count", 0),
        "fill_count": body.get("fill_count", 0),
        "order_status_counts": body.get("order_status_counts", {}),
        "submission_state_counts": body.get("submission_state_counts", {}),
        "pre_trade_risk_refusal_count": body.get("pre_trade_risk_refusal_count", 0),
        "rejected_orders": refusal_summary,
        "realized_pnl_totals_by_quote_asset": realized_summary,
        "mark_to_market_totals_by_quote_asset": mtm_summary,
        "input_sha256s": input_pins,
        "regulatory_certification": False,
        "submission_authorized": False,
    }
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(["section", "key", "value", "detail"])
    for sec, key, val, detail in rows:
        writer.writerow([csv_safe(sec), csv_safe(key), csv_safe(val), csv_safe(detail)])
    return bundle, buf.getvalue().encode("utf-8")


def run(args):
    with ExitStack() as stack:
        def read(path, maximum, pin):
            return stack.enter_context(audit.pinned_regular(path, maximum, pin))[0]

        selection = read(args.selection, attest.MAX_SELECTION, args.selection_sha256)
        report = read(args.report, attest.MAX_REPORT, args.report_sha256)
        refusals = (read(args.refusals, attest.MAX_REPORT, args.refusals_sha256)
                    if args.refusals else None)
        realized = (read(args.realized_pnl, MAX_BUNDLE_BYTES, args.realized_pnl_sha256)
                    if args.realized_pnl else None)
        mtm = (read(args.mark_to_market, MAX_BUNDLE_BYTES, args.mark_to_market_sha256)
               if args.mark_to_market else None)

        bundle, csv_bytes = format_bundle(selection, report, refusals, realized, mtm)
        encoded = audit.canonical(bundle)
        require(len(encoded) <= MAX_BUNDLE_BYTES, "compliance bundle exceeds capacity")
    audit.write_exclusive(args.output_json, encoded)
    if args.output_csv:
        audit.write_exclusive(args.output_csv, csv_bytes)
    return bundle


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selection", required=True, type=Path)
    parser.add_argument("--selection-sha256", required=True)
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--report-sha256", required=True)
    parser.add_argument("--refusals", type=Path)
    parser.add_argument("--refusals-sha256")
    parser.add_argument("--realized-pnl", type=Path)
    parser.add_argument("--realized-pnl-sha256")
    parser.add_argument("--mark-to-market", type=Path)
    parser.add_argument("--mark-to-market-sha256")
    parser.add_argument("--output-json", required=True, type=Path)
    parser.add_argument("--output-csv", type=Path)
    args = parser.parse_args(argv)
    for opt, pin in ((args.refusals, args.refusals_sha256),
                     (args.realized_pnl, args.realized_pnl_sha256),
                     (args.mark_to_market, args.mark_to_market_sha256)):
        if (opt is None) != (pin is None):
            sys.stderr.write("Compliance report format refused\n")
            return 1
    try:
        result = run(args)
    except (OSError, ValueError, TypeError, OverflowError, RecursionError):
        sys.stderr.write("Compliance report format refused\n")
        return 1
    sys.stdout.buffer.write(audit.canonical(result) + b"\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
