#!/usr/bin/env python3
"""Disposable synthetic USD-M fixture against exact native exporter bytes."""
import argparse
from pathlib import Path
import subprocess
import sys

import attest_execution_export as attest
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_usdm_trade_evidence as review


def qualify(directory, code, expected_fill_id, expected_order_id):
    selection = directory / "selection.json"
    report = directory / "report.json"
    evidence = directory / "trades.json"
    statement = attest.validate_export(selection.read_bytes(), report.read_bytes())
    audit.require(statement["reported_exit_code"] == code, "native status mismatch")
    first, last = aggregate.window_ms(statement["window"])
    # Independent fixture constants, not a trade page derived from the
    # candidate OMS export. The Rust fixture inserts these known values.
    instant = 1796601660000
    audit.require(first <= instant < last, "unexpected fixture window")
    trade = {
        "symbol": "BTCUSDT", "id": 456, "orderId": 43, "side": "BUY",
        "positionSide": "BOTH", "price": "100", "qty": "2",
        "quoteQty": "200", "commission": "0.01", "commissionAsset": "USDT",
        "realizedPnl": "-0.25", "time": instant, "buyer": True, "maker": False,
    }
    capture_dir = directory / "captures"
    capture_dir.mkdir(mode=0o700)
    capture = capture_dir / "BTCUSDT.json"
    manifest_path = directory / "manifest.json"
    contracts_path = directory / "contracts.json"
    receipt_path = directory / "receipt.json"
    scope = "c"*64
    contracts = {
        "schema_version": 1, "kind": review.KIND, "account_scope_sha256": scope,
        **{key: statement[key] for key in ("database_identity_sha256", "journal_sha256", "window")},
        "contracts": [{"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT",
                       "multiplier": "1", "position_mode": "one_way"}],
    }
    contracts_path.write_bytes(audit.canonical(contracts))

    def command():
        capture.write_bytes(audit.canonical([trade]))
        manifest = {
            "schema_version": 1, "kind": "binance_usdm_usertrades_selection",
            "account_scope_sha256": scope,
            **{key: statement[key] for key in ("database_identity_sha256", "journal_sha256",
                                               "selection_sha256", "report_sha256", "window")},
            "captures": [{"symbol": "BTCUSDT", "endpoint": "/fapi/v1/userTrades",
                          "start_time_ms": first, "end_time_ms_inclusive": last-1,
                          "limit": aggregate.PAGE_LIMIT, "response_sha256": attest.sha(capture.read_bytes())}],
        }
        manifest_path.write_bytes(audit.canonical(manifest))
        cmd = [sys.executable, "-B", str(Path(review.__file__).resolve()),
               "--capture-dir", str(capture_dir), "--output", str(receipt_path)]
        for name, path in (("selection", selection), ("report", report),
                           ("trade-evidence", evidence), ("manifest", manifest_path),
                           ("contracts", contracts_path)):
            cmd.extend(["--"+name, str(path), "--"+name+"-sha256", attest.sha(path.read_bytes())])
        return cmd

    def run(cmd, expected):
        result = subprocess.run(cmd, capture_output=True, timeout=20, check=False)
        audit.require(result.returncode == expected, "unexpected native USD-M review status")
        return audit.parse(receipt_path.read_bytes(), review.MAX_RECEIPT) if expected != 1 else None

    rows = audit.parse(evidence.read_bytes(), 64*1024*1024)["trades"]
    audit.require(len(rows) == 1 and rows[0]["fill_id"] == expected_fill_id
                  and rows[0]["order_id"] == expected_order_id, "native fixture identity mismatch")
    receipt = run(command(), code)
    audit.require(receipt["identity_review"]["matched_count"] == 1
                  and receipt["selected_trade_quote_match"]
                  and receipt["gross_quote_by_pair_side"][0]["oms_modeled_gross_quote"] == "200"
                  and receipt["venue_reported_realized_pnl_by_asset"][0]["signed_net"] == "-0.25"
                  and not receipt["realized_pnl_reconciled"], "native USD-M review mismatch")
    receipt_path.unlink()
    trade["quoteQty"] = "199.99"
    receipt = run(command(), 2)
    audit.require(not receipt["selected_trade_quote_match"]
                  and receipt["paired_quote_difference_count"] == 1, "quote discrepancy not detected")
    receipt_path.unlink()
    cmd = command()
    capture.write_bytes(b"[]")
    run(cmd, 1)
    audit.require(not receipt_path.exists(), "invalid capture published receipt")
    return {"native_usdm_trade_review_verified": True, "fixture": "synthetic_private_postgresql"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--code", type=int, choices=(0, 2), required=True)
    parser.add_argument("--fill-id", required=True)
    parser.add_argument("--order-id", required=True)
    args = parser.parse_args()
    print(audit.canonical(qualify(args.directory, args.code, args.fill_id, args.order_id)).decode())
    return 0


if __name__ == "__main__":
    sys.exit(main())
