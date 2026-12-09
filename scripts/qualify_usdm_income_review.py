#!/usr/bin/env python3
"""Synthetic independent income rows paired with the restricted native exporter fixture."""
import argparse
from pathlib import Path
import subprocess
import sys

import attest_execution_export as attest
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_usdm_income as income
import review_usdm_trade_evidence as trades


def qualify(directory, code):
    selection, report, evidence = (directory/name for name in
                                    ("selection.json", "report.json", "trades.json"))
    statement = attest.validate_export(selection.read_bytes(), report.read_bytes())
    audit.require(statement["reported_exit_code"] == code, "unexpected native report code")
    first, last = aggregate.window_ms(statement["window"])
    instant = 1796601660000
    audit.require(first <= instant < last, "unexpected fixture window")
    private = directory/"income-qualification"
    private.mkdir(mode=0o700)
    captures, incomes = private/"trades", private/"income"
    captures.mkdir(mode=0o700)
    incomes.mkdir(mode=0o700)
    trade_capture = captures/"BTCUSDT.json"
    trade_capture.write_bytes(audit.canonical([{
        "symbol": "BTCUSDT", "id": 456, "orderId": 43, "side": "BUY",
        "positionSide": "BOTH", "price": "100", "qty": "2", "quoteQty": "200",
        "commission": "0.01", "commissionAsset": "USDT", "realizedPnl": "-0.25",
        "time": instant, "buyer": True, "maker": False,
    }]))
    scope = "c"*64
    contract_path, manifest_path, income_path, output = (private/name for name in
        ("contracts.json", "manifest.json", "income-manifest.json", "review.json"))
    contract_path.write_bytes(audit.canonical({
        "schema_version": 1, "kind": trades.KIND, "account_scope_sha256": scope,
        **{key: statement[key] for key in ("database_identity_sha256", "journal_sha256", "window")},
        "contracts": [{"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT",
                       "multiplier": "1", "position_mode": "one_way"}],
    }))
    manifest_path.write_bytes(audit.canonical({
        "schema_version": 1, "kind": "binance_usdm_usertrades_selection",
        "account_scope_sha256": scope,
        **{key: statement[key] for key in ("database_identity_sha256", "journal_sha256",
                                            "selection_sha256", "report_sha256", "window")},
        "captures": [{"symbol": "BTCUSDT", "endpoint": "/fapi/v1/userTrades",
                      "start_time_ms": first, "end_time_ms_inclusive": last-1,
                      "limit": 1000, "response_sha256": attest.sha(trade_capture.read_bytes())}],
    }))
    rows = [
        {"symbol": "BTCUSDT", "incomeType": kind, "income": amount,
         "asset": "USDT", "info": "private fixture", "time": instant,
         "tranId": tx, "tradeId": trade_id}
        for kind, amount, tx, trade_id in (
            ("COMMISSION", "-0.01", 1, "456"), ("REALIZED_PNL", "-0.25", 2, "456"),
            ("FUNDING_FEE", "0.125", 3, ""))
    ]
    capture = {"endpoint": "/fapi/v1/income", "start_time_ms": first,
               "end_time_ms_inclusive": last-1, "limit": 1000, "page": 1,
               "symbol_filter": None, "income_type_filter": None}
    income_capture = incomes/aggregate.capture_filename(income.capture_key(capture))

    def command():
        income_capture.write_bytes(audit.canonical(rows))
        capture["response_sha256"] = attest.sha(income_capture.read_bytes())
        income_path.write_bytes(audit.canonical({
            "schema_version": 1, "kind": income.KIND, "account_scope_sha256": scope,
            **{key: statement[key] for key in ("database_identity_sha256", "journal_sha256",
                                                "selection_sha256", "report_sha256", "window")},
            "trade_evidence_sha256": attest.sha(evidence.read_bytes()),
            "contracts_sha256": attest.sha(contract_path.read_bytes()),
            "trade_manifest_sha256": attest.sha(manifest_path.read_bytes()), "captures": [capture],
        }))
        cmd = [sys.executable, "-B", str(Path(income.__file__).resolve()),
               "--capture-dir", str(captures), "--income-dir", str(incomes),
               "--output", str(output)]
        for name, path in (("selection", selection), ("report", report), ("trade-evidence", evidence),
                           ("manifest", manifest_path), ("contracts", contract_path),
                           ("income-manifest", income_path)):
            cmd.extend(["--"+name, str(path), "--"+name+"-sha256", attest.sha(path.read_bytes())])
        return cmd

    def run(cmd, expected):
        result = subprocess.run(cmd, capture_output=True, timeout=20, check=False)
        audit.require(result.returncode == expected, "unexpected native income review status")
        return audit.parse(output.read_bytes(), income.MAX_RECEIPT) if expected != 1 else None

    receipt = run(command(), code)
    audit.require(receipt["selected_trade_identity_match"] and receipt["selected_trade_income_match"]
                  and receipt["comparison_counts"]["matched"] == 2
                  and receipt["selected_funding_rows"][0]["amount"] == "0.125"
                  and not receipt["funding_reconciled"], "native income fixture mismatch")
    output.unlink()
    rows[0]["income"] = "-0.02"
    receipt = run(command(), 2)
    audit.require(receipt["comparison_counts"]["amount_mismatch"] == 1, "income discrepancy missed")
    output.unlink()
    cmd = command()
    income_capture.write_bytes(b"[]")
    run(cmd, 1)
    audit.require(not output.exists(), "tampered capture published receipt")
    return {"native_usdm_income_review_verified": True, "fixture": "synthetic_private_postgresql"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--code", type=int, choices=(0, 2), required=True)
    args = parser.parse_args()
    print(audit.canonical(qualify(args.directory, args.code)).decode())
    return 0


if __name__ == "__main__":
    sys.exit(main())
