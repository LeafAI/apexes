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
import review_usdm_wallet_bridge as wallet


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
    # Independently specified synthetic wallet balances: 100 - .01
    # commission - .25 realized P&L + .125 funding = 99.865.
    output.unlink()
    wallet_dir = private/"wallets"
    wallet_dir.mkdir(mode=0o700)
    wallet_path = private/"wallet-selection.json"
    wallet_rows = {
        name: [{"asset": "USDT", "balance": amount, "crossWalletBalance": "90",
                "crossUnPnl": "-2", "availableBalance": "80", "maxWithdrawAmount": "70",
                "marginAvailable": True, "updateTime": 0}]
        for name, amount in (("opening", "100"), ("closing", "99.865"))
    }

    def wallet_command():
        cmd = command()
        cmd[2] = str(Path(wallet.__file__).resolve())
        value = {
            "schema_version": 1, "kind": wallet.KIND, "account_scope_sha256": scope,
            **{key: statement[key] for key in ("database_identity_sha256", "journal_sha256",
                                               "selection_sha256", "report_sha256", "window")},
            "trade_evidence_sha256": attest.sha(evidence.read_bytes()),
            "trade_manifest_sha256": attest.sha(manifest_path.read_bytes()),
            "contracts_sha256": attest.sha(contract_path.read_bytes()),
            "income_manifest_sha256": attest.sha(income_path.read_bytes()),
            "selected_assets": ["USDT"],
        }
        for name, boundary in (("opening", first), ("closing", last)):
            raw = audit.canonical(wallet_rows[name])
            (wallet_dir/(name+".json")).write_bytes(raw)
            value[name] = {"endpoint": "/fapi/v2/balance", "asset_filter": None,
                           "boundary_time_ms": boundary, "requested_at_ms": boundary,
                           "received_at_ms": boundary, "response_sha256": attest.sha(raw)}
        wallet_path.write_bytes(audit.canonical(value))
        cmd.extend(["--wallet-dir", str(wallet_dir), "--wallet-selection", str(wallet_path),
                    "--wallet-selection-sha256", attest.sha(wallet_path.read_bytes())])
        return cmd

    result = run(wallet_command(), code)
    audit.require(result["selected_wallet_arithmetic_match"]
                  and result["native_wallet_bridge"][0]["observed_wallet_delta"] == "-0.135"
                  and not result["actual_wallet_balances_reconciled"],
                  "native wallet bridge mismatch")
    output.unlink()
    wallet_rows["closing"][0]["balance"] = "99.864"
    result = run(wallet_command(), 2)
    audit.require(not result["selected_wallet_arithmetic_match"]
                  and result["native_wallet_bridge"][0]["wallet_delta_minus_retained_income"] == "-0.001",
                  "native wallet discrepancy missed")
    output.unlink()
    cmd = wallet_command()
    (wallet_dir/"opening.json").write_bytes(b"[]")
    run(cmd, 1)
    audit.require(not output.exists(), "tampered wallet capture published receipt")
    rows[0]["income"] = "-0.02"
    receipt = run(command(), 2)
    audit.require(receipt["comparison_counts"]["amount_mismatch"] == 1, "income discrepancy missed")
    output.unlink()
    cmd = command()
    income_capture.write_bytes(b"[]")
    run(cmd, 1)
    audit.require(not output.exists(), "tampered capture published receipt")
    return {"native_usdm_income_review_verified": True, "native_usdm_wallet_bridge_verified": True,
            "fixture": "synthetic_private_postgresql"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--code", type=int, choices=(0, 2), required=True)
    args = parser.parse_args()
    print(audit.canonical(qualify(args.directory, args.code)).decode())
    return 0


if __name__ == "__main__":
    sys.exit(main())
