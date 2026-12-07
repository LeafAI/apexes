#!/usr/bin/env python3
"""Offline interoperability check using actual PostgreSQL exporter artifacts.

The independently specified wire fixture is not derived from exported
amounts. Never use this synthetic qualification as venue evidence.
"""
import argparse
import hashlib
from pathlib import Path
import subprocess
import sys
import tempfile

import attest_execution_export as attestation
import canary_audit as audit
import review_spot_trade_aggregates as aggregate

ROOT = Path(__file__).resolve().parent
FIRST = 1796601600000


def checked(command, expected=0):
    result = subprocess.run(command, capture_output=True, timeout=15, check=False)
    if result.returncode != expected:
        raise RuntimeError(f"qualification command returned {result.returncode}, expected {expected}: {result.stderr.decode(errors='replace')}")
    return result.stdout


def python_command(script, inputs, *extra):
    command = ["python3", "-B", str(ROOT / script), *extra]
    for name, path in inputs.items():
        command.extend(["--" + name, str(path), "--" + name + "-sha256",
                        hashlib.sha256(path.read_bytes()).hexdigest()])
    return command


def qualify(selection, report, evidence, expected_status):
    selected = attestation.validate_export(selection.read_bytes(), report.read_bytes())
    if selected["reported_exit_code"] != expected_status:
        raise RuntimeError("unexpected producer reconciliation status")
    first, last = aggregate.window_ms(selected["window"])
    if not first <= FIRST < last:
        raise RuntimeError("fixture time outside selected interval")
    with tempfile.TemporaryDirectory(prefix="apx-spot-review-") as directory:
        root = Path(directory)
        captures = root / "captures"
        captures.mkdir()
        page = [{"symbol": "BTCUSDT", "id": 123, "orderId": 42,
                 "orderListId": -1, "price": "100", "qty": "2",
                 "quoteQty": "200", "commission": "0.01",
                 "commissionAsset": "USDT", "time": FIRST, "isBuyer": True,
                 "isMaker": False, "isBestMatch": True}]
        raw = audit.canonical(page)
        (captures / "BTCUSDT.json").write_bytes(raw)
        manifest = root / "manifest.json"
        manifest.write_bytes(audit.canonical({
            "schema_version": 1, "kind": "binance_spot_mytrades_selection",
            "account_scope_sha256": "c"*64,
            **{key: selected[key] for key in ("selection_sha256", "report_sha256",
                  "journal_sha256", "database_identity_sha256", "window")},
            "captures": [{"symbol": "BTCUSDT", "endpoint": "/api/v3/myTrades",
                          "start_time_ms": first, "end_time_ms_inclusive": last-1,
                          "limit": 1000, "response_sha256": attestation.sha(raw)}],
        }))
        inputs = {"selection": selection, "report": report, "manifest": manifest}
        aggregate_receipt = root / "aggregate.json"
        checked(python_command("review_spot_trade_aggregates.py", inputs)
                + ["--capture-dir", str(captures), "--output", str(aggregate_receipt)], expected_status)
        if not audit.parse(aggregate_receipt.read_bytes(), 65536)["aggregate_match"]:
            raise RuntimeError("unexpected aggregate discrepancy")
        inputs["trade-evidence"] = evidence
        receipt = root / "identity.json"
        checked(python_command("review_spot_trade_identities.py", inputs)
                + ["--capture-dir", str(captures), "--output", str(receipt)], expected_status)
        review = audit.parse(receipt.read_bytes(), 65536)
        if not review["selected_trade_identity_match"] or review["matched_count"] != 1:
            raise RuntimeError("unexpected identity discrepancy")
        inputs["review"] = receipt
        message = root / "message.bin"
        command = python_command("attest_spot_trade_review.py", inputs, "prepare")
        checked(command + ["--capture-dir", str(captures), "--output", str(message)])
        key, public, signature = (root / name for name in ("key.pem", "public.pem", "signature.bin"))
        checked(["openssl", "genpkey", "-algorithm", "ED25519", "-out", str(key)])
        checked(["openssl", "pkey", "-in", str(key), "-pubout", "-out", str(public)])
        der = checked(["openssl", "pkey", "-pubin", "-in", str(public), "-outform", "DER"])
        checked(["openssl", "pkeyutl", "-sign", "-inkey", str(key), "-rawin",
                 "-in", str(message), "-out", str(signature)])
        verified = checked(python_command("attest_spot_trade_review.py", inputs, "verify")
                           + ["--capture-dir", str(captures), "--public-key", str(public),
                              "--signature", str(signature), "--signer-key-sha256", attestation.sha(der)])
        proof = audit.parse(verified, 65536)
        if (not proof["signature_verified"] or not proof["statement"]["review_replayed"]
                or proof["statement"]["oms_reported_exit_code"] != expected_status
                or proof["statement"]["external_exchange_reconciled"]):
            raise RuntimeError("unexpected verification receipt")
        # A changed capture must not validate even when the old review is retained.
        page[0]["price"] = "101"
        (captures / "BTCUSDT.json").write_bytes(audit.canonical(page))
        rejected = root / "rejected.bin"
        checked(command + ["--capture-dir", str(captures), "--output", str(rejected)], 1)
        if rejected.exists():
            raise RuntimeError("unexpected output on refusal")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "report", "evidence"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--expected-status", type=int, choices=(0, 2), required=True)
    args = parser.parse_args()
    qualify(args.selection, args.report, args.evidence, args.expected_status)
    print("offline Spot producer/reviewer/attestation qualification passed")


if __name__ == "__main__":
    sys.exit(main())
