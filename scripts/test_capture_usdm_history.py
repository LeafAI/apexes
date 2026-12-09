import hashlib
import hmac
import http.server
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import attest_execution_export as attestation
import canary_audit as audit
import capture_usdm_history as capture
import review_spot_trade_aggregates as aggregate
import review_spot_trade_identities as identities
import review_usdm_income as income_review
import review_usdm_trade_evidence as trade_review

FIRST = 1796601600000
LAST = 1796688000000
START = "2026-12-07T00:00:00Z"
END = "2026-12-08T00:00:00Z"
DB = "1" * 64
KEY = "TestUsdmCaptureKey123456"
SECRET = "TestUsdmCaptureSecret654321"
SCOPE = "c" * 64


def write(path, value):
    raw = audit.canonical(value)
    path.write_bytes(raw)
    return raw, attestation.sha(raw)


def base_fixtures(root):
    order_id = "11111111-1111-4111-8111-111111111111"
    fill_id = "22222222-2222-4222-8222-222222222222"
    window_report_val = {
        "schema_version": 1,
        "scope": attestation.WINDOW_SCOPE,
        "database": "apexes_test",
        "schema": "public",
        "window": {"start_inclusive": START, "end_exclusive": END},
        "snapshot_journal_sha256": "a" * 64,
        "snapshot_reconciled": True,
        "snapshot_order_count": 1,
        "snapshot_fill_count": 1,
        "snapshot_refusal_count": 0,
        "snapshot_exceptions": [],
        "snapshot_reservation_breaches": [],
        "created_order_ids": [order_id],
        "fill_ids": [fill_id],
        "filled_order_ids": [order_id],
        "risk_refusals": [],
        "risk_refusal_counts_by_code": [],
        "amounts": {
            "quantities": [{
                "instrument": {"venue": "Binance", "asset_class": "Perpetual", "symbol": "BTCUSDT", "side": "Buy"},
                "fill_count": 1,
                "quantity": "2",
            }],
            "fees_by_asset": {"USDT": "0.01"},
        },
    }
    report = {
        "schema_version": 1,
        "database_identity_sha256": DB,
        "report": {"kind": "window", "value": window_report_val},
    }
    trade_evidence = {
        "schema_version": 1,
        "scope": identities.SCOPE,
        "report": report,
        "trades": [{
            "fill_id": fill_id,
            "order_id": order_id,
            "exchange_trade_id": "456",
            "exchange_order_id": "43",
            "instrument": {"venue": "Binance", "asset_class": "Perpetual", "symbol": "BTCUSDT", "side": "Buy"},
            "price": "100",
            "quantity": "2",
            "fee": "0.01",
            "fee_currency": "USDT",
            "filled_at": "2026-12-07T00:01:00Z",
        }],
    }
    selection = {
        "schema_version": 1,
        "database_identity_sha256": DB,
        "expected_journal_sha256": "a" * 64,
        "window": {"start_inclusive": START, "end_exclusive": END},
    }
    contracts = {
        "schema_version": 1,
        "kind": trade_review.KIND,
        "account_scope_sha256": SCOPE,
        "database_identity_sha256": DB,
        "journal_sha256": "a" * 64,
        "window": {"start_inclusive": START, "end_exclusive": END},
        "contracts": [{
            "symbol": "BTCUSDT",
            "base_asset": "BTC",
            "quote_asset": "USDT",
            "multiplier": "1",
            "position_mode": "one_way",
        }],
    }
    config = {
        "schema_version": 1,
        "network": "demo",
        "account_scope_sha256": SCOPE,
        "api_key_sha256": capture.credential_digest("demo", KEY),
        "symbols": ["BTCUSDT"],
        "window": {"start_inclusive": START, "end_exclusive": END},
    }
    paths = {}
    for name, value in (
        ("selection", selection),
        ("report", report),
        ("trade_evidence", trade_evidence),
        ("contracts", contracts),
        ("config", config),
    ):
        p = root / f"{name}.json"
        _, digest = write(p, value)
        paths[name] = (p, digest)
    return paths


class CaptureTests(unittest.TestCase):
    def test_bad_config_and_pin_mismatch_fail_before_requests(self):
        with tempfile.TemporaryDirectory(prefix="apx-usdm-cap-") as d:
            root = Path(d)
            root.chmod(0o700)
            in_dir = root / "in"
            in_dir.mkdir()
            in_dir.chmod(0o700)
            paths = base_fixtures(in_dir)
            calls = []

            class GuardClient:
                def __init__(self, *args):
                    calls.append(args)

            bad_cfg = in_dir / "bad_cfg.json"
            _, bad_sha = write(bad_cfg, {
                "schema_version": 1,
                "network": "testnet",
                "account_scope_sha256": SCOPE,
                "api_key_sha256": capture.credential_digest("demo", KEY),
                "symbols": ["BTCUSDT"],
                "window": {"start_inclusive": START, "end_exclusive": END},
            })
            args = capture.argparse.Namespace(
                selection=paths["selection"][0], selection_sha256=paths["selection"][1],
                report=paths["report"][0], report_sha256=paths["report"][1],
                config=bad_cfg, config_sha256=bad_sha,
                trade_evidence=None, trade_evidence_sha256=None,
                contracts=None, contracts_sha256=None,
                output_dir=root / "out",
            )
            env = {capture.KEY_ENV: KEY, capture.SECRET_ENV: SECRET}
            with self.assertRaisesRegex(ValueError, "unsupported capture network"):
                capture.run(args, environment=env, client_factory=GuardClient)
            self.assertEqual(calls, [])

            args.config, args.config_sha256 = paths["config"]
            with self.assertRaisesRegex(ValueError, "credential selection mismatch"):
                capture.run(args, environment={capture.KEY_ENV: "WrongKey1234567890", capture.SECRET_ENV: SECRET},
                            client_factory=GuardClient)
            self.assertEqual(calls, [])

    def test_end_to_end_interoperates_with_usdm_trade_and_income_reviewers(self):
        with tempfile.TemporaryDirectory(prefix="apx-usdm-cap-") as d:
            root = Path(d)
            root.chmod(0o700)
            in_dir = root / "in"
            in_dir.mkdir()
            in_dir.chmod(0o700)
            paths = base_fixtures(in_dir)
            trade_row = {
                "symbol": "BTCUSDT", "id": 456, "orderId": 43, "side": "BUY",
                "positionSide": "BOTH", "price": "100", "qty": "2",
                "quoteQty": "200", "commission": "0.01", "commissionAsset": "USDT",
                "realizedPnl": "-0.25", "time": FIRST + 60000, "buyer": True, "maker": False,
            }
            income_rows = [
                {"symbol": "BTCUSDT", "incomeType": kind, "income": amount,
                 "asset": "USDT", "info": "demo", "time": FIRST + 60000,
                 "tranId": tx, "tradeId": tid}
                for kind, amount, tx, tid in (
                    ("COMMISSION", "-0.01", 1, "456"),
                    ("REALIZED_PNL", "-0.25", 2, "456"),
                    ("FUNDING_FEE", "0.125", 3, ""),
                )
            ]

            class FakeClient:
                def __init__(self, network, api_key, secret):
                    self.network = network
                    self.requests = []

                def trades(self, symbol, first, last):
                    self.requests.append(("trades", symbol, first, last))
                    return audit.canonical([trade_row])

                def income(self, first, last):
                    self.requests.append(("income", first, last))
                    return audit.canonical(income_rows)

            out_dir = root / "capture-out"
            args = capture.argparse.Namespace(
                selection=paths["selection"][0], selection_sha256=paths["selection"][1],
                report=paths["report"][0], report_sha256=paths["report"][1],
                config=paths["config"][0], config_sha256=paths["config"][1],
                trade_evidence=paths["trade_evidence"][0], trade_evidence_sha256=paths["trade_evidence"][1],
                contracts=paths["contracts"][0], contracts_sha256=paths["contracts"][1],
                output_dir=out_dir,
            )
            env = {capture.KEY_ENV: KEY, capture.SECRET_ENV: SECRET}
            self.assertEqual(capture.run(args, environment=env, client_factory=FakeClient), 0)
            self.assertTrue((out_dir / "manifest.json").is_file())
            self.assertTrue((out_dir / "income-manifest.json").is_file())
            self.assertTrue((out_dir / "capture-receipt.json").is_file())

            # Verify manifest interoperates with review_usdm_trade_evidence
            manifest_raw = (out_dir / "manifest.json").read_bytes()
            trade_receipt = root / "trade-receipt.json"
            rc = trade_review.main([
                "--selection", str(paths["selection"][0]), "--selection-sha256", paths["selection"][1],
                "--report", str(paths["report"][0]), "--report-sha256", paths["report"][1],
                "--trade-evidence", str(paths["trade_evidence"][0]), "--trade-evidence-sha256", paths["trade_evidence"][1],
                "--manifest", str(out_dir / "manifest.json"), "--manifest-sha256", attestation.sha(manifest_raw),
                "--contracts", str(paths["contracts"][0]), "--contracts-sha256", paths["contracts"][1],
                "--capture-dir", str(out_dir), "--output", str(trade_receipt),
            ])
            self.assertEqual(rc, 0)

            # Verify income-manifest interoperates with review_usdm_income
            income_raw = (out_dir / "income-manifest.json").read_bytes()
            inc_receipt = root / "income-receipt.json"
            rc2 = income_review.main([
                "--selection", str(paths["selection"][0]), "--selection-sha256", paths["selection"][1],
                "--report", str(paths["report"][0]), "--report-sha256", paths["report"][1],
                "--trade-evidence", str(paths["trade_evidence"][0]), "--trade-evidence-sha256", paths["trade_evidence"][1],
                "--manifest", str(out_dir / "manifest.json"), "--manifest-sha256", attestation.sha(manifest_raw),
                "--contracts", str(paths["contracts"][0]), "--contracts-sha256", paths["contracts"][1],
                "--income-manifest", str(out_dir / "income-manifest.json"),
                "--income-manifest-sha256", attestation.sha(income_raw),
                "--capture-dir", str(out_dir), "--income-dir", str(out_dir),
                "--output", str(inc_receipt),
            ])
            self.assertEqual(rc2, 0)

    def test_saturated_page_bisection_for_trades_and_income(self):
        with tempfile.TemporaryDirectory(prefix="apx-usdm-bisect-") as d:
            root = Path(d)
            root.chmod(0o700)
            in_dir = root / "in"
            in_dir.mkdir()
            in_dir.chmod(0o700)
            paths = base_fixtures(in_dir)
            cfg_path = in_dir / "cfg.json"
            _, cfg_sha = write(cfg_path, {
                "schema_version": 1,
                "network": "demo",
                "account_scope_sha256": SCOPE,
                "api_key_sha256": capture.credential_digest("demo", KEY),
                "symbols": ["BTCUSDT"],
                "window": {"start_inclusive": START, "end_exclusive": END},
                "partition_saturated_pages": True,
            })

            mid = FIRST + (LAST - FIRST) // 2

            class SaturatedClient:
                def __init__(self, *args):
                    pass

                def trades(self, symbol, first, last):
                    if first == FIRST and last == LAST:
                        return audit.canonical([{
                            "symbol": "BTCUSDT", "id": 1000 + i, "orderId": 43, "side": "BUY",
                            "positionSide": "BOTH", "price": "100", "qty": "1",
                            "quoteQty": "100", "commission": "0.01", "commissionAsset": "USDT",
                            "realizedPnl": "0", "time": FIRST + i, "buyer": True, "maker": False,
                        } for i in range(aggregate.PAGE_LIMIT)])
                    if first == FIRST and last == mid:
                        return audit.canonical([{
                            "symbol": "BTCUSDT", "id": 456, "orderId": 43, "side": "BUY",
                            "positionSide": "BOTH", "price": "100", "qty": "2",
                            "quoteQty": "200", "commission": "0.01", "commissionAsset": "USDT",
                            "realizedPnl": "-0.25", "time": FIRST + 10, "buyer": True, "maker": False,
                        }])
                    return audit.canonical([])

                def income(self, first, last):
                    if first == FIRST and last == LAST:
                        return audit.canonical([{
                            "symbol": "BTCUSDT", "incomeType": "COMMISSION", "income": "-0.01",
                            "asset": "USDT", "info": "demo", "time": FIRST + i,
                            "tranId": 1000 + i, "tradeId": "456",
                        } for i in range(aggregate.PAGE_LIMIT)])
                    return audit.canonical([])

            out_dir = root / "bisect-out"
            args = capture.argparse.Namespace(
                selection=paths["selection"][0], selection_sha256=paths["selection"][1],
                report=paths["report"][0], report_sha256=paths["report"][1],
                config=cfg_path, config_sha256=cfg_sha,
                trade_evidence=paths["trade_evidence"][0], trade_evidence_sha256=paths["trade_evidence"][1],
                contracts=paths["contracts"][0], contracts_sha256=paths["contracts"][1],
                output_dir=out_dir,
            )
            env = {capture.KEY_ENV: KEY, capture.SECRET_ENV: SECRET}
            self.assertEqual(capture.run(args, environment=env, client_factory=SaturatedClient), 0)
            manifest = json.loads((out_dir / "manifest.json").read_text())
            self.assertEqual(manifest["schema_version"], 2)
            self.assertEqual(len(manifest["captures"]), 2)
            inc_manifest = json.loads((out_dir / "income-manifest.json").read_text())
            self.assertEqual(len(inc_manifest["captures"]), 2)
            self.assertEqual(inc_manifest["captures"][0]["end_time_ms_inclusive"] + 1,
                             inc_manifest["captures"][1]["start_time_ms"])


class TransportTests(unittest.TestCase):
    def test_fixed_hosts_and_http_error_redaction(self):
        self.assertEqual(capture.HOSTS, {
            "mainnet": "https://fapi.binance.com",
            "demo": "https://demo-fapi.binance.com",
        })
        client = capture.Client("demo", KEY, SECRET)
        with self.assertRaisesRegex(ValueError, "unsupported request"):
            client.get("/fapi/v1/order", authenticated=True)

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == "/fapi/v1/time":
                    body = json.dumps({"serverTime": LAST + 1000}).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    body = b'{"code":-2015,"msg":"secret leaked"}'
                    self.send_response(401)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            client.host = f"http://127.0.0.1:{server.server_port}"
            self.assertEqual(client.server_time(), LAST + 1000)
            with self.assertRaises(ValueError) as ctx:
                client.trades("BTCUSDT", FIRST, LAST)
            self.assertEqual(str(ctx.exception), "venue HTTP refusal")
            self.assertNotIn(KEY, str(ctx.exception))
            self.assertNotIn("secret leaked", str(ctx.exception))
        finally:
            server.shutdown()
            server.server_close()

    def test_future_interval_refused_before_signed_call(self):
        client = capture.Client("demo", KEY, SECRET)
        client.server_time = lambda: FIRST
        with self.assertRaisesRegex(ValueError, "capture interval not yet closed"):
            client.trades("BTCUSDT", FIRST, LAST)


if __name__ == "__main__":
    unittest.main()
