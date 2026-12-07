"""Offline exact aggregate review using the Spot myTrades wire shape."""
import copy
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
import uuid

import attest_execution_export as attestation
import canary_audit as audit
import review_spot_trade_aggregates as review
from test_attest_execution_export import report, selection

WINDOW = {"start_inclusive": "2026-12-07T00:00:00Z",
          "end_exclusive": "2026-12-07T00:00:01Z"}
FIRST, LAST = review.window_ms(WINDOW)


def trade(symbol="BTCUSDT", number=1, buyer=True, qty="0.125", fee="0.0001", fee_asset="BNB"):
    return {"symbol": symbol, "id": number, "orderId": 42, "orderListId": -1,
            "price": "100", "qty": qty, "quoteQty": "12.5", "commission": fee,
            "commissionAsset": fee_asset, "time": FIRST, "isBuyer": buyer,
            "isMaker": False, "isBestMatch": True}


def quantity_row(symbol, side, count, qty):
    return {"instrument": {"venue": "Binance", "asset_class": "Spot",
                           "symbol": symbol, "side": side}, "fill_count": count,
            "quantity": qty}


class Fixture:
    def __init__(self):
        self.selection = selection(WINDOW)
        self.report = report(WINDOW)
        body = self.report["report"]["value"]
        body["snapshot_fill_count"] = 3
        body["fill_ids"] = [str(uuid.UUID(int=i)) for i in (1, 2, 3)]
        body["amounts"] = {"quantities": [
            quantity_row("BTCUSDT", "Buy", 2, "0.250"),
            quantity_row("ETHUSDT", "Sell", 1, "0.125")],
            "fees_by_asset": {"BNB": "0.0002", "USDT": "0.2"}}
        self.pages = {"BTCUSDT": [trade(), trade(number=2)],
                      "ETHUSDT": [trade(symbol="ETHUSDT", buyer=False, fee="0.2", fee_asset="USDT")]}
        self.m = None

    def encode(self):
        selected, exported = audit.canonical(self.selection), audit.canonical(self.report)
        statement = attestation.validate_export(selected, exported)
        pages = {symbol: audit.canonical(page) for symbol, page in self.pages.items()}
        manifest = {"schema_version": 1, "kind": "binance_spot_mytrades_selection",
                    "account_scope_sha256": "c"*64, "window": WINDOW,
                    **{key: statement[key] for key in (
                        "database_identity_sha256", "journal_sha256", "report_sha256", "selection_sha256")},
                    "captures": [{"symbol": symbol, "endpoint": "/api/v3/myTrades",
                                  "start_time_ms": FIRST, "end_time_ms_inclusive": LAST-1,
                                  "limit": 1000, "response_sha256": attestation.sha(raw)}
                                 for symbol, raw in pages.items()]}
        if self.m:
            self.m(manifest)
        return selected, exported, audit.canonical(manifest), pages

    def review(self):
        a, b, c, pages = self.encode()
        return review.compare(a, b, c, lambda symbol, pin: pages[symbol])


class ReviewTests(unittest.TestCase):
    def test_exact_totals_and_explicit_nonclaims(self):
        receipt = Fixture().review()
        self.assertTrue(receipt["aggregate_match"])
        self.assertEqual(receipt["quantities"][0]["oms_quantity"], "0.25")
        self.assertEqual(receipt["quantities"][0]["venue_trade_count"], 2)
        self.assertEqual(receipt["native_fees"][0]["asset"], "BNB")
        for flag in ("per_trade_identity_reconciled", "account_scope_independently_verified",
                     "venue_source_authenticity_verified", "venue_coverage_verified",
                     "external_exchange_reconciled", "regulatory_certification"):
            self.assertIs(receipt[flag], False)

    def test_missing_extra_count_and_asset_differences(self):
        fixture = Fixture()
        fixture.pages["BTCUSDT"] = [trade(qty="0.250", fee="0.0002")]
        fixture.pages["ETHUSDT"][0]["commissionAsset"] = "ETH"
        result = fixture.review()
        self.assertFalse(result["aggregate_match"])
        self.assertEqual(result["quantities"][0]["quantity_delta_oms_minus_venue"], "0")
        self.assertFalse(result["quantities"][0]["matched"])
        self.assertEqual({row["asset"] for row in result["native_fees"]}, {"BNB", "ETH", "USDT"})
        fixture.pages["ETHUSDT"] = []
        result = fixture.review()
        self.assertEqual(result["quantities"][1]["quantity_delta_oms_minus_venue"], "0.125")

    def test_venue_only_side_and_zero_fee(self):
        fixture = Fixture()
        fixture.pages["BTCUSDT"].append(trade(number=3, buyer=False, fee="0"))
        result = fixture.review()
        row = next(row for row in result["quantities"] if row["side"] == "Sell" and row["symbol"] == "BTCUSDT")
        self.assertEqual(row["oms_fill_count"], 0)
        self.assertEqual(row["quantity_delta_oms_minus_venue"], "-0.125")
        self.assertEqual(len(result["native_fees"]), 2)

    def test_exact_fixed_point_arithmetic_without_rounding(self):
        value = "0.0000000000000000000000000001"
        self.assertEqual(review.quantity(value), 1)
        self.assertEqual(review.decimal_text(-1), "-" + value)
        self.assertEqual(review.decimal_text(review.quantity("79228162514264337593543950335")), "79228162514264337593543950335")
        for invalid in ("-1", "NaN", "1e-8", "1.", "01", " 1", "79228162514264337593543950336",
                        "0.00000000000000000000000000001", 1):
            with self.assertRaises(ValueError, msg=invalid):
                review.quantity(invalid)

    def test_half_open_window_and_submillisecond_refusal(self):
        fixture = Fixture()
        fixture.pages["BTCUSDT"][0]["time"] = LAST - 1
        self.assertTrue(fixture.review()["aggregate_match"])
        fixture.pages["BTCUSDT"][0]["time"] = LAST
        with self.assertRaises(ValueError):
            fixture.review()
        for window in (
            {"start_inclusive": "2026-12-07T00:00:00.000000001Z", "end_exclusive": WINDOW["end_exclusive"]},
            {"start_inclusive": WINDOW["start_inclusive"], "end_exclusive": "2026-12-09T00:00:00Z"},
        ):
            with self.assertRaises(ValueError):
                review.window_ms(window)

    def test_invalid_wire_shape_symbol_duplicate_id_and_saturated_page(self):
        for change in (
            lambda rows: rows.append(copy.deepcopy(rows[0])),
            lambda rows: rows[0].update(symbol="ETHUSDT"),
            lambda rows: rows[0].update(isBuyer=1),
            lambda rows: rows[0].update(qty="0"),
            lambda rows: rows[0].update(commission="-0.01"),
            lambda rows: rows[0].update(id=True),
            lambda rows: rows[0].update(extra=True),
            lambda rows: rows.extend(trade(number=i) for i in range(3, 1001)),
        ):
            fixture = Fixture()
            change(fixture.pages["BTCUSDT"])
            with self.assertRaises(ValueError):
                fixture.review()

    def test_scope_and_query_binding(self):
        for change in (
            lambda m: m.update(journal_sha256="0"*64),
            lambda m: m.update(database_identity_sha256="0"*64),
            lambda m: m.update(report_sha256="0"*64),
            lambda m: m.update(selection_sha256="0"*64),
            lambda m: m.update(account_scope_sha256="not-pinned"),
            lambda m: m["captures"][0].update(endpoint="/fapi/v1/userTrades"),
            lambda m: m["captures"][0].update(end_time_ms_inclusive=LAST),
            lambda m: m["captures"][0].update(limit=500),
            lambda m: m["captures"][0].update(symbol="../BTCUSDT"),
            lambda m: m["captures"].append(m["captures"][0]),
        ):
            fixture = Fixture()
            fixture.m = change
            with self.assertRaises(ValueError):
                fixture.review()
        fixture = Fixture()
        del fixture.pages["ETHUSDT"]
        with self.assertRaises(ValueError):
            fixture.review()

    def test_unavailable_or_mixed_oms_scope_never_matches(self):
        for change in (
            lambda body: body.update(amounts=None),
            lambda body: body["amounts"]["quantities"][0]["instrument"].update(asset_class="Perpetual"),
            lambda body: body["amounts"]["quantities"][0]["instrument"].update(venue="Okx"),
            lambda body: body["amounts"]["quantities"][0].update(fill_count=1),
            lambda body: body["amounts"]["quantities"][0].update(quantity="0"),
            lambda body: body["amounts"]["quantities"].append(body["amounts"]["quantities"][0]),
            lambda body: body["fill_ids"].__setitem__(0, body["fill_ids"][1]),
        ):
            fixture = Fixture()
            change(fixture.report["report"]["value"])
            with self.assertRaises(ValueError):
                fixture.review()

    def test_warning_report_preserves_status_even_if_totals_match(self):
        fixture = Fixture()
        body = fixture.report["report"]["value"]
        body["snapshot_reconciled"] = False
        body["snapshot_exceptions"] = [{"code": "persisted_reservation_breach"}]
        result = fixture.review()
        self.assertTrue(result["aggregate_match"])
        self.assertEqual(result["oms_reported_exit_code"], 2)

    def test_page_digest_is_rechecked_even_with_injected_loader(self):
        a, b, c, pages = Fixture().encode()
        with self.assertRaises(ValueError):
            review.compare(a, b, c, lambda symbol, pin: pages[symbol] + b" ")


class CliTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.capture_dir = self.root / "captures"
        self.capture_dir.mkdir()
        self.output = self.root / "review.json"

    def command(self, fixture):
        a, b, c, pages = fixture.encode()
        command = ["python3", "-B", str(Path(review.__file__))]
        for name, raw in (("selection", a), ("report", b), ("manifest", c)):
            path = self.root / (name + ".json")
            path.write_bytes(raw)
            command += ["--" + name, str(path), "--" + name + "-sha256", attestation.sha(raw)]
        for symbol, raw in pages.items():
            (self.capture_dir / (symbol + ".json")).write_bytes(raw)
        return command + ["--capture-dir", str(self.capture_dir), "--output", str(self.output)]

    def test_real_cli_match_mismatch_and_private_exclusive_receipt(self):
        command = self.command(Fixture())
        result = subprocess.run(command, capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.stat().st_mode & 0o777, 0o600)
        original = self.output.read_bytes()
        self.assertTrue(json.loads(original)["aggregate_match"])
        self.assertEqual(subprocess.run(command, capture_output=True, timeout=10).returncode, 1)
        self.assertEqual(self.output.read_bytes(), original)
        self.output.unlink()
        fixture = Fixture()
        fixture.pages["ETHUSDT"] = []
        result = subprocess.run(self.command(fixture), capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertFalse(json.loads(self.output.read_bytes())["aggregate_match"])

    def test_warning_status_cli_exit_two(self):
        fixture = Fixture()
        body = fixture.report["report"]["value"]
        body["snapshot_reconciled"] = False
        body["snapshot_exceptions"] = [{"code": "persisted_reservation_breach"}]
        result = subprocess.run(self.command(fixture), capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertTrue(json.loads(self.output.read_bytes())["aggregate_match"])

    def test_missing_tampered_and_symlink_capture_fail_without_receipt(self):
        for kind in ("missing", "tampered", "symlink"):
            command = self.command(Fixture())
            path = self.capture_dir / "BTCUSDT.json"
            raw = path.read_bytes()
            path.unlink()
            if kind == "tampered":
                path.write_bytes(raw + b" ")
            elif kind == "symlink":
                other = self.root / "actual.json"
                other.write_bytes(raw)
                path.symlink_to(other)
            result = subprocess.run(command, capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stdout, b"")
            self.assertEqual(result.stderr, b"Spot aggregate review refused\n")
            self.assertFalse(self.output.exists())
            if path.is_symlink():
                path.unlink()


if __name__ == "__main__":
    unittest.main()
