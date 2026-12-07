"""Exact selected trade comparison tests using retained wire-shaped fixtures."""
import copy
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
import uuid

import attest_execution_export as attestation
import canary_audit as audit
import review_spot_trade_identities as review
import review_spot_trade_aggregates as aggregate
from test_review_spot_trade_aggregates import Fixture as AggregateFixture, FIRST, LAST, WINDOW


def uid(number):
    return str(uuid.UUID(int=number))


class Fixture(AggregateFixture):
    def __init__(self):
        super().__init__()
        self.report["report"]["value"]["filled_order_ids"] = [uid(11), uid(12)]
        self.evidence = {
            "schema_version": 1, "scope": review.SCOPE, "report": self.report,
            "trades": [
                {"fill_id": uid(index), "order_id": uid(order),
                 "exchange_trade_id": str(trade["id"]), "exchange_order_id": str(trade["orderId"]),
                 "instrument": {"symbol": symbol, "venue": "Binance", "asset_class": "Spot",
                                "side": "Buy" if trade["isBuyer"] else "Sell"},
                 "price": trade["price"], "quantity": trade["qty"],
                 "fee": trade["commission"], "fee_currency": trade["commissionAsset"],
                 "filled_at": WINDOW["start_inclusive"]}
                for index, (symbol, order, trade) in enumerate(
                    [(symbol, order, trade) for symbol, order in (("BTCUSDT", 11), ("ETHUSDT", 12))
                     for trade in self.pages[symbol]], 1)
            ],
        }

    def encode_all(self):
        a, b, c, pages = self.encode()
        return a, b, audit.canonical(self.evidence), c, pages

    def review(self):
        a, b, e, c, pages = self.encode_all()
        return review.compare(a, b, e, c, lambda symbol, _: pages[symbol])


class ReviewTests(unittest.TestCase):
    def test_exact_matches_and_symbol_local_trade_id(self):
        fixture = Fixture()
        receipt = fixture.review()
        self.assertTrue(receipt["selected_trade_identity_match"])
        self.assertEqual(receipt["matched_count"], 3)
        self.assertEqual(receipt["differences"], [])
        for flag in ("account_scope_independently_verified", "venue_source_authenticity_verified",
                     "venue_coverage_verified", "external_exchange_reconciled", "regulatory_certification"):
            self.assertIs(receipt[flag], False)

    def test_equal_aggregates_cannot_hide_substituted_id(self):
        fixture = Fixture()
        fixture.pages["BTCUSDT"][0]["id"] = 8
        receipt = fixture.review()
        self.assertFalse(receipt["selected_trade_identity_match"])
        self.assertEqual(receipt["oms_only_count"], 1)
        self.assertEqual(receipt["venue_only_count"], 1)
        self.assertEqual(receipt["matched_count"], 2)
        a, b, _, c, pages = fixture.encode_all()
        self.assertTrue(aggregate.compare(a, b, c, lambda s, _: pages[s])["aggregate_match"])

    def test_each_field_difference(self):
        for field, value, expected in (
            ("orderId", 99, "exchange_order_id"), ("price", "101", "price"),
            ("qty", "0.124", "quantity"), ("commission", "0.0002", "fee"),
            ("commissionAsset", "USDT", "fee_asset"), ("time", FIRST+1, "time_ms"),
            ("isBuyer", False, "side"),
        ):
            with self.subTest(field=field):
                fixture = Fixture()
                fixture.pages["BTCUSDT"][0][field] = value
                receipt = fixture.review()
                self.assertEqual(receipt["changed_count"], 1)
                self.assertEqual([r["field"] for r in receipt["differences"][0]["differences"]], [expected])

    def test_offsetting_economics_still_detected(self):
        fixture = Fixture()
        fixture.pages["BTCUSDT"][0]["qty"] = "0.124"
        fixture.pages["BTCUSDT"][1]["qty"] = "0.126"
        fixture.pages["BTCUSDT"][0]["commission"] = "0"
        fixture.pages["BTCUSDT"][1]["commission"] = "0.0002"
        a, b, _, c, pages = fixture.encode_all()
        self.assertTrue(aggregate.compare(a, b, c, lambda s, _: pages[s])["aggregate_match"])
        self.assertEqual(fixture.review()["changed_count"], 2)

    def test_exact_decimal_equivalence_and_zero_fee_convention(self):
        fixture = Fixture()
        fixture.pages["BTCUSDT"][0]["qty"] = "0.125000"
        fixture.pages["BTCUSDT"][0]["price"] = "100.0"
        fixture.pages["BTCUSDT"][0]["commission"] = "0.0001000"
        self.assertTrue(fixture.review()["selected_trade_identity_match"])
        fixture.pages["BTCUSDT"][0]["commission"] = "0"
        fixture.pages["BTCUSDT"][0]["commissionAsset"] = "ETH"
        fixture.evidence["trades"][0]["fee"] = "0"
        fixture.evidence["trades"][0]["fee_currency"] = None
        fixture.report["report"]["value"]["amounts"]["fees_by_asset"]["BNB"] = "0.0001"
        self.assertTrue(fixture.review()["selected_trade_identity_match"])

    def test_local_projection_admission(self):
        for change in (
            lambda e: e.update(schema_version=True),
            lambda e: e.update(scope="other"),
            lambda e: e.update(report=copy.deepcopy(e["report"]) | {"schema_version": True}),
            lambda e: e["trades"].reverse(),
            lambda e: e["trades"].pop(),
            lambda e: e["trades"][0].update(fill_id=uid(99)),
            lambda e: e["trades"][0].update(order_id=uid(99)),
            lambda e: e["trades"][0].update(exchange_trade_id="01"),
            lambda e: e["trades"][0].update(exchange_trade_id="2"),
            lambda e: e["trades"][0].update(exchange_order_id="43"),
            lambda e: e["trades"][0].update(price="0"),
            lambda e: e["trades"][0].update(quantity="0.126"),
            lambda e: e["trades"][0].update(fee_currency=None),
            lambda e: e["trades"][0].update(fee="0"),
            lambda e: e["trades"][0].update(filled_at=WINDOW["end_exclusive"]),
            lambda e: e["trades"][0].update(filled_at="2026-12-07T00:00:00.000001Z"),
            lambda e: e["trades"][0]["instrument"].update(asset_class="Perpetual"),
        ):
            fixture = Fixture()
            change(fixture.evidence)
            with self.assertRaises(ValueError):
                fixture.review()

    def test_order_identity_bijection(self):
        fixture = Fixture()
        fixture.evidence["trades"][0]["order_id"] = uid(13)
        fixture.report["report"]["value"]["filled_order_ids"] = [uid(11), uid(12), uid(13)]
        with self.assertRaises(ValueError):
            fixture.review()

    def test_unpinned_journal_and_capture_failure(self):
        fixture = Fixture()
        del fixture.selection["expected_journal_sha256"]
        with self.assertRaises(ValueError):
            fixture.review()
        fixture = Fixture()
        a, b, e, c, pages = fixture.encode_all()
        with self.assertRaises(ValueError):
            review.compare(a, b, e, c, lambda s, _: pages[s] + b" ")
        fixture.pages["BTCUSDT"].append(copy.deepcopy(fixture.pages["BTCUSDT"][0]))
        with self.assertRaises(ValueError):
            fixture.review()

    def test_warning_and_empty_scope(self):
        fixture = Fixture()
        body = fixture.report["report"]["value"]
        body["snapshot_reconciled"] = False
        body["snapshot_exceptions"] = [{"code": "persisted_reservation_breach"}]
        receipt = fixture.review()
        self.assertEqual(receipt["oms_reported_exit_code"], 2)
        self.assertTrue(receipt["selected_trade_identity_match"])
        body["fill_ids"] = []
        body["filled_order_ids"] = []
        body["amounts"] = {"quantities": [], "fees_by_asset": {}}
        fixture.evidence["trades"] = []
        fixture.pages = {"BTCUSDT": [], "ETHUSDT": []}
        receipt = fixture.review()
        self.assertEqual(receipt["matched_count"], 0)
        self.assertFalse(receipt["venue_coverage_verified"])


class CliTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.captures = self.root / "captures"
        self.captures.mkdir()
        self.output = self.root / "review.json"

    def command(self, fixture):
        a, b, e, c, pages = fixture.encode_all()
        command = ["python3", "-B", str(Path(review.__file__))]
        for name, raw in (("selection", a), ("report", b), ("trade-evidence", e), ("manifest", c)):
            path = self.root / (name + ".json")
            path.write_bytes(raw)
            command += ["--" + name, str(path), "--" + name + "-sha256", attestation.sha(raw)]
        for symbol, raw in pages.items():
            (self.captures / (symbol + ".json")).write_bytes(raw)
        return command + ["--capture-dir", str(self.captures), "--output", str(self.output)]

    def invoke(self, command):
        return subprocess.run(command, capture_output=True, timeout=10)

    def test_cli_match_difference_and_warning_exit_status(self):
        fixture = Fixture()
        command = self.command(fixture)
        result = self.invoke(command)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.stat().st_mode & 0o777, 0o600)
        before = self.output.read_bytes()
        self.assertEqual(self.invoke(command).returncode, 1)
        self.assertEqual(self.output.read_bytes(), before)
        self.output.unlink()
        fixture.pages["BTCUSDT"][0]["id"] = 99
        self.assertEqual(self.invoke(self.command(fixture)).returncode, 2)
        self.assertFalse(json.loads(self.output.read_bytes())["selected_trade_identity_match"])
        self.output.unlink()
        fixture = Fixture()
        fixture.report["report"]["value"]["snapshot_reconciled"] = False
        fixture.report["report"]["value"]["snapshot_exceptions"] = [{"code": "persisted_reservation_breach"}]
        self.assertEqual(self.invoke(self.command(fixture)).returncode, 2)
        self.assertTrue(json.loads(self.output.read_bytes())["selected_trade_identity_match"])

    def test_tampered_and_symlink_inputs_refuse(self):
        for name in ("selection", "report", "trade-evidence", "manifest"):
            command = self.command(Fixture())
            path = self.root / (name + ".json")
            raw = path.read_bytes()
            path.write_bytes(raw + b" ")
            result = self.invoke(command)
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stderr, b"Spot trade identity review refused\n")
            self.assertFalse(self.output.exists())
        command = self.command(Fixture())
        path = self.root / "trade-evidence.json"
        target = self.root / "actual.json"
        path.rename(target)
        path.symlink_to(target)
        self.assertEqual(self.invoke(command).returncode, 1)
        self.assertFalse(self.output.exists())


if __name__ == "__main__":
    unittest.main()
