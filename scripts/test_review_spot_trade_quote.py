"""Exact quote reconciliation: pinned scope, wire amount and modeled arithmetic."""
import copy
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import attest_execution_export as attest
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_spot_trade_quote as quote
import test_review_spot_trade_aggregates as agg_fixture
import test_review_spot_trade_identities as fixtures


class Fixture(fixtures.Fixture):
    def __init__(self):
        super().__init__()
        self.pairs = [
            {"symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT"},
            {"symbol": "ETHUSDT", "base_asset": "ETH", "quote_asset": "USDT"},
        ]
        self.change_mapping = lambda value: None

    def inputs(self):
        a, b, e, c, pages = self.encode_all()
        statement = attest.validate_export(a, b)
        manifest = aggregate.manifest(c, statement)
        mapping = {"schema_version": 1, "kind": quote.KIND,
                   "account_scope_sha256": manifest["account_scope_sha256"],
                   "database_identity_sha256": statement["database_identity_sha256"],
                   "journal_sha256": statement["journal_sha256"],
                   "window": statement["window"], "pairs": self.pairs}
        self.change_mapping(mapping)
        return a, b, e, c, audit.canonical(mapping), pages

    def review(self):
        a, b, e, c, m, pages = self.inputs()
        return quote.compare(a, b, e, c, m, lambda symbol, _: pages[symbol])

    def change_pair(self, old, new, base, currency):
        self.pages[new] = self.pages.pop(old)
        for row in self.pages[new]:
            row["symbol"] = new
        for row in self.evidence["trades"]:
            if row["instrument"]["symbol"] == old:
                row["instrument"]["symbol"] = new
        for row in self.report["report"]["value"]["amounts"]["quantities"]:
            if row["instrument"]["symbol"] == old:
                row["instrument"]["symbol"] = new
        self.pairs = sorted([
            {"symbol": new, "base_asset": base, "quote_asset": currency}
            if row["symbol"] == old else row for row in self.pairs
        ], key=lambda row: row["symbol"])


class QuoteTests(unittest.TestCase):
    def test_exact_gross_turnover_and_fees_stay_separate(self):
        f = Fixture()
        r = f.review()
        self.assertTrue(r["selected_trade_quote_match"])
        self.assertTrue(r["selected_trade_identity_match"])
        self.assertEqual(r["fully_matched_trade_count"], 3)
        self.assertEqual(r["trade_differences"], [])
        buy, sell = r["gross_quote_by_asset_side"]
        self.assertEqual((buy["quote_asset"], buy["side"]), ("USDT", "Buy"))
        self.assertEqual(buy["oms_modeled_gross_quote"], "25")
        self.assertEqual(buy["venue_retained_gross_quote"], "25")
        self.assertEqual(sell["venue_retained_gross_quote"], "12.5")
        self.assertEqual(r["native_fees"], [
            {"asset": "BNB", "oms_fee": "0.0002", "venue_fee": "0.0002", "matched": True},
            {"asset": "USDT", "oms_fee": "0.2", "venue_fee": "0.2", "matched": True},
        ])
        for flag in ("quote_mapping_independently_authenticated", "actual_oms_quote_debit_verified",
                     "fee_netting_applied", "fx_conversion_applied", "historical_mark_to_market_verified",
                     "external_exchange_reconciled", "regulatory_certification",
                     "account_scope_independently_verified", "venue_source_authenticity_verified",
                     "venue_coverage_verified"):
            self.assertIs(r[flag], False, flag)

    def test_offsetting_quote_differences_do_not_disappear(self):
        f = Fixture()
        f.pages["BTCUSDT"][0]["quoteQty"] = "12.49"
        f.pages["BTCUSDT"][1]["quoteQty"] = "12.51"
        r = f.review()
        self.assertTrue(r["selected_trade_identity_match"])
        self.assertFalse(r["selected_trade_quote_match"])
        self.assertEqual(r["paired_quote_difference_count"], 2)
        self.assertEqual(r["venue_modeled_quote_difference_count"], 2)
        self.assertEqual(r["fully_matched_trade_count"], 1)
        pair = r["gross_quote_by_pair_side"][0]
        self.assertTrue(pair["aggregate_retained_quote_match"])
        self.assertEqual([row["delta_oms_modeled_minus_venue_retained"] for row in r["trade_differences"]],
                         ["0.01", "-0.01"])
        self.assertEqual([row["kind"] for row in r["trade_differences"]],
                         ["quote_amount_difference", "quote_amount_difference"])

    def test_identity_change_with_equal_product_is_not_a_match(self):
        f = Fixture()
        f.pages["BTCUSDT"][0]["price"] = "200"
        f.pages["BTCUSDT"][0]["qty"] = "0.0625"
        r = f.review()
        self.assertFalse(r["selected_trade_identity_match"])
        self.assertFalse(r["selected_trade_quote_match"])
        self.assertEqual(r["identity_changed_count"], 1)
        self.assertEqual(r["paired_quote_difference_count"], 0)
        self.assertTrue(r["gross_quote_by_pair_side"][0]["aggregate_retained_quote_match"])
        self.assertEqual(r["trade_differences"][0]["kind"], "changed_trade")

    def test_unmatched_trades_are_visible_even_when_totals_match(self):
        f = Fixture()
        f.pages["BTCUSDT"][0]["id"] = 99
        r = f.review()
        self.assertEqual(r["unpaired_trade_count"], 2)
        self.assertEqual(r["oms_only_count"], 1)
        self.assertEqual(r["venue_only_count"], 1)
        self.assertTrue(r["gross_quote_by_pair_side"][0]["aggregate_retained_quote_match"])
        self.assertFalse(r["selected_trade_quote_match"])
        self.assertEqual([row["kind"] for row in r["trade_differences"]], ["oms_only", "venue_only"])
        self.assertIsNone(r["trade_differences"][0]["venue_retained_gross_quote"])
        self.assertIsNone(r["trade_differences"][1]["oms_modeled_gross_quote"])

    def test_distinct_quote_assets_and_opposing_sides_never_net(self):
        f = Fixture()
        f.change_pair("ETHUSDT", "ETHUSDC", "ETH", "USDC")
        r = f.review()
        self.assertEqual([(row["quote_asset"], row["side"], row["oms_modeled_gross_quote"])
                          for row in r["gross_quote_by_asset_side"]],
                         [("USDC", "Sell", "12.5"), ("USDT", "Buy", "25")])
        self.assertEqual(r["native_fees"][1]["asset"], "USDT")

    def test_explicit_mapping_scope_and_shape(self):
        f = Fixture()
        for key, value in (
            ("schema_version", True), ("schema_version", 2), ("kind", "unknown"),
            ("account_scope_sha256", "a"*64), ("database_identity_sha256", "f"*64),
            ("journal_sha256", "a"*64), ("window", {}),
            ("pairs", []), ("pairs", f.pairs[::-1]), ("pairs", f.pairs[:1]),
            ("pairs", f.pairs + [{"symbol": "SOLUSDT", "base_asset": "SOL", "quote_asset": "USDT"}]),
            ("pairs", [f.pairs[0], f.pairs[0]]),
            ("extra", True),
        ):
            with self.subTest(key=key, value=value):
                f.change_mapping = lambda m: m.update({key: value})
                with self.assertRaises(ValueError):
                    f.review()
        for key, value in (("base_asset", "ETH"), ("quote_asset", "USD"), ("symbol", "../BTC"),
                           ("symbol", "btcusdt"), ("base_asset", "USDT"),
                           ("base_asset", None), ("extra", True)):
            f.change_mapping = lambda m: m.update(pairs=[f.pairs[0] | {key: value}, f.pairs[1]])
            with self.subTest(key=key, value=value):
                with self.assertRaises(ValueError):
                    f.review()

    def test_exact_arithmetic_beyond_native_decimal_precision(self):
        tiny = aggregate.quantity("0.0000000000000000000000000001")
        self.assertEqual(quote.decimal_text(tiny*tiny), "0." + "0"*55 + "1")
        self.assertEqual(quote.decimal_text(-tiny*tiny), "-0." + "0"*55 + "1")
        large = aggregate.quantity("79228162514264337593543950335")
        self.assertEqual(quote.decimal_text(large*large), str((2**96-1)**2))
        f = Fixture()
        f.pages["BTCUSDT"][0]["price"] = "0.0000000000000000000000000001"
        f.pages["BTCUSDT"][0]["quoteQty"] = "0.0000000000000000000000000001"
        f.evidence["trades"][0]["price"] = f.pages["BTCUSDT"][0]["price"]
        r = f.review()
        self.assertTrue(r["selected_trade_identity_match"])
        row = r["trade_differences"][0]
        self.assertEqual(row["oms_modeled_gross_quote"], "0." + "0"*28 + "125")
        self.assertEqual(row["delta_oms_modeled_minus_venue_retained"], "-0." + "0"*28 + "875")

    def test_empty_and_warned_reports_keep_nonclaims(self):
        f = Fixture()
        body = f.report["report"]["value"]
        body["snapshot_reconciled"] = False
        body["snapshot_exceptions"] = [{"code": "persisted_reservation_breach"}]
        r = f.review()
        self.assertEqual(r["oms_reported_exit_code"], 2)
        self.assertTrue(r["selected_trade_quote_match"])
        body["fill_ids"] = []
        body["filled_order_ids"] = []
        body["amounts"] = {"quantities": [], "fees_by_asset": {}}
        f.evidence["trades"] = []
        f.pages = {symbol: [] for symbol in f.pages}
        r = f.review()
        self.assertEqual(r["fully_matched_trade_count"], 0)
        self.assertEqual(r["gross_quote_by_pair_side"], [])
        self.assertEqual(r["gross_quote_by_asset_side"], [])
        self.assertFalse(r["venue_coverage_verified"])

    def test_unavailable_native_amounts_and_malformed_quote_refuse(self):
        f = Fixture()
        f.report["report"]["value"]["amounts"] = None
        with self.assertRaises(ValueError):
            f.review()
        for invalid in ("0", "-1", "1e2", 12.5, "1."+"0"*29, str(2**96)):
            f = Fixture()
            f.pages["BTCUSDT"][0]["quoteQty"] = invalid
            with self.subTest(invalid=invalid):
                with self.assertRaises(ValueError):
                    f.review()

    def test_partitioned_capture_same_symbol_exact_scope(self):
        f = Fixture()
        a, b, e, c, m, pages = f.inputs()
        manifest = json.loads(c)
        manifest["schema_version"] = 2
        new_pages = {}
        captures = []
        for row in manifest["captures"]:
            symbol = row["symbol"]
            start, end = row["start_time_ms"], row["end_time_ms_inclusive"]
            for left, right, raw in [(start, start, pages[symbol]), (start+1, end, b"[]\n")]:
                part = row | {"start_time_ms": left, "end_time_ms_inclusive": right,
                              "response_sha256": attest.sha(raw)}
                captures.append(part)
                new_pages[aggregate.capture_key(manifest, part)] = raw
        manifest["captures"] = captures[::-1]
        r = quote.compare(a, b, e, audit.canonical(manifest), m, lambda symbol, _: new_pages[symbol])
        self.assertTrue(r["selected_trade_quote_match"])
        self.assertEqual(len(r["captures"]), 4)
        self.assertEqual(r["gross_quote_by_asset_side"], f.review()["gross_quote_by_asset_side"])

    def test_noncanonical_mapping_and_bounds(self):
        f = Fixture()
        a, b, e, c, m, pages = f.inputs()
        load = lambda symbol, _: pages[symbol]
        with self.assertRaises(ValueError):
            quote.compare(a, b, e, c, m + b" ", load)
        with patch.object(quote, "MAX_MAPPING", len(m)-1):
            with self.assertRaises(ValueError):
                quote.compare(a, b, e, c, m, load)
        with patch.object(quote, "MAX_RECEIPT", 1):
            with self.assertRaises(ValueError):
                f.review()


class CliTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.captures = self.root / "captures"
        self.captures.mkdir()
        self.output = self.root / "output.json"

    def command(self, f):
        a, b, e, c, m, pages = f.inputs()
        command = ["python3", "-B", quote.__file__]
        for name, raw in (("selection", a), ("report", b), ("trade-evidence", e),
                          ("manifest", c), ("quote-mapping", m)):
            path = self.root / (name+".json")
            path.write_bytes(raw)
            command += ["--"+name, str(path), "--"+name+"-sha256", attest.sha(raw)]
        for symbol, raw in pages.items():
            (self.captures / aggregate.capture_filename(symbol)).write_bytes(raw)
        return command + ["--capture-dir", str(self.captures), "--output", str(self.output)]

    def invoke(self, command):
        return subprocess.run(command, capture_output=True, timeout=10)

    def test_cli_match_disagreement_warn_and_existing_receipt(self):
        f = Fixture()
        command = self.command(f)
        p = self.invoke(command)
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertEqual(self.output.stat().st_mode & 0o777, 0o600)
        before = self.output.read_bytes()
        self.assertEqual(self.invoke(command).returncode, 1)
        self.assertEqual(before, self.output.read_bytes())
        self.output.unlink()
        f.pages["BTCUSDT"][0]["quoteQty"] = "12.49"
        self.assertEqual(self.invoke(self.command(f)).returncode, 2)
        self.assertFalse(json.loads(self.output.read_bytes())["selected_trade_quote_match"])
        self.output.unlink()
        f = Fixture()
        f.report["report"]["value"]["snapshot_reconciled"] = False
        f.report["report"]["value"]["snapshot_exceptions"] = [{"code": "persisted_reservation_breach"}]
        self.assertEqual(self.invoke(self.command(f)).returncode, 2)
        self.assertTrue(json.loads(self.output.read_bytes())["selected_trade_quote_match"])

    def test_changed_pins_and_aliases_refuse_without_output(self):
        for name in ("selection", "report", "trade-evidence", "manifest", "quote-mapping"):
            cmd = self.command(Fixture())
            p = self.root / (name+".json")
            p.write_bytes(p.read_bytes()+b" ")
            result = self.invoke(cmd)
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stderr, b"Spot gross quote review refused\n")
            self.assertFalse(self.output.exists())
        for hard in (False, True):
            cmd = self.command(Fixture())
            p = self.root / "quote-mapping.json"
            other = self.root / "alias"
            p.rename(other)
            if hard:
                os.link(other, p)
            else:
                p.symlink_to(other)
            self.assertEqual(self.invoke(cmd).returncode, 1)
            self.assertFalse(self.output.exists())
            p.unlink()
            other.unlink()
        cmd = self.command(Fixture())
        p = self.captures / "BTCUSDT.json"
        p.write_bytes(p.read_bytes()+b" ")
        self.assertEqual(self.invoke(cmd).returncode, 1)
        self.assertFalse(self.output.exists())


if __name__ == "__main__":
    unittest.main()
