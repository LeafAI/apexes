"""Strict offline USD-M wire-shaped fixtures, no external account access."""
import copy
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

import attest_execution_export as attest
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_spot_trade_identities as identities
import review_usdm_trade_evidence as review
from test_review_spot_trade_identities import Fixture as SpotFixture
from test_review_spot_trade_aggregates import FIRST, LAST, WINDOW


class Fixture(SpotFixture):
    def __init__(self):
        super().__init__()
        for row in self.report["report"]["value"]["amounts"]["quantities"]:
            row["instrument"]["asset_class"] = "Perpetual"
            if row["instrument"]["symbol"] == "ETHUSDT":
                row["instrument"]["symbol"] = "ETHUSDC"
        for row in self.evidence["trades"]:
            row["instrument"]["asset_class"] = "Perpetual"
            if row["instrument"]["symbol"] == "ETHUSDT":
                row["instrument"]["symbol"] = "ETHUSDC"
        self.pages["ETHUSDC"] = self.pages.pop("ETHUSDT")
        self.pages["ETHUSDC"][0]["symbol"] = "ETHUSDC"
        for page in self.pages.values():
            for row in page:
                buyer = row.pop("isBuyer")
                maker = row.pop("isMaker")
                row.pop("orderListId")
                row.pop("isBestMatch")
                row.update(side="BUY" if buyer else "SELL", buyer=buyer,
                           maker=maker, positionSide="BOTH", realizedPnl="0")
        self.pages["BTCUSDT"][0]["realizedPnl"] = "1.25"
        self.pages["BTCUSDT"][1]["realizedPnl"] = "-0.25"
        self.pages["ETHUSDC"][0]["realizedPnl"] = "-3"
        self.pages["BTCUSDT"][0]["maker"] = True
        self.manifest_change = None
        self.contract_change = None

    def encode_all(self):
        a, b, e, raw, pages = super().encode_all()
        m = audit.parse(raw, aggregate.MAX_MANIFEST_BYTES)
        m["kind"] = "binance_usdm_usertrades_selection"
        for row in m["captures"]:
            row["endpoint"] = "/fapi/v1/userTrades"
        if self.manifest_change:
            self.manifest_change(m)
        mapping = {
            "schema_version": 1, "kind": review.KIND,
            **{key: m[key] for key in ("account_scope_sha256", "database_identity_sha256",
                                        "journal_sha256", "window")},
            "contracts": [
                {"symbol": symbol, "base_asset": base, "quote_asset": quote,
                 "multiplier": "1", "position_mode": "one_way"}
                for symbol, base, quote in (("BTCUSDT", "BTC", "USDT"), ("ETHUSDC", "ETH", "USDC"))
            ],
        }
        if self.contract_change:
            self.contract_change(mapping)
        return a, b, e, audit.canonical(m), audit.canonical(mapping), pages

    def review(self):
        a, b, e, m, c, pages = self.encode_all()
        return review.compare(a, b, e, m, c, lambda key, _: pages[key])


class ReviewTests(unittest.TestCase):
    def test_exact_identity_quote_and_separate_realized_pnl(self):
        r = Fixture().review()
        self.assertTrue(r["identity_review"]["selected_trade_identity_match"])
        self.assertTrue(r["selected_trade_quote_match"])
        self.assertEqual(r["fully_matched_trade_count"], 3)
        self.assertEqual(r["venue_trade_count"], 3)
        self.assertEqual(r["gross_quote_by_pair_side"][0]["oms_modeled_gross_quote"], "25")
        self.assertEqual(r["gross_quote_by_pair_side"][1]["venue_retained_gross_quote"], "12.5")
        self.assertEqual(r["native_fees"], [
            {"asset": "BNB", "oms_fee": "0.0002", "venue_fee": "0.0002", "matched": True},
            {"asset": "USDT", "oms_fee": "0.2", "venue_fee": "0.2", "matched": True},
        ])
        pnl = r["venue_reported_realized_pnl_by_asset"]
        self.assertEqual(pnl[0], {"quote_asset": "USDC", "trade_count": 1, "gain_count": 0,
                                  "loss_count": 1, "zero_count": 0, "gross_positive": "0",
                                  "gross_loss_magnitude": "3", "signed_net": "-3"})
        self.assertEqual(pnl[1]["signed_net"], "1")
        self.assertEqual(pnl[1]["gross_positive"], "1.25")
        self.assertEqual(pnl[1]["gross_loss_magnitude"], "0.25")
        self.assertTrue(r["venue_reported_realized_pnl_rows"][0]["maker"])
        for flag in ("contract_scope_independently_authenticated", "account_scope_independently_verified",
                     "venue_source_authenticity_verified", "venue_coverage_verified", "actual_oms_quote_debit_verified",
                     "realized_pnl_reconciled", "fee_netting_applied", "fx_conversion_applied",
                     "funding_reconciled", "external_exchange_reconciled", "regulatory_certification",
                     "trading_authorization"):
            self.assertIs(r[flag], False)

    def test_equal_aggregate_turnover_does_not_hide_offsetting_quote_differences(self):
        f = Fixture()
        f.pages["BTCUSDT"][0]["quoteQty"] = "12.4"
        f.pages["BTCUSDT"][1]["quoteQty"] = "12.6"
        r = f.review()
        self.assertTrue(r["identity_review"]["selected_trade_identity_match"])
        self.assertFalse(r["selected_trade_quote_match"])
        self.assertEqual(r["paired_quote_difference_count"], 2)
        self.assertTrue(r["gross_quote_by_pair_side"][0]["aggregate_retained_quote_match"])

    def test_identity_disagreement_and_venue_only_pnl_never_count_as_reconciled(self):
        f = Fixture()
        f.pages["BTCUSDT"][0]["id"] = 99
        r = f.review()
        self.assertEqual(r["identity_review"]["oms_only_count"], 1)
        self.assertEqual(r["identity_review"]["venue_only_count"], 1)
        self.assertEqual(r["unpaired_trade_count"], 2)
        self.assertFalse(r["selected_trade_quote_match"])
        self.assertEqual(len(r["venue_reported_realized_pnl_rows"]), 3)
        self.assertFalse(r["realized_pnl_reconciled"])
        f = Fixture()
        f.pages["BTCUSDT"][0]["commission"] = "0.0002"
        r = f.review()
        self.assertEqual(r["identity_review"]["changed_count"], 1)
        self.assertFalse(r["native_fees"][0]["matched"])

    def test_wire_scope_refuses_hedge_and_bad_flags_and_fields(self):
        for key, invalid in (
            ("side", "Buy"), ("positionSide", "LONG"), ("positionSide", "SHORT"),
            ("buyer", False), ("buyer", 1), ("maker", 0), ("symbol", "ETHUSDC"),
            ("id", True), ("id", -1), ("orderId", "42"),
            ("qty", "0"), ("price", "0"), ("quoteQty", "0"),
            ("commission", "-0.1"), ("commissionAsset", ""),
            ("realizedPnl", 1), ("realizedPnl", "-"), ("realizedPnl", "+1"),
            ("realizedPnl", "1e2"), ("realizedPnl", "-0.00000000000000000000000000001"),
            ("time", LAST), ("time", FIRST-1), ("time", True),
        ):
            with self.subTest(key=key, invalid=invalid):
                f = Fixture()
                f.pages["BTCUSDT"][0][key] = invalid
                with self.assertRaises(ValueError):
                    f.review()
        for key in review.TRADE_FIELDS:
            f = Fixture()
            del f.pages["BTCUSDT"][0][key]
            with self.assertRaises(ValueError):
                f.review()
        f = Fixture()
        f.pages["BTCUSDT"][0]["isBuyer"] = True
        with self.assertRaises(ValueError):
            f.review()

    def test_signed_pnl_exact_without_rounding_and_separate_zero(self):
        f = Fixture()
        f.pages["BTCUSDT"][0]["realizedPnl"] = "-0.0000000000000000000000000001"
        f.pages["BTCUSDT"][1]["realizedPnl"] = "0"
        r = f.review()
        self.assertEqual(r["venue_reported_realized_pnl_by_asset"][1]["signed_net"],
                         "-0.0000000000000000000000000001")
        self.assertEqual(r["venue_reported_realized_pnl_by_asset"][1]["zero_count"], 1)
        self.assertTrue(r["selected_trade_quote_match"])

    def test_manifest_contract_scope_and_explicit_product(self):
        for change in (
            lambda m: m.update(kind="binance_spot_mytrades_selection"),
            lambda m: m["captures"][0].update(endpoint="/api/v3/myTrades"),
            lambda m: m["captures"][0].update(endpoint="/dapi/v1/userTrades"),
            lambda m: m["captures"][0].update(limit=500),
            lambda m: m["captures"][0].update(start_time_ms=FIRST+1),
            lambda m: m["captures"].append(copy.deepcopy(m["captures"][0])),
        ):
            f = Fixture()
            f.manifest_change = change
            with self.assertRaises(ValueError):
                f.review()
        for change in (
            lambda m: m.update(schema_version=True),
            lambda m: m.update(kind="other"),
            lambda m: m.update(account_scope_sha256="d"*64),
            lambda m: m.update(journal_sha256="e"*64),
            lambda m: m["window"].update(end_exclusive="2026-12-07T00:00:02Z"),
            lambda m: m["contracts"].reverse(),
            lambda m: m["contracts"].pop(),
            lambda m: m["contracts"].append(copy.deepcopy(m["contracts"][0])),
            lambda m: m["contracts"][0].update(quote_asset="USD"),
            lambda m: m["contracts"][0].update(base_asset="ETH"),
            lambda m: m["contracts"][0].update(multiplier="0.1"),
            lambda m: m["contracts"][0].update(position_mode="hedge"),
            lambda m: m["contracts"][0].update(unexpected=True),
        ):
            f = Fixture()
            f.contract_change = change
            with self.assertRaises(ValueError):
                f.review()
        f = Fixture()
        f.evidence["trades"][0]["instrument"]["asset_class"] = "Spot"
        with self.assertRaises(ValueError):
            f.review()
        f = Fixture()
        f.report["report"]["value"]["amounts"]["quantities"][0]["instrument"]["asset_class"] = "Future"
        with self.assertRaises(ValueError):
            f.review()

    def test_existing_spot_helpers_default_to_spot(self):
        f = Fixture()
        a, b, e, m, _, _ = f.encode_all()
        statement = attest.validate_export(a, b)
        with self.assertRaises(ValueError):
            aggregate.manifest(m, statement)
        with self.assertRaises(ValueError):
            identities.local_rows(e, b, audit.parse(m, aggregate.MAX_MANIFEST_BYTES), statement)
        self.assertTrue(SpotFixture().review()["selected_trade_identity_match"])

    def test_pins_duplicate_keys_duplicate_trades_and_saturation(self):
        f = Fixture()
        a, b, e, m, c, pages = f.encode_all()
        with self.assertRaises(ValueError):
            review.compare(a, b, e, m, c+b" ", lambda key, _: pages[key])
        with self.assertRaises(ValueError):
            review.compare(a, b, e, m, c, lambda key, _: pages[key]+b" ")
        f = Fixture()
        f.pages["BTCUSDT"].append(copy.deepcopy(f.pages["BTCUSDT"][0]))
        with self.assertRaises(ValueError):
            f.review()
        f = Fixture()
        f.pages["BTCUSDT"] = [dict(f.pages["BTCUSDT"][0], id=i)
                              for i in range(aggregate.PAGE_LIMIT)]
        with self.assertRaises(ValueError):
            f.review()
        f = Fixture()
        del f.selection["expected_journal_sha256"]
        with self.assertRaises(ValueError):
            f.review()

    def test_partition_coverage_and_duplicate_across_partitions(self):
        f = Fixture()
        a, b, e, m, c, pages = f.encode_all()
        manifest = audit.parse(m, aggregate.MAX_MANIFEST_BYTES)
        manifest["schema_version"] = 2
        partitioned = {}
        captures = []
        for old in manifest["captures"]:
            symbol = old["symbol"]
            original = f.pages[symbol]
            for start, end, rows in ((FIRST, FIRST+499, original), (FIRST+500, LAST-1, [])):
                key = f"{symbol}.{start}.{end}"
                raw = audit.canonical(rows)
                partitioned[key] = raw
                captures.append(dict(old, start_time_ms=start,
                                     end_time_ms_inclusive=end, response_sha256=attest.sha(raw)))
        manifest["captures"] = captures
        def run():
            return review.compare(a, b, e, audit.canonical(manifest), c, lambda key, _: partitioned[key])
        self.assertTrue(run()["selected_trade_quote_match"])
        second = captures[1]
        row = dict(f.pages["BTCUSDT"][0], time=FIRST+500)
        raw = audit.canonical([row])
        second["response_sha256"] = attest.sha(raw)
        partitioned[f"BTCUSDT.{FIRST+500}.{LAST-1}"] = raw
        with self.assertRaises(ValueError):
            run()
        second["start_time_ms"] += 1
        with self.assertRaises(ValueError):
            run()

    def test_cli_clean_warning_refusal_and_no_overwrite(self):
        f = Fixture()
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            captures = root/"captures"
            captures.mkdir()
            receipt = root/"receipt.json"
            script = Path(review.__file__).resolve()
            def args():
                a, b, e, m, c, pages = f.encode_all()
                cmd = [sys_executable(), str(script), "--capture-dir", str(captures),
                       "--output", str(receipt)]
                for name, raw in (("selection", a), ("report", b), ("trade-evidence", e),
                                  ("manifest", m), ("contracts", c)):
                    path = root/(name+".json")
                    path.write_bytes(raw)
                    cmd.extend(["--"+name, str(path), "--"+name+"-sha256", attest.sha(raw)])
                for key, raw in pages.items():
                    (captures/aggregate.capture_filename(key)).write_bytes(raw)
                return cmd
            cmd = args()
            clean = subprocess.run(cmd, capture_output=True, check=False)
            self.assertEqual(clean.returncode, 0, clean.stderr)
            raw = receipt.read_bytes()
            self.assertTrue(json.loads(raw)["selected_trade_quote_match"])
            self.assertEqual(receipt.stat().st_mode & 0o777, 0o600)
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 1)
            self.assertEqual(receipt.read_bytes(), raw)
            receipt.unlink()
            f.pages["BTCUSDT"][0]["quoteQty"] = "12.4"
            cmd = args()
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 2)
            self.assertFalse(json.loads(receipt.read_bytes())["selected_trade_quote_match"])
            receipt.unlink()
            f.pages["BTCUSDT"][0]["positionSide"] = "LONG"
            cmd = args()
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 1)
            self.assertFalse(receipt.exists())
            f = Fixture()
            cmd = args()
            (captures/"BTCUSDT.json").write_bytes(b"[]")
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 1)
            self.assertFalse(receipt.exists())


    def test_real_binance_usdm_optional_wire_fields_accepted_and_unknown_refused(self):
        f = Fixture()
        f.pages["BTCUSDT"][0].update({"pair": "BTCUSDT", "baseQty": "0", "marginAsset": "USDT"})
        r = f.review()
        self.assertTrue(r["identity_review"]["selected_trade_identity_match"])
        self.assertTrue(r["selected_trade_quote_match"])
        f2 = Fixture()
        f2.pages["BTCUSDT"][0]["unexpectedField"] = "x"
        with self.assertRaisesRegex(ValueError, "unsupported report fields"):
            f2.review()


def sys_executable():
    import sys
    return sys.executable


if __name__ == "__main__":
    unittest.main()
