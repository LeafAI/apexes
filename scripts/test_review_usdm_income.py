"""Pinned unfiltered income partitions and exact selected trade cash records."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import attest_execution_export as attest
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_usdm_income as review
import review_usdm_trade_evidence as trades
from test_review_usdm_trade_evidence import Fixture as TradeFixture
from test_review_spot_trade_aggregates import FIRST, LAST


def wire(kind, tx, trade, symbol, asset, amount, instant=FIRST):
    return {"incomeType": kind, "tranId": tx, "tradeId": trade, "symbol": symbol,
            "asset": asset, "income": amount, "time": instant, "info": "private fixture"}


class Fixture(TradeFixture):
    def __init__(self):
        super().__init__()
        self.income = []
        tx = 1
        for symbol, page in sorted(self.pages.items()):
            for trade in page:
                for kind, asset, amount in (
                    ("COMMISSION", trade["commissionAsset"], "-"+trade["commission"]),
                    ("REALIZED_PNL", "USDC" if symbol.endswith("USDC") else "USDT", trade["realizedPnl"]),
                ):
                    if trades.signed_amount(amount) != 0:
                        self.income.append(wire(kind, tx, str(trade["id"]), symbol, asset, amount))
                        tx += 1
        self.income_change = None
        self.split = None

    def encode_income(self):
        a, b, e, m, c, pages = self.encode_all()
        statement = trades.compare(a, b, e, m, c, lambda key, _: pages[key])
        selected = {"schema_version": 1, "kind": review.KIND,
                    **{k: statement[k] for k in ("account_scope_sha256", "database_identity_sha256",
                       "journal_sha256", "selection_sha256", "report_sha256",
                       "trade_evidence_sha256", "contracts_sha256", "window")},
                    "trade_manifest_sha256": statement["manifest_sha256"], "captures": []}
        ranges = [(FIRST, LAST-1)] if self.split is None else [(FIRST, self.split-1), (self.split, LAST-1)]
        income_pages = {}
        for start, end in ranges:
            rows = self.income if self.split is None else [r for r in self.income if start <= r["time"] <= end]
            raw = audit.canonical(rows)
            capture = {"endpoint": "/fapi/v1/income", "start_time_ms": start,
                       "end_time_ms_inclusive": end, "limit": 1000, "page": 1,
                       "symbol_filter": None, "income_type_filter": None,
                       "response_sha256": attest.sha(raw)}
            selected["captures"].append(capture)
            income_pages[review.capture_key(capture)] = raw
        if self.income_change:
            self.income_change(selected)
        return a, b, e, m, c, audit.canonical(selected), pages, income_pages

    def review(self):
        a, b, e, m, c, im, pages, income = self.encode_income()
        return review.compare(a, b, e, m, c, im,
                              lambda key, _: pages[key], lambda key, _: income[key])


class ReviewTests(unittest.TestCase):
    def test_exact_selected_income_and_separate_funding(self):
        f = Fixture()
        f.income.extend([
            wire("FUNDING_FEE", 100, "", "BTCUSDT", "USDT", "-0.125"),
            wire("FUNDING_FEE", 101, "", "BTCUSDT", "USDT", "0.2"),
            wire("FUNDING_FEE", 102, "", "ETHUSDC", "USDC", "-0.3"),
        ])
        r = f.review()
        self.assertTrue(r["selected_trade_identity_match"])
        self.assertTrue(r["selected_trade_quote_match"])
        self.assertTrue(r["selected_trade_income_match"])
        self.assertEqual(r["income_row_count"], 9)
        self.assertEqual(r["comparison_counts"]["matched"], 6)
        self.assertEqual(r["other_unreconciled_rows"], [])
        self.assertEqual(len(r["selected_funding_rows"]), 3)
        by = {(x["income_kind"], x["asset"]): x for x in r["native_income_totals_by_kind_asset"]}
        self.assertEqual(by["FUNDING_FEE", "USDT"]["gross_credit"], "0.2")
        self.assertEqual(by["FUNDING_FEE", "USDT"]["gross_debit_magnitude"], "0.125")
        self.assertEqual(by["FUNDING_FEE", "USDT"]["signed_net"], "0.075")
        self.assertEqual(by["FUNDING_FEE", "USDC"]["signed_net"], "-0.3")
        self.assertEqual(by["REALIZED_PNL", "USDT"]["signed_net"], "1")
        self.assertEqual(by["COMMISSION", "BNB"]["signed_net"], "-0.0002")
        self.assertNotIn("private fixture", json.dumps(r))
        for flag in ("income_source_authenticity_verified", "account_scope_independently_verified",
                     "income_coverage_verified", "funding_reconciled", "opening_closing_balances_reconciled",
                     "actual_realized_pnl_reconciled", "external_exchange_reconciled",
                     "fx_conversion_applied", "regulatory_certification", "trading_authorization"):
            self.assertIs(r[flag], False)

    def test_zero_pnl_omission_explicit_zero_and_unknown_zero(self):
        f = Fixture()
        f.pages["BTCUSDT"][0]["realizedPnl"] = "0"
        row = next(x for x in f.income if x["incomeType"] == "REALIZED_PNL" and x["symbol"] == "BTCUSDT" and x["tradeId"] == "1")
        f.income.remove(row)
        r = f.review()
        self.assertTrue(r["selected_trade_income_match"])
        self.assertEqual(r["comparison_counts"]["zero_omitted"], 1)
        row["income"] = "0"
        f.income.append(row)
        self.assertTrue(f.review()["selected_trade_income_match"])
        f.income.append(wire("REALIZED_PNL", 99, "999", "BTCUSDT", "USDT", "0"))
        r = f.review()
        self.assertFalse(r["selected_trade_income_match"])
        self.assertEqual(r["comparison_counts"]["unexpected"], 1)

    def test_zero_fee_asset_not_inferred(self):
        f = Fixture()
        f.pages["BTCUSDT"][0]["commission"] = "0"
        f.evidence["trades"][0]["fee"] = "0"
        f.report["report"]["value"]["amounts"]["fees_by_asset"]["BNB"] = "0.0001"
        row = next(x for x in f.income if x["incomeType"] == "COMMISSION" and x["symbol"] == "BTCUSDT" and x["tradeId"] == "1")
        f.income.remove(row)
        self.assertTrue(f.review()["selected_trade_income_match"])
        row["income"] = "0"
        f.income.append(row)
        self.assertEqual(f.review()["comparison_counts"]["zero_fee_asset_unqualified"], 1)

    def test_missing_wrong_asset_amount_and_multiple_rows_not_netted(self):
        f = Fixture()
        f.income.pop()
        self.assertEqual(f.review()["comparison_counts"]["missing_nonzero"], 1)
        f = Fixture()
        f.income[0]["asset"] = "USDC"
        self.assertEqual(f.review()["comparison_counts"]["asset_mismatch"], 1)
        f = Fixture()
        f.income[1]["income"] = "1.2"
        f.income[3]["income"] = "-0.2"
        r = f.review()
        self.assertEqual(r["comparison_counts"]["amount_mismatch"], 2)
        self.assertFalse(r["selected_trade_income_match"])
        f = Fixture()
        f.income[1]["income"] = "1"
        f.income.append(wire("REALIZED_PNL", 100, "1", "BTCUSDT", "USDT", "0.25"))
        r = f.review()
        self.assertEqual(r["comparison_counts"]["multiple_rows"], 1)
        self.assertFalse(r["selected_trade_income_match"])

    def test_other_flows_retained_not_classified_as_trades(self):
        f = Fixture()
        f.income += [wire("TRANSFER", 100, "", "", "USDT", "10"),
                     wire("NEW_FLOW_TYPE", 101, "", "", "BNB", "-0.01"),
                     wire("FUNDING_FEE", 102, "", "UNSELECTEDUSDT", "USDT", "1"),
                     wire("FUNDING_FEE", 103, "", "BTCUSDT", "USDC", "0.1")]
        r = f.review()
        self.assertTrue(r["selected_trade_income_match"])
        self.assertEqual(len(r["other_unreconciled_rows"]), 4)
        self.assertEqual(r["selected_funding_rows"], [])
        self.assertEqual(len(r["native_income_totals_by_kind_asset"]), 8)

    def test_strict_manifest_pins_and_unfiltered_partition_scope(self):
        for change in (
            lambda m: m.update(schema_version=True),
            lambda m: m.update(kind="other"),
            lambda m: m.update(trade_manifest_sha256="f"*64),
            lambda m: m.update(account_scope_sha256="f"*64),
            lambda m: m.update(contracts_sha256="f"*64),
            lambda m: m.update(trade_evidence_sha256="f"*64),
            lambda m: m["captures"][0].update(endpoint="/api/v3/myTrades"),
            lambda m: m["captures"][0].update(symbol_filter="BTCUSDT"),
            lambda m: m["captures"][0].update(income_type_filter="COMMISSION"),
            lambda m: m["captures"][0].update(page=2),
            lambda m: m["captures"][0].update(limit=True),
            lambda m: m["captures"][0].update(start_time_ms=FIRST+1),
            lambda m: m["captures"][0].update(end_time_ms_inclusive=LAST-2),
            lambda m: m["captures"].append(copy.deepcopy(m["captures"][0])),
        ):
            f = Fixture()
            f.income_change = change
            with self.assertRaises(ValueError):
                f.review()

    def test_partition_boundaries_and_transaction_identity_across_pages(self):
        f = Fixture()
        f.split = FIRST+500
        f.income[1]["time"] = f.split
        r = f.review()
        self.assertTrue(r["selected_trade_income_match"])
        self.assertEqual([row["retained_rows"] for row in r["income_captures"]], [5, 1])
        duplicate = copy.deepcopy(f.income[1])
        duplicate["time"] = FIRST
        f.income.append(duplicate)
        with self.assertRaises(ValueError):
            f.review()
        f = Fixture()
        f.income[1]["tranId"] = f.income[0]["tranId"]
        self.assertTrue(f.review()["selected_trade_income_match"])

    def test_malformed_wire_types_and_capacity(self):
        for key, value in (
            ("symbol", ""), ("tradeId", ""), ("tradeId", "01"),
            ("tradeId", 1), ("tranId", True), ("tranId", 0),
            ("time", LAST), ("time", FIRST-1), ("asset", "usdt"),
            ("income", "1"), ("income", "-1e2"), ("income", -1),
            ("income", "-0.00000000000000000000000000001"),
            ("incomeType", "lowercase"), ("info", None), ("info", "a"*4097),
        ):
            f = Fixture()
            f.income[0][key] = value
            with self.assertRaises(ValueError, msg=key):
                f.review()
        for key in review.INCOME_FIELDS:
            f = Fixture()
            del f.income[0][key]
            with self.assertRaises(ValueError):
                f.review()
        f = Fixture()
        f.income[0]["extra"] = True
        with self.assertRaises(ValueError):
            f.review()
        f = Fixture()
        f.income = [dict(f.income[0], tranId=i+1) for i in range(1000)]
        with self.assertRaises(ValueError):
            f.review()
        with patch.object(review, "MAX_INCOME_ROWS", 5):
            with self.assertRaises(ValueError):
                Fixture().review()
        with patch.object(review, "MAX_RECEIPT", 1):
            with self.assertRaises(ValueError):
                Fixture().review()

    def test_cli_clean_warning_refusal_and_private_exclusive_output(self):
        f = Fixture()
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            captures, income_dir = root/"trades", root/"income"
            captures.mkdir()
            income_dir.mkdir()
            output = root/"receipt.json"
            def command():
                a, b, e, m, c, im, pages, income = f.encode_income()
                cmd = [sys.executable, "-B", str(Path(review.__file__).resolve()),
                       "--capture-dir", str(captures), "--income-dir", str(income_dir),
                       "--output", str(output)]
                for name, raw in (("selection", a), ("report", b), ("trade-evidence", e),
                                  ("manifest", m), ("contracts", c), ("income-manifest", im)):
                    target = root/(name+".json")
                    target.write_bytes(raw)
                    cmd.extend(["--"+name, str(target), "--"+name+"-sha256", attest.sha(raw)])
                for directory, source in ((captures, pages), (income_dir, income)):
                    for key, raw in source.items():
                        (directory/aggregate.capture_filename(key)).write_bytes(raw)
                return cmd
            cmd = command()
            result = subprocess.run(cmd, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            original = output.read_bytes()
            self.assertEqual(output.stat().st_mode & 0o777, 0o600)
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 1)
            self.assertEqual(output.read_bytes(), original)
            output.unlink()
            f.income.append(wire("TRANSFER", 100, "", "", "USDT", "1"))
            cmd = command()
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 2)
            self.assertTrue(json.loads(output.read_bytes())["selected_trade_income_match"])
            output.unlink()
            cmd = command()
            (root/"income-manifest.json").write_bytes(b"{}")
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 1)
            self.assertFalse(output.exists())
            cmd = command()
            next(income_dir.iterdir()).write_bytes(b"[]")
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 1)
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
