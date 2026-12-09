"""Independently pinned native wallet boundaries and signed income arithmetic."""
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
import review_usdm_income as income
import review_usdm_wallet_bridge as review
from test_review_spot_trade_aggregates import FIRST, LAST
from test_review_usdm_income import Fixture as IncomeFixture, wire


def wallet_row(asset, balance, updated=0):
    return {"asset": asset, "balance": balance, "crossWalletBalance": "-2",
            "crossUnPnl": "-1.5", "availableBalance": "-0.1",
            "maxWithdrawAmount": "0", "marginAvailable": False,
            "updateTime": updated, "accountAlias": "private fixture"}


class Fixture(IncomeFixture):
    def __init__(self):
        super().__init__()
        self.income += [wire("FUNDING_FEE", 100, "", "BTCUSDT", "USDT", "-0.125")]
        self.opening = [wallet_row("BNB", "1"), wallet_row("USDC", "10"),
                        wallet_row("USDT", "100", FIRST-100)]
        self.closing = [wallet_row("USDC", "7"), wallet_row("USDT", "100.675", LAST-100),
                        wallet_row("BNB", "0.9998")]
        self.assets = ["BNB", "USDC", "USDT"]
        self.wallet_change = None

    def encode_bridge(self):
        a, b, e, m, c, im, pages, income_pages = self.encode_income()
        receipt = income.compare(a, b, e, m, c, im, lambda key, _: pages[key],
                                 lambda key, _: income_pages[key])
        wallets = {"opening": audit.canonical(self.opening), "closing": audit.canonical(self.closing)}
        selected = {"schema_version": 1, "kind": review.KIND,
                    **{key: receipt[key] for key in ("account_scope_sha256", "database_identity_sha256",
                       "journal_sha256", "selection_sha256", "report_sha256", "trade_evidence_sha256",
                       "contracts_sha256", "income_manifest_sha256", "window")},
                    "trade_manifest_sha256": receipt["manifest_sha256"], "selected_assets": self.assets}
        for name, boundary in (("opening", FIRST), ("closing", LAST)):
            selected[name] = {"endpoint": "/fapi/v2/balance", "asset_filter": None,
                              "boundary_time_ms": boundary, "requested_at_ms": boundary-50,
                              "received_at_ms": boundary+50, "response_sha256": attest.sha(wallets[name])}
        if self.wallet_change:
            self.wallet_change(selected)
        return a, b, e, m, c, im, audit.canonical(selected), pages, income_pages, wallets

    def review(self):
        a, b, e, m, c, im, w, pages, income_pages, wallets = self.encode_bridge()
        return review.compare(a, b, e, m, c, im, w, lambda key, _: pages[key],
                              lambda key, _: income_pages[key], lambda key, _: wallets[key])


def by_asset(result):
    return {row["asset"]: row for row in result["native_wallet_bridge"]}


class WalletBridgeTests(unittest.TestCase):
    def test_matching_native_wallet_delta_and_separate_cash_flows(self):
        r = Fixture().review()
        self.assertTrue(r["selected_wallet_arithmetic_match"])
        self.assertTrue(r["selected_trade_income_match"])
        self.assertEqual(r["comparison_counts"]["matched"], 3)
        self.assertEqual(r["wallet_field"], "balance")
        assets = by_asset(r)
        self.assertEqual(assets["USDT"]["retained_signed_income"], "0.675")
        self.assertEqual(assets["USDT"]["retained_gross_credit"], "1.25")
        self.assertEqual(assets["USDT"]["retained_gross_debit_magnitude"], "0.575")
        self.assertEqual(assets["USDT"]["observed_wallet_delta"], "0.675")
        self.assertEqual(assets["USDT"]["wallet_delta_minus_retained_income"], "0")
        self.assertEqual(assets["USDT"]["opening"]["available"], "-0.1")
        self.assertEqual(assets["USDT"]["opening"]["cross_wallet"], "-2")
        self.assertEqual(assets["USDT"]["opening"]["venue_updated_at_ms"], FIRST-100)
        self.assertIsNone(assets["BNB"]["opening"]["venue_updated_at_ms"])
        self.assertEqual(assets["USDC"]["observed_wallet_delta"], "-3")
        self.assertEqual(assets["BNB"]["observed_wallet_delta"], "-0.0002")
        self.assertNotIn("private fixture", json.dumps(r))
        for flag in ("capture_intervals_atomic", "boundary_state_independently_authenticated",
                     "wallet_source_authenticity_verified", "account_scope_independently_verified",
                     "income_coverage_verified", "wallet_coverage_verified",
                     "actual_wallet_balances_reconciled", "actual_funding_reconciled",
                     "actual_realized_pnl_reconciled", "external_exchange_reconciled",
                     "available_margin_inferred", "fx_conversion_applied",
                     "regulatory_certification", "trading_authorization"):
            self.assertIs(r[flag], False)

    def test_mismatches_do_not_net_across_assets(self):
        f = Fixture()
        f.closing[0]["balance"] = "8"
        f.closing[1]["balance"] = "99.675"
        r = f.review()
        self.assertFalse(r["selected_wallet_arithmetic_match"])
        self.assertEqual(r["comparison_counts"]["delta_mismatch"], 2)
        self.assertEqual(by_asset(r)["USDC"]["wallet_delta_minus_retained_income"], "1")
        self.assertEqual(by_asset(r)["USDT"]["wallet_delta_minus_retained_income"], "-1")

    def test_missing_rows_and_unselected_assets_never_become_zero(self):
        f = Fixture()
        f.opening = [row for row in f.opening if row["asset"] != "BNB"]
        f.closing = [row for row in f.closing if row["asset"] != "USDC"]
        f.assets.insert(1, "BTC")
        f.closing.append(wallet_row("ETH", "0"))
        f.income.append(wire("TRANSFER", 110, "", "", "SOL", "1"))
        r = f.review()
        self.assertFalse(r["selected_wallet_arithmetic_match"])
        self.assertEqual(r["comparison_counts"], {"matched": 1, "delta_mismatch": 0,
                         "missing_opening": 1, "missing_closing": 1, "missing_both": 1,
                         "unselected_asset": 2})
        rows = by_asset(r)
        for name in ("BNB", "USDC", "BTC", "ETH", "SOL"):
            self.assertIsNone(rows[name]["observed_wallet_delta"])
        self.assertIsNone(rows["BTC"]["opening"])
        self.assertEqual(rows["SOL"]["retained_signed_income"], "1")

    def test_signed_liabilities_and_exact_extreme_scale(self):
        f = Fixture()
        f.opening[2]["balance"] = "-100"
        f.closing[1]["balance"] = "-99.325"
        r = f.review()
        self.assertTrue(r["selected_wallet_arithmetic_match"])
        self.assertEqual(by_asset(r)["USDT"]["observed_wallet_delta"], "0.675")
        # Wide aggregate amounts are intentionally not constrained to one
        # wire decimal's 96-bit coefficient range.
        f = Fixture()
        big = "79228162514264337593543950335"
        f.income.extend([wire("TRANSFER", 101, "", "", "BNB", big),
                         wire("TRANSFER", 102, "", "", "BNB", "-"+big),
                         wire("TRANSFER", 103, "", "", "BNB", "0.0000000000000000000000000001")])
        f.closing[2]["balance"] = "0.9998000000000000000000000001"
        r = f.review()
        self.assertTrue(r["selected_wallet_arithmetic_match"])
        self.assertEqual(by_asset(r)["BNB"]["retained_signed_income"], "-0.0001999999999999999999999999")
        self.assertEqual(r["other_unreconciled_income_count"], 3)

    def test_arithmetic_agreement_does_not_override_trade_income_discrepancy(self):
        f = Fixture()
        f.income[0]["income"] = "-0.0002"
        f.closing[2]["balance"] = "0.9997"
        r = f.review()
        self.assertTrue(r["selected_wallet_arithmetic_match"])
        self.assertFalse(r["selected_trade_income_match"])

    def test_selection_pins_scope_and_capture_interval_boundaries(self):
        for change in (
            lambda m: m.update(schema_version=True),
            lambda m: m.update(kind="wrong"),
            lambda m: m.update(account_scope_sha256="f"*64),
            lambda m: m.update(database_identity_sha256="f"*64),
            lambda m: m.update(journal_sha256="f"*64),
            lambda m: m.update(selection_sha256="f"*64),
            lambda m: m.update(report_sha256="f"*64),
            lambda m: m.update(trade_evidence_sha256="f"*64),
            lambda m: m.update(trade_manifest_sha256="f"*64),
            lambda m: m.update(contracts_sha256="f"*64),
            lambda m: m.update(income_manifest_sha256="f"*64),
            lambda m: m["window"].update(start_inclusive=m["window"]["end_exclusive"]),
            lambda m: m["selected_assets"].reverse(),
            lambda m: m["selected_assets"].append("USDT"),
            lambda m: m["selected_assets"].remove("USDC"),
            lambda m: m["selected_assets"].append("z"),
            lambda m: m["opening"].update(endpoint="/fapi/v3/balance"),
            lambda m: m["opening"].update(asset_filter="USDT"),
            lambda m: m["opening"].update(boundary_time_ms=FIRST+1),
            lambda m: m["opening"].update(requested_at_ms=FIRST+1),
            lambda m: m["opening"].update(received_at_ms=FIRST-1),
            lambda m: m["opening"].update(requested_at_ms=FIRST-5001),
            lambda m: m["opening"].update(received_at_ms=LAST),
            lambda m: m["closing"].update(requested_at_ms=FIRST),
            lambda m: m["closing"].update(received_at_ms=True),
        ):
            f = Fixture()
            f.wallet_change = change
            with self.assertRaises(ValueError):
                f.review()
        f = Fixture()
        f.wallet_change = lambda m: m["opening"].update(requested_at_ms=FIRST-4950)
        self.assertTrue(f.review()["selected_wallet_arithmetic_match"])

    def test_strict_wire_shapes_and_future_update(self):
        for key, value in (
            ("asset", "btc"), ("asset", "X"*25), ("balance", 1),
            ("balance", "1e2"), ("crossWalletBalance", "+1"), ("crossUnPnl", "--1"),
            ("availableBalance", "0.00000000000000000000000000001"),
            ("maxWithdrawAmount", "-1"), ("marginAvailable", 1),
            ("updateTime", -1), ("updateTime", "0"), ("updateTime", FIRST+51),
        ):
            f = Fixture()
            f.opening[0][key] = value
            with self.assertRaises(ValueError, msg=key):
                f.review()
        for key in review.WALLET_FIELDS:
            f = Fixture()
            del f.opening[0][key]
            with self.assertRaises(ValueError, msg=key):
                f.review()
        f = Fixture()
        f.opening.append(copy.deepcopy(f.opening[0]))
        with self.assertRaises(ValueError):
            f.review()
        f = Fixture()
        f.opening = []
        with self.assertRaises(ValueError):
            f.review()
        with patch.object(review, "MAX_ASSETS", 2):
            with self.assertRaises(ValueError):
                Fixture().review()
        with patch.object(review, "MAX_RECEIPT", 1):
            with self.assertRaises(ValueError):
                Fixture().review()

    def test_cli_clean_warning_refusal_and_exclusive_output(self):
        f = Fixture()
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            trade_dir, income_dir, wallet_dir = (root/name for name in ("trades", "income", "wallets"))
            for directory in (trade_dir, income_dir, wallet_dir):
                directory.mkdir()
            output = root/"receipt.json"

            def command():
                a, b, e, m, c, im, w, pages, income_pages, wallets = f.encode_bridge()
                cmd = [sys.executable, "-B", str(Path(review.__file__).resolve()),
                       "--capture-dir", str(trade_dir), "--income-dir", str(income_dir),
                       "--wallet-dir", str(wallet_dir), "--output", str(output)]
                for name, raw in (("selection", a), ("report", b), ("trade-evidence", e),
                                  ("manifest", m), ("contracts", c), ("income-manifest", im),
                                  ("wallet-selection", w)):
                    target = root/(name+".json")
                    target.write_bytes(raw)
                    cmd.extend(["--"+name, str(target), "--"+name+"-sha256", attest.sha(raw)])
                for directory, source in ((trade_dir, pages), (income_dir, income_pages), (wallet_dir, wallets)):
                    for key, raw in source.items():
                        filename = key+".json" if directory == wallet_dir else aggregate.capture_filename(key)
                        (directory/filename).write_bytes(raw)
                return cmd

            cmd = command()
            result = subprocess.run(cmd, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            original = output.read_bytes()
            self.assertEqual(output.stat().st_mode & 0o777, 0o600)
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 1)
            self.assertEqual(output.read_bytes(), original)
            output.unlink()
            f.closing[1]["balance"] = "100"
            cmd = command()
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 2)
            self.assertFalse(json.loads(output.read_bytes())["selected_wallet_arithmetic_match"])
            output.unlink()
            cmd = command()
            (wallet_dir/"opening.json").write_bytes(b"[]")
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 1)
            self.assertFalse(output.exists())
            cmd = command()
            (root/"wallet-selection.json").write_bytes(b"{}")
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 1)
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
