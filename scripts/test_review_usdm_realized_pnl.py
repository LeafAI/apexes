"""Selected opening basis, exact rational economics and per-trade P&L comparisons."""
from fractions import Fraction as F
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
import review_usdm_realized_pnl as review
import review_usdm_trade_evidence as trade_review
from test_review_usdm_trade_evidence import Fixture as TradeFixture
from test_review_spot_trade_aggregates import FIRST, WINDOW


class Fixture(TradeFixture):
    def __init__(self):
        super().__init__()
        self.pages["BTCUSDT"][1]["realizedPnl"] = "0"
        self.basis_change = None

    def encode_pnl(self):
        a, b, e, m, c, pages = super().encode_all()
        receipt = trade_review.compare(a, b, e, m, c, lambda key, _: pages[key])
        basis = {
            "schema_version": 1, "kind": review.KIND,
            **{key: receipt[key] for key in ("account_scope_sha256", "database_identity_sha256",
                                            "journal_sha256", "selection_sha256", "report_sha256",
                                            "trade_evidence_sha256", "contracts_sha256", "window")},
            "positions": [
                {"symbol": "BTCUSDT", "quote_asset": "USDT",
                 "basis_at": WINDOW["start_inclusive"], "signed_quantity": "-0.125",
                 "average_entry_price": "110", "trade_ids_in_replay_order": ["1", "2"]},
                {"symbol": "ETHUSDC", "quote_asset": "USDC",
                 "basis_at": WINDOW["start_inclusive"], "signed_quantity": "0.125",
                 "average_entry_price": "124", "trade_ids_in_replay_order": ["1"]},
            ],
        }
        if self.basis_change:
            self.basis_change(basis)
        return a, b, e, m, c, audit.canonical(basis), pages

    def review(self):
        a, b, e, m, c, basis, pages = self.encode_pnl()
        return review.compare(a, b, e, m, c, basis, lambda key, _: pages[key])


def decimal(row, key):
    return row[key]["exact_decimal"]


class ReviewTests(unittest.TestCase):
    def test_independently_selected_opening_basis_and_signed_pnl(self):
        result = Fixture().review()
        self.assertTrue(result["all_selected_realized_pnl_values_match"])
        self.assertTrue(result["selected_trade_identity_match"])
        self.assertTrue(result["selected_trade_quote_match"])
        self.assertEqual(result["comparison_counts"], {"matched": 3, "pnl_disagreement": 0,
                                                       "identity_disagreement": 0, "oms_only": 0,
                                                       "venue_only": 0})
        a, b, c = result["modeled_fills"]
        self.assertEqual(decimal(a, "before_signed_quantity"), "-0.125")
        self.assertEqual(decimal(a, "closed_quantity"), "0.125")
        self.assertEqual(decimal(a, "modeled_gross_realized_pnl"), "1.25")
        self.assertEqual(decimal(a, "after_signed_quantity"), "0")
        self.assertEqual(decimal(b, "modeled_gross_realized_pnl"), "0")
        self.assertEqual(decimal(b, "after_signed_quantity"), "0.125")
        self.assertEqual(decimal(c, "modeled_gross_realized_pnl"), "-3")
        self.assertEqual(decimal(c, "after_average_entry_price"), "0")
        self.assertEqual(decimal(result["positions"][0], "modeled_closing_average_entry_price"), "100")
        self.assertEqual(decimal(result["modeled_totals_by_quote_asset"][0], "modeled_signed_net"), "-3")
        self.assertEqual(decimal(result["modeled_totals_by_quote_asset"][1], "modeled_signed_net"), "1.25")
        for flag in ("opening_basis_independently_authenticated", "same_timestamp_order_authenticated",
                     "venue_source_authenticity_verified", "venue_coverage_verified",
                     "account_scope_independently_verified", "venue_accounting_method_verified",
                     "actual_realized_pnl_reconciled", "rounding_tolerance_applied",
                     "fees_included", "funding_included", "fx_conversion_applied",
                     "regulatory_certification", "trading_authorization"):
            self.assertIs(result[flag], False)

    def test_partial_close_flip_and_exact_nonterminating_weighted_basis(self):
        q, avg, closed, pnl = review.apply_fill(F(1), F(100), "Buy", F(2), F(101))
        self.assertEqual((q, avg, closed, pnl), (F(3), F(302, 3), F(0), F(0)))
        q, avg, closed, pnl = review.apply_fill(q, avg, "Sell", F(1), F(102))
        self.assertEqual((q, avg, closed, pnl), (F(2), F(302, 3), F(1), F(4, 3)))
        self.assertEqual(review.exact(pnl), {"numerator": "4", "denominator": "3", "exact_decimal": None})
        q, avg, closed, pnl = review.apply_fill(q, avg, "Sell", F(3), F(99))
        self.assertEqual((q, avg, closed, pnl), (F(-1), F(99), F(2), F(-10, 3)))
        q, avg, closed, pnl = review.apply_fill(q, avg, "Buy", F(2), F(98))
        self.assertEqual((q, avg, closed, pnl), (F(1), F(98), F(1), F(1)))
        q, avg, closed, pnl = review.apply_fill(F(-2), F(100), "Sell", F(1), F(103))
        self.assertEqual((q, avg, closed, pnl), (F(-3), F(101), F(0), F(0)))
        self.assertEqual(review.apply_fill(q, avg, "Buy", F(1), F(104)), (F(-2), F(101), F(1), F(-3)))
        for value, text in ((F(1, 8), "0.125"), (F(-7, 5), "-1.4"),
                            (F(1, 10**56), "0."+"0"*55+"1"), (F(0), "0")):
            self.assertEqual(review.exact(value)["exact_decimal"], text)

    def test_offsetting_venue_pnl_errors_do_not_cancel_out(self):
        f = Fixture()
        f.pages["BTCUSDT"][0]["realizedPnl"] = "1.2"
        f.pages["BTCUSDT"][1]["realizedPnl"] = "0.05"
        result = f.review()
        self.assertFalse(result["all_selected_realized_pnl_values_match"])
        self.assertEqual(result["comparison_counts"]["pnl_disagreement"], 2)
        self.assertEqual(decimal(result["modeled_totals_by_quote_asset"][1], "modeled_signed_net"), "1.25")
        self.assertEqual(result["venue_reported_realized_pnl_by_asset"][1]["signed_net"], "1.25")
        self.assertEqual(decimal(result["modeled_fills"][0], "modeled_minus_venue"), "0.05")
        self.assertEqual(decimal(result["modeled_fills"][1], "modeled_minus_venue"), "-0.05")

    def test_timestamp_tie_order_is_explicit_not_inferred_from_ids(self):
        f = Fixture()
        f.pages["BTCUSDT"][1].update(price="110", quoteQty="13.75")
        f.evidence["trades"][1]["price"] = "110"
        self.assertTrue(f.review()["all_selected_realized_pnl_values_match"])
        f.basis_change = lambda b: b["positions"][0]["trade_ids_in_replay_order"].reverse()
        result = f.review()
        self.assertEqual(result["modeled_fills"][0]["exchange_trade_id"], "2")
        self.assertFalse(result["all_selected_realized_pnl_values_match"])
        self.assertEqual(result["comparison_counts"]["pnl_disagreement"], 1)
        self.assertEqual(decimal(result["positions"][0], "modeled_closing_average_entry_price"), "100")
        f.pages["BTCUSDT"][1]["time"] = FIRST + 1
        from datetime import datetime, timezone
        f.evidence["trades"][1]["filled_at"] = datetime.fromtimestamp(
            (FIRST+1)/1000, timezone.utc).isoformat().replace("+00:00", "Z")
        with self.assertRaises(ValueError):
            f.review()

    def test_scope_pins_exact_opening_and_order_membership(self):
        for change in (
            lambda b: b.update(schema_version=True),
            lambda b: b.update(kind="other"),
            lambda b: b.update(account_scope_sha256="f"*64),
            lambda b: b.update(database_identity_sha256="f"*64),
            lambda b: b.update(journal_sha256="f"*64),
            lambda b: b.update(selection_sha256="f"*64),
            lambda b: b.update(report_sha256="f"*64),
            lambda b: b.update(trade_evidence_sha256="f"*64),
            lambda b: b.update(contracts_sha256="f"*64),
            lambda b: b["window"].update(start_inclusive=WINDOW["end_exclusive"]),
            lambda b: b["positions"].pop(),
            lambda b: b["positions"].reverse(),
            lambda b: b["positions"][0].update(quote_asset="USDC"),
            lambda b: b["positions"][0].update(basis_at=WINDOW["end_exclusive"]),
            lambda b: b["positions"][0].update(signed_quantity="0"),
            lambda b: b["positions"][0].update(average_entry_price="0"),
            lambda b: b["positions"][0].update(average_entry_price="-1"),
            lambda b: b["positions"][0].update(signed_quantity="1e-3"),
            lambda b: b["positions"][0].update(trade_ids_in_replay_order=["1","1"]),
            lambda b: b["positions"][0].update(trade_ids_in_replay_order=["1","99"]),
            lambda b: b["positions"][0].update(trade_ids_in_replay_order=[1,2]),
            lambda b: b["positions"][0].update(trade_ids_in_replay_order=["01","2"]),
            lambda b: b["positions"][0].update(extra=True),
        ):
            f = Fixture()
            f.basis_change = change
            with self.assertRaises(ValueError, msg=str(change)):
                f.review()

    def test_explicit_flat_basis_and_no_inferred_fee_or_funding(self):
        f = Fixture()
        f.basis_change = lambda b: b["positions"][0].update(
            signed_quantity="0", average_entry_price="0")
        f.pages["BTCUSDT"][0]["realizedPnl"] = "0"
        result = f.review()
        self.assertTrue(result["all_selected_realized_pnl_values_match"])
        self.assertEqual(decimal(result["positions"][0], "modeled_closing_signed_quantity"), "0.25")
        self.assertEqual(decimal(result["positions"][0], "modeled_signed_net"), "0")

    def test_identity_disagreement_and_unpaired_trades_never_compare_pnl(self):
        f = Fixture()
        f.pages["BTCUSDT"][0]["orderId"] = 99
        f.pages["ETHUSDC"][0]["id"] = 99
        result = f.review()
        self.assertEqual(result["comparison_counts"]["identity_disagreement"], 1)
        self.assertEqual(result["comparison_counts"]["oms_only"], 1)
        self.assertEqual(result["comparison_counts"]["venue_only"], 1)
        self.assertIsNone(result["modeled_fills"][0]["modeled_minus_venue"])
        self.assertIsNone(result["modeled_fills"][2]["venue_reported_realized_pnl"])
        self.assertEqual(result["venue_only_fills"][0]["exchange_trade_id"], "99")
        self.assertFalse(result["all_selected_realized_pnl_values_match"])

    def test_fraction_and_inventory_capacity_fail_closed(self):
        with self.assertRaises(ValueError):
            review.bounded(F(1, 2**review.MAX_RATIONAL_BITS))
        with self.assertRaises(ValueError):
            review.exact(F(2**review.MAX_RATIONAL_BITS))
        with patch.object(review, "MAX_REPLAY_FILLS", 2):
            with self.assertRaises(ValueError):
                Fixture().review()
        with patch.object(review, "MAX_RECEIPT", 1):
            with self.assertRaises(ValueError):
                Fixture().review()
        self.assertIsNone(review.exact(F(1, 10**57))["exact_decimal"])

    def test_cli_no_overwrite_pins_and_warning_exit_codes(self):
        f = Fixture()
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            captures = root/"captures"
            captures.mkdir()
            output = root/"receipt.json"
            def command():
                a, b, e, m, c, basis, pages = f.encode_pnl()
                cmd = [sys.executable, "-B", str(Path(review.__file__).resolve()),
                       "--capture-dir", str(captures), "--output", str(output)]
                for name, raw in (("selection", a), ("report", b), ("trade-evidence", e),
                                  ("manifest", m), ("contracts", c), ("opening-basis", basis)):
                    target = root/(name+".json")
                    target.write_bytes(raw)
                    cmd.extend(["--"+name, str(target), "--"+name+"-sha256", attest.sha(raw)])
                for key, raw in pages.items():
                    (captures/aggregate.capture_filename(key)).write_bytes(raw)
                return cmd
            cmd = command()
            result = subprocess.run(cmd, capture_output=True, check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
            original = output.read_bytes()
            self.assertTrue(json.loads(original)["all_selected_realized_pnl_values_match"])
            self.assertEqual(output.stat().st_mode & 0o777, 0o600)
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 1)
            self.assertEqual(output.read_bytes(), original)
            output.unlink()
            f.pages["BTCUSDT"][0]["realizedPnl"] = "0"
            cmd = command()
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 2)
            self.assertFalse(json.loads(output.read_bytes())["all_selected_realized_pnl_values_match"])
            output.unlink()
            cmd = command()
            (root/"opening-basis.json").write_bytes(b"{}")
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 1)
            self.assertFalse(output.exists())
            cmd = command()
            (captures/"BTCUSDT.json").write_bytes(b"[]")
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 1)
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
