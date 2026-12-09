"""Tests for historical USD-M mark-to-market valuation review."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import attest_execution_export as attest
import canary_audit as audit
import review_usdm_mark_to_market as mtm
import review_usdm_trade_evidence as trade_review
from test_review_usdm_realized_pnl import Fixture as PnlFixture
from test_review_spot_trade_aggregates import WINDOW


class MarkToMarketTests(unittest.TestCase):
    def _write_inputs(self, root, marks_override=None):
        fx = PnlFixture()
        a, b, e, m, c, basis, pages = fx.encode_pnl()
        receipt = trade_review.compare(a, b, e, m, c, lambda key, _: pages[key])
        marks = {
            "schema_version": 1,
            "kind": mtm.KIND,
            "account_scope_sha256": receipt["account_scope_sha256"],
            "database_identity_sha256": receipt["database_identity_sha256"],
            "journal_sha256": receipt["journal_sha256"],
            "selection_sha256": receipt["selection_sha256"],
            "report_sha256": receipt["report_sha256"],
            "contracts_sha256": receipt["contracts_sha256"],
            "window": receipt["window"],
            "marks": [
                {
                    "symbol": "BTCUSDT",
                    "quote_asset": "USDT",
                    "mark_at": WINDOW["end_exclusive"],
                    "mark_price": "120",
                    "source": "binance_usdm_markPriceKlines_1m",
                },
                {
                    "symbol": "ETHUSDC",
                    "quote_asset": "USDC",
                    "mark_at": WINDOW["end_exclusive"],
                    "mark_price": "140",
                    "source": "binance_usdm_markPriceKlines_1m",
                },
            ],
        }
        if marks_override:
            marks_override(marks)
        marks_bytes = audit.canonical(marks)

        capture_dir = root / "captures"
        capture_dir.mkdir(mode=0o700)
        for symbol, rows in pages.items():
            (capture_dir / f"{symbol}.json").write_bytes(rows if isinstance(rows, bytes) else audit.canonical(rows))

        files = {
            "selection": a,
            "report": b,
            "trade-evidence": e,
            "manifest": m,
            "contracts": c,
            "opening-basis": basis,
            "marks": marks_bytes,
        }
        args = []
        for name, content in files.items():
            path = root / f"{name}.json"
            path.write_bytes(content)
            args.extend([f"--{name}", str(path), f"--{name}-sha256", attest.sha(content)])
        out = root / "mtm.json"
        args.extend(["--capture-dir", str(capture_dir), "--output", str(out)])
        return args, out

    def test_exact_mark_to_market_valuation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            root.chmod(0o700)
            args, out = self._write_inputs(root)
            res = subprocess.run(
                [sys.executable, "-B", str(Path(mtm.__file__).resolve()), *args],
                capture_output=True, text=True, timeout=15,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            result = json.loads(out.read_bytes())
            self.assertEqual(result["kind"], mtm.RECEIPT_KIND)
            self.assertIs(result["regulatory_certification"], False)
            self.assertIs(result["submission_authorized"], False)
            by_sym = {row["symbol"]: row for row in result["positions"]}
            self.assertEqual(set(by_sym), {"BTCUSDT", "ETHUSDC"})
            self.assertEqual(by_sym["BTCUSDT"]["mark_price"]["exact_decimal"], "120")
            self.assertEqual(by_sym["ETHUSDC"]["mark_price"]["exact_decimal"], "140")
            self.assertIn("USDT", result["totals_by_quote_asset"])
            self.assertIn("USDC", result["totals_by_quote_asset"])

    def test_refuses_wrong_mark_timestamp_or_nonpositive_price(self):
        for mutator in (
            lambda m: m["marks"][0].__setitem__("mark_at", WINDOW["start_inclusive"]),
            lambda m: m["marks"][0].__setitem__("mark_price", "0"),
            lambda m: m["marks"].pop(),
        ):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                root.chmod(0o700)
                args, _ = self._write_inputs(root, marks_override=mutator)
                res = subprocess.run(
                    [sys.executable, "-B", str(Path(mtm.__file__).resolve()), *args],
                    capture_output=True, text=True, timeout=15,
                )
                self.assertEqual(res.returncode, 1)


if __name__ == "__main__":
    unittest.main()
