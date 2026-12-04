"""Independent arithmetic and selected-report boundary regressions."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal, localcontext
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import evaluate_periodic_equity as evaluation


def report(equities, *, step=60, start=None, stamps=None):
    start = start or datetime(2026, 1, 1, tzinfo=timezone.utc)
    if stamps is None:
        stamps = [(start + timedelta(seconds=i*step)).isoformat()
                  for i in range(len(equities))]
    # Legacy metrics are deliberately irrelevant to the independent projection.
    return json.dumps({"overall": {"sharpe": "99999"},
                       "equity_curve": list(zip(stamps, equities))}).encode()


def evaluate(raw, **kwargs):
    options = {"period_seconds": 60, "target": "0"}
    options.update(kwargs)
    return evaluation.evaluate(raw, evaluation.digest(raw), **options)


class ArithmeticTests(unittest.TestCase):
    def near(self, actual, expected):
        with localcontext() as ctx:
            ctx.prec = 60
            self.assertLess(abs(Decimal(actual) - expected), Decimal("1e-30"))

    def test_two_symmetric_returns(self):
        result = evaluate(report(["100", "110", "99"]))
        metrics = result["primary"]
        self.assertEqual(metrics["initial_equity"], "100")
        self.assertEqual(metrics["final_equity"], "99")
        self.assertEqual(metrics["equity_change"], "-1")
        self.assertEqual(Decimal(metrics["total_return"]), Decimal("-.01"))
        self.assertEqual(Decimal(metrics["max_sampled_drawdown"]), Decimal(".1"))
        self.assertEqual(metrics["mean_period_return"], "0")
        self.assertEqual(metrics["period_sharpe"], "0")
        self.assertEqual(metrics["period_sortino"], "0")
        with localcontext() as ctx:
            ctx.prec = 60
            self.near(metrics["sample_period_volatility"], Decimal(".02").sqrt())
            self.near(metrics["target_downside_deviation"], Decimal(".005").sqrt())
        self.assertEqual([metrics[k] for k in ("positive_periods", "negative_periods",
                                             "flat_periods", "below_target_periods")], [1, 1, 0, 1])
        self.assertIsNone(metrics["annualized"])
        self.assertEqual(result["sample_count"], 3)
        self.assertEqual(result["return_count"], 2)

    def test_nonzero_target_and_annualization(self):
        metrics = evaluate(report(["100", "120", "120"], step=86400),
                           period_seconds=86400, target="0.05", annualize=True)["primary"]
        self.assertEqual(Decimal(metrics["mean_period_return"]), Decimal(".1"))
        self.assertEqual(Decimal(metrics["mean_period_excess_return"]), Decimal(".05"))
        self.assertEqual(metrics["below_target_periods"], 1)
        with localcontext() as ctx:
            ctx.prec = 60
            volatility = Decimal(".02").sqrt()
            downside = Decimal(".00125").sqrt()
            self.near(metrics["period_sharpe"], Decimal(".05")/volatility)
            self.near(metrics["period_sortino"], Decimal(".05")/downside)
            self.near(metrics["annualized"]["volatility"], volatility*Decimal(365).sqrt())
            self.near(metrics["annualized"]["sharpe"], Decimal(".05")/volatility*Decimal(365).sqrt())
            self.near(metrics["annualized"]["sortino"], Decimal(".05")/downside*Decimal(365).sqrt())
        self.assertEqual(Decimal(metrics["annualized"]["periods_per_365_day_year"]), 365)

    def test_flat_and_constant_positive_returns_have_undefined_ratios(self):
        for equities in (["100", "100", "100"], ["10", "20", "40", "80"]):
            metrics = evaluate(report(equities), annualize=True)["primary"]
            self.assertEqual(metrics["sample_period_volatility"], "0")
            self.assertIsNone(metrics["period_sharpe"])
            self.assertIsNone(metrics["period_sortino"])
            self.assertIsNone(metrics["annualized"]["sharpe"])

    def test_repeating_constant_returns_are_not_spurious_variance(self):
        metrics = evaluate(report(["27", "36", "48", "64"]))["primary"]
        self.assertEqual(metrics["sample_period_volatility"], "0")
        self.assertIsNone(metrics["period_sharpe"])

    def test_sampled_drawdown_uses_running_peak(self):
        metrics = evaluate(report(["100", "80", "120", "90", "130", "65"]))["primary"]
        self.assertEqual(Decimal(metrics["max_sampled_drawdown"]), Decimal(".5"))
        self.assertEqual(Decimal(metrics["total_return"]), Decimal("-.35"))

    def test_native_equity_change_preserves_small_value(self):
        metrics = evaluate(report(["0.0000000000000000000000000001", "1",
                                   "79228162514264337593543950335"]))["primary"]
        self.assertEqual(metrics["equity_change"], "79228162514264337593543950334.9999999999999999999999999999")
        self.assertGreater(Decimal(metrics["total_return"]), Decimal("1e55"))

    def test_reference_tracking_error_and_counts(self):
        raw = report(["100", "110", "99"])
        ref = report(["200", "200", "200"])
        result = evaluate(raw, reference_raw=ref, reference_sha256=evaluation.digest(ref))
        compared = result["comparison"]
        with localcontext() as ctx:
            ctx.prec = 60
            self.near(compared["sample_period_tracking_error"], Decimal(".02").sqrt())
        self.assertEqual(compared["period_information_ratio"], "0")
        self.assertEqual(compared["outperforming_periods"], 1)
        self.assertEqual(compared["underperforming_periods"], 1)
        self.assertEqual(compared["equal_periods"], 0)
        self.assertEqual(result["reference"]["total_return"], "0")

    def test_reference_scale_invariance_and_undefined_information_ratio(self):
        ref = report(["200", "220", "198"])
        result = evaluate(report(["100", "110", "99"]), annualize=True,
                          reference_raw=ref, reference_sha256=evaluation.digest(ref))
        self.assertEqual(result["comparison"]["equal_periods"], 2)
        self.assertEqual(result["comparison"]["sample_period_tracking_error"], "0")
        self.assertIsNone(result["comparison"]["period_information_ratio"])
        self.assertIsNone(result["comparison"]["annualized"]["information_ratio"])


class InputTests(unittest.TestCase):
    def test_nanosecond_and_equivalent_timezone_alignment(self):
        raw = report(["1", "2", "1"], stamps=[
            "2026-01-01T00:00:00.000000001Z", "2026-01-01T00:01:00.000000001Z",
            "2026-01-01T00:02:00.000000001Z"])
        ref = report(["2", "4", "2"], stamps=[
            "2026-01-01T09:00:00.000000001+09:00", "2026-01-01T09:01:00.000000001+09:00",
            "2026-01-01T09:02:00.000000001+09:00"])
        result = evaluate(raw, reference_raw=ref, reference_sha256=evaluation.digest(ref))
        self.assertEqual(result["first_sample_utc"], "2026-01-01T00:00:00.000000001Z")
        self.assertEqual(result["comparison"]["equal_periods"], 2)
        bad = raw.replace(b"00:01:00.000000001", b"00:01:00.000000002")
        with self.assertRaisesRegex(ValueError, "irregular"):
            evaluate(bad)

    def test_invalid_timestamps(self):
        for invalid in ("2026-01-01T24:00:00Z", "2026-01-01T00:60:00Z",
                        "2026-01-01T00:00:60Z", "2026-01-01T00:00:00+00:60",
                        "2026-02-30T00:00:00Z", "2026-01-01T00:00:00",
                        "2026-01-01T00:00:00.1234567890Z"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                evaluation.timestamp(invalid)

    def test_decimal_and_equity_bounds(self):
        for invalid in ("0", "-1", "1e3", "NaN", "01", True, None,
                        "0.00000000000000000000000000001", "79228162514264337593543950336"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                evaluate(report(["100", invalid, "100"]))
        self.assertEqual(evaluate(report([100, 110.5, 100]))["primary"]["total_return"], "0")

    def test_missing_duplicate_regressing_or_irregular_samples(self):
        for raw in (report(["1", "2"]), report(["1", "2", "3"], step=61),
                    report(["1", "2", "3"], step=0), report(["1", "2", "3"], step=-60)):
            with self.assertRaises(ValueError):
                evaluate(raw)
        with patch.object(evaluation, "MAX_POINTS", 2), self.assertRaises(ValueError):
            evaluate(report(["1", "2", "3"]))

    def test_period_and_target_configuration(self):
        raw = report(["1", "2", "3"])
        for period in (0, -1, True, evaluation.MAX_PERIOD+1):
            with self.assertRaises(ValueError):
                evaluate(raw, period_seconds=period)
        for target in ("-1", "1.01", True):
            with self.assertRaises(ValueError):
                evaluate(raw, target=target)
        with self.assertRaises(ValueError):
            evaluate(raw, annualize=1)

    def test_reference_digest_and_exact_horizon(self):
        raw = report(["1", "2", "3"])
        ref = report(["1", "2", "3"], start=datetime(2026, 1, 2, tzinfo=timezone.utc))
        with self.assertRaisesRegex(ValueError, "horizon"):
            evaluate(raw, reference_raw=ref, reference_sha256=evaluation.digest(ref))
        with self.assertRaises(ValueError):
            evaluate(raw, reference_raw=raw, reference_sha256=evaluation.digest(raw))
        with self.assertRaises(ValueError):
            evaluate(raw, reference_raw=ref, reference_sha256="0"*64)
        with self.assertRaises(ValueError):
            evaluate(raw, reference_raw=ref)
        with self.assertRaises(ValueError):
            evaluation.evaluate(raw, "0"*64, period_seconds=60, target="0")

    def test_strict_json_and_report_shape(self):
        for raw in (b'{"equity_curve":[],"equity_curve":[]}', b'{"equity_curve":NaN}',
                    b'{}', b'[]', b'{"equity_curve":[1,2,3]}'):
            with self.assertRaises((ValueError, evaluation.evidence.AcquisitionError)):
                evaluate(raw)
        with patch.object(evaluation, "MAX_INPUT", 10), self.assertRaises(ValueError):
            evaluate(report(["1", "2", "3"]))

    def test_receipt_claims_are_explicitly_limited(self):
        result = evaluate(report(["1", "2", "3"]))
        self.assertIs(result["source_equity_selected"], True)
        for key in ("cash_flow_adjusted", "independent_source_provenance_verified",
                    "strategy_reexecuted", "deployment_authorized"):
            self.assertIs(result[key], False)
        self.assertIsNone(result["reference"])
        self.assertIsNone(result["comparison"])
        self.assertIsNone(result["annualization_convention"])


class FileTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "report.json"
        self.raw = report(["100", "110", "99"])
        self.path.write_bytes(self.raw)
        self.selected = evaluation.digest(self.raw)

    def test_exact_input_and_nonregular_refusal(self):
        result = evaluation.evaluate_files(self.path, self.selected, period_seconds=60, target="0")
        self.assertEqual(result["primary_sha256"], self.selected)
        self.path.write_bytes(self.raw+b" ")
        with self.assertRaises(ValueError):
            evaluation.evaluate_files(self.path, self.selected, period_seconds=60, target="0")
        link = self.path.with_name("link")
        link.symlink_to(self.path)
        with self.assertRaises(OSError):
            evaluation.evaluate_files(link, evaluation.digest(self.path.read_bytes()),
                                      period_seconds=60, target="0")

    def test_cli_refusal_has_no_receipt(self):
        for selected, status in ((self.selected, 0), ("0"*64, 1)):
            result = subprocess.run([sys.executable, evaluation.__file__, "--report", str(self.path),
                                     "--sha256", selected, "--period-seconds", "60",
                                     "--target-per-period", "0"],
                                    capture_output=True, text=True, timeout=5)
            self.assertEqual(result.returncode, status, result.stderr)
            if status:
                self.assertEqual(result.stdout, "")
                self.assertIn("refused", result.stderr)
            else:
                self.assertEqual(json.loads(result.stdout)["primary_sha256"], self.selected)


if __name__ == "__main__":
    unittest.main()
