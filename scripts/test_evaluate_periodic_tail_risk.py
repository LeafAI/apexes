"""Empirical tail-risk arithmetic and selected input boundary regressions."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal, localcontext
from fractions import Fraction
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import evaluate_periodic_tail_risk as tail
import evaluate_periodic_equity as periodic
from test_evaluate_periodic_equity import report


def evaluate(raw, confidence="0.5", **options):
    return tail.evaluate(raw, periodic.digest(raw),
                         period_seconds=options.pop("period_seconds", 60),
                         confidence=confidence, **options)


def paired(primary, reference, confidence="0.5", **options):
    return evaluate(primary, confidence, reference_raw=reference,
                    reference_sha256=periodic.digest(reference), **options)


def curve_for_losses(losses):
    # Direct exact rational test fixture for the metric function. The
    # actual CLI parser is exercised with retained decimal equity below.
    start = periodic.timestamp("2026-01-01T00:00:00Z")
    return [(start+i*60*10**9, Decimal(1)) for i in range(len(losses)+1)]


def direct(losses, confidence):
    losses = list(map(Fraction, losses))
    return tail.tail_metrics(losses, curve_for_losses(losses), Fraction(confidence))


class ArithmeticTests(unittest.TestCase):
    def near(self, actual, expected):
        with localcontext() as ctx:
            ctx.prec = 80
            if isinstance(expected, Fraction):
                expected = Decimal(expected.numerator)/Decimal(expected.denominator)
            self.assertLess(abs(Decimal(actual)-expected),
                            max(Decimal("1e-32"), abs(expected)*Decimal("1e-32")))

    def test_integer_mass_uses_nearest_rank_and_strictly_worst_tail(self):
        # Ascending signed losses: -20%, 0, 10%, 30%.
        result = direct(["-.2", "0", ".1", ".3"], ".5")
        self.assertEqual(result["ascending_quantile_rank"], 2)
        self.assertEqual(result["historical_var"], "0")
        self.near(result["historical_expected_shortfall"], Decimal(".2"))
        self.assertEqual(result["tail_full_observations"], 2)
        self.assertEqual(result["tail_boundary_weight"], "0")
        self.assertEqual(result["tail_effective_observations"], "2")
        self.assertEqual(result["tail_contributing_observations"], 2)
        self.assertEqual(result["strictly_above_var_count"], 2)
        self.assertEqual(result["equal_to_var_count"], 1)
        self.assertEqual(result["below_var_count"], 1)
        self.assertEqual(result["loss_observations"], 2)
        self.assertEqual(result["gain_observations"], 1)
        self.assertEqual(result["zero_observations"], 1)

    def test_fractional_mass_weights_next_worst_exactly(self):
        result = direct([".1", ".4", "-.1", ".2", ".3"], ".7")
        # 1.5 sample masses: all .4 and half .3.
        self.assertEqual(result["ascending_quantile_rank"], 4)
        self.near(result["historical_var"], Decimal(".3"))
        self.near(result["historical_expected_shortfall"], Fraction(11,30))
        self.assertEqual(result["tail_full_observations"], 1)
        self.assertEqual(result["tail_boundary_weight"], "0.5")
        self.assertEqual(result["tail_effective_observations"], "1.5")
        self.assertEqual(result["tail_contributing_observations"], 2)

    def test_ties_do_not_expand_tail_mass_or_change_quantile(self):
        result = direct([".4", ".4", ".4", ".1", ".1"], ".7")
        self.assertEqual(result["strictly_above_var_count"], 0)
        self.assertEqual(result["equal_to_var_count"], 3)
        self.assertEqual(result["below_var_count"], 2)
        self.assertEqual(result["tail_contributing_observations"], 2)
        self.near(result["historical_var"], Decimal(".4"))
        self.near(result["historical_expected_shortfall"], Decimal(".4"))
        self.assertEqual(result["worst_return_start_utc"], "2026-01-01T00:00:00Z")
        self.assertEqual(result["worst_return_end_utc"], "2026-01-01T00:01:00Z")

    def test_signed_negative_tail_is_not_floored_to_zero(self):
        result = evaluate(report(["1", "2", "4", "8", "16"]))["primary"]
        self.assertEqual(result["historical_var"], "-1")
        self.assertEqual(result["historical_expected_shortfall"], "-1")
        self.assertEqual(result["gain_observations"], 4)
        self.assertEqual(result["loss_observations"], 0)
        self.assertEqual(result["worst_observed_loss"], "-1")

    def test_flat_curve_reports_observed_zero(self):
        result = evaluate(report(["5", "5", "5"]))["primary"]
        for key in ("historical_var", "historical_expected_shortfall", "worst_observed_loss"):
            self.assertEqual(result[key], "0")
        self.assertEqual(result["zero_observations"], 2)
        self.assertEqual(result["equal_to_var_count"], 2)

    def test_real_equity_loss_sign_rank_and_worst_interval(self):
        result = evaluate(report(["100", "110", "99", "99", "49.5"]))["primary"]
        # -0.1, +0.1, zero, +0.5
        self.assertEqual(result["historical_var"], "0")
        self.near(result["historical_expected_shortfall"], Decimal(".3"))
        self.assertEqual(result["worst_return_start_utc"], "2026-01-01T00:03:00Z")
        self.assertEqual(result["worst_return_end_utc"], "2026-01-01T00:04:00Z")

    def test_paired_active_losses_are_not_difference_of_quantiles(self):
        primary = report(["100", "50", "100", "50", "100"])
        reference = report(["100", "200", "100", "200", "100"])
        result = paired(primary, reference)
        p,r,a = (result[key] for key in ("primary","reference","active"))
        # Primary and reference have the same marginal loss distribution
        # but opposite ordering, generating active losses of +/-1.5.
        self.assertEqual(p["historical_var"], r["historical_var"])
        self.assertEqual(p["historical_expected_shortfall"], r["historical_expected_shortfall"])
        self.near(a["historical_var"], Decimal("-1.5"))
        self.near(a["historical_expected_shortfall"], Decimal("1.5"))
        self.assertEqual(a["loss_observations"], 2)
        self.assertEqual(a["gain_observations"], 2)
        self.assertEqual(a["worst_return_start_utc"], "2026-01-01T00:00:00Z")
        self.assertEqual(result["active_loss_convention"], "reference_return_minus_primary_return")

    def test_identical_equity_returns_different_selected_reports_zero_active(self):
        p = report(["100", "80", "120"])
        r = report(["200", "160", "240"])
        result = paired(p,r)
        self.assertEqual(result["active"]["historical_expected_shortfall"], "0")
        self.assertEqual(result["active"]["equal_to_var_count"], 2)

    def test_extreme_exact_ratios_order_before_decimal_rounding(self):
        # Distinct exact ratios may share the same 34-digit rendering.
        a = Fraction(1,10**55)
        b = Fraction(1,10**55+1)
        self.assertGreater(a,b)
        result = direct([b,a,0,0], ".75")
        self.assertEqual(result["strictly_above_var_count"],1)
        self.assertEqual(result["equal_to_var_count"],1)
        self.assertEqual(result["worst_return_start_utc"],"2026-01-01T00:01:00Z")
        self.assertEqual(Decimal(result["historical_var"]),Decimal(result["worst_observed_loss"]))

    def test_decimal_domain_extreme_equity_is_finite(self):
        result = evaluate(report(["0.0000000000000000000000000001",
                                  "79228162514264337593543950335",
                                  "0.0000000000000000000000000001"]))["primary"]
        self.assertLess(Decimal(result["historical_var"]), Decimal("-1e55"))
        self.assertEqual(result["loss_observations"],1)
        self.assertEqual(result["gain_observations"],1)
        self.assertEqual(Decimal(result["historical_expected_shortfall"]),Decimal(1))

    def test_exact_sample_mass_minimum_boundary(self):
        values = ["100"]*21
        result = evaluate(report(values), "0.95")["primary"]
        self.assertEqual(result["tail_effective_observations"],"1")
        self.assertEqual(result["ascending_quantile_rank"],19)
        with self.assertRaises(ValueError):
            evaluate(report(values[:-1]), "0.95")
        with self.assertRaises(ValueError):
            evaluate(report(values), "0.9500000000000000000000000001")

    def test_quantile_and_tail_match_independent_fraction_oracle(self):
        # Independent ascending formulation, exact Fraction arithmetic
        # for small samples. Include arbitrary nonterminating rationals.
        import random
        rng = random.Random(7482)
        for count in (4,5,9,17,31):
            losses = [Fraction(rng.randint(-20,20),rng.randint(1,23)) for _ in range(count)]
            for confidence in (".5",".6",".75"):
                c = Fraction(confidence)
                if count*(1-c)<1:
                    continue
                result = direct(losses, confidence)
                ascending = sorted(losses)
                index = -(-(count*c).numerator//(count*c).denominator)-1
                self.near(result["historical_var"], ascending[index])
                # Integrate the empirical quantile step function over
                # probability interval [confidence, 1].
                weighted = sum((max(Fraction(0), Fraction(i+1,count)
                                    -max(c,Fraction(i,count)))*v
                                for i,v in enumerate(ascending)), Fraction(0))
                self.near(result["historical_expected_shortfall"],weighted/(1-c))
                self.assertEqual(result["strictly_above_var_count"],
                                 sum(x>ascending[index] for x in losses))

    def test_maximum_return_count_has_bounded_summary(self):
        # Exercise full supported cardinality without creating unbounded
        # output or a list of worst-observation diagnostics.
        raw = report(["100"]*periodic.MAX_POINTS)
        result = evaluate(raw, "0.999")
        self.assertEqual(result["sample_count"],periodic.MAX_POINTS)
        self.assertEqual(result["primary"]["tail_full_observations"],99)
        self.assertEqual(result["primary"]["tail_boundary_weight"],"0.999")
        self.assertLess(len(json.dumps(result)),4096)


class SelectionTests(unittest.TestCase):
    def test_invalid_confidence_and_type(self):
        raw = report(["100","90","80"])
        for invalid in ("0.49","0.9991","1","-0.5","5e-1",True,None,
                        "0.50000000000000000000000000001"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                evaluate(raw,invalid)

    def test_selection_and_legacy_metrics_are_not_trusted(self):
        raw = report(["100","80","100"])
        with self.assertRaises(ValueError):
            tail.evaluate(raw,"a"*64,period_seconds=60,confidence=".5")
        result = evaluate(raw)
        self.assertIs(result["source_equity_selected"],True)
        for key in ("cash_flow_adjusted","independent_source_provenance_verified",
                    "strategy_reexecuted","predictive_risk_qualified","deployment_authorized"):
            self.assertIs(result[key],False)
        self.assertIsNone(result["reference"])
        self.assertIsNone(result["active"])
        self.assertIsNone(result["active_loss_convention"])
        altered = json.loads(raw)
        altered["overall"] = {"var":"1000000000","expected_shortfall":"1"}
        other = evaluate(json.dumps(altered).encode())
        self.assertEqual(other["primary"],result["primary"])

    def test_partial_wrong_identical_reference_refused(self):
        primary = report(["100","90","80"])
        reference = report(["100","110","120"])
        for options in ({"reference_raw":reference},
                        {"reference_sha256":periodic.digest(reference)},
                        {"reference_raw":reference,"reference_sha256":"b"*64},
                        {"reference_raw":primary,"reference_sha256":periodic.digest(primary)}):
            with self.assertRaises(ValueError):
                evaluate(primary,**options)

    def test_exact_nanosecond_horizon_and_offset_equivalence(self):
        p = report(["100","90","80"],stamps=[
            "2026-01-01T00:00:00.123456789Z","2026-01-01T00:01:00.123456789Z",
            "2026-01-01T00:02:00.123456789Z"])
        r = report(["100","95","85"],stamps=[
            "2026-01-01T09:00:00.123456789+09:00","2026-01-01T09:01:00.123456789+09:00",
            "2026-01-01T09:02:00.123456789+09:00"])
        result=paired(p,r)
        self.assertEqual(result["first_sample_utc"],"2026-01-01T00:00:00.123456789Z")
        with self.assertRaises(ValueError):
            paired(p,r.replace(b"123456789",b"123456788"))
        with self.assertRaises(ValueError):
            paired(p,report(["100","90","80","70"]))

    def test_bad_report_boundaries(self):
        for raw in (b"",b"{}",b'{"equity_curve":[],"equity_curve":[]}',
                    report(["1","0","2"]),report(["1","-1","2"]),
                    report(["1","2","3"],step=61),
                    report(["1","2","3"],stamps=["2026-01-01T00:00:00Z"]*3)):
            with self.subTest(raw=raw), self.assertRaises((ValueError,tail.evidence.AcquisitionError)):
                evaluate(raw)

    def test_cli_is_deterministic_and_refuses_without_positive_output(self):
        raw = report(["100","80","100"])
        ref = report(["100","90","100"])
        with tempfile.TemporaryDirectory() as tmp:
            before,after = Path(tmp)/"primary.json",Path(tmp)/"reference.json"
            before.write_bytes(raw)
            after.write_bytes(ref)
            cli = Path(tail.__file__)
            args=[sys.executable,"-B",str(cli),"--report",str(before),
                  "--sha256",periodic.digest(raw),"--period-seconds","60",
                  "--confidence","0.5","--reference",str(after),
                  "--reference-sha256",periodic.digest(ref)]
            first=subprocess.run(args,capture_output=True,check=True,timeout=10)
            second=subprocess.run(args,capture_output=True,check=True,timeout=10)
            self.assertEqual(first.stdout,second.stdout)
            receipt=json.loads(first.stdout)
            self.assertEqual(receipt["reference_sha256"],periodic.digest(ref))
            self.assertEqual(receipt["primary_sha256"],periodic.digest(raw))
            after.write_bytes(raw)
            refused=subprocess.run(args,capture_output=True,timeout=10)
            self.assertNotEqual(refused.returncode,0)
            self.assertEqual(refused.stdout,b"")
            self.assertEqual(before.read_bytes(),raw)
            self.assertEqual(after.read_bytes(),raw)


if __name__ == "__main__":
    unittest.main()
