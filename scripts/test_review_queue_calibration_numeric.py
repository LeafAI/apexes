"""Selected numeric queue evidence: independent exact-domain offline regressions."""
import copy
from decimal import Decimal, localcontext
from fractions import Fraction
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import qualify_queue_calibration as base
import review_queue_calibration_numeric as numeric
from test_qualify_queue_calibration import FIXTURE, encode, fixture_report


class ArithmeticTests(unittest.TestCase):
    def setUp(self):
        self.root = json.loads(FIXTURE.read_bytes())
        self.report = fixture_report(self.root)

    def review(self):
        return numeric.review_arithmetic(self.root, self.report)

    def test_fixture_and_read_only(self):
        before = copy.deepcopy((self.root, self.report))
        result = self.review()
        self.assertEqual(result, {
            "training_samples": 2, "holdout_samples": 2, "training_factors_checked": 5,
            "exact_training_minima": 1, "training_candidates_within_rounding_band": 1,
            "selected_factor_is_exact_minimum": True,
            "score_absolute_tolerance": "0.00000000000000000001",
        })
        self.assertEqual((self.root, self.report), before)

    def test_exact_decimal_domain(self):
        for value, expected in (("0.125", Fraction(1, 8)), (Decimal("1E-28"), Fraction(1, 10**28)),
                                (2, Fraction(2)), ("-0.3", Fraction(-3, 10)),
                                (str(numeric.MAX_COEFFICIENT), Fraction(numeric.MAX_COEFFICIENT))):
            self.assertEqual(numeric.exact(value), expected)
        for value in (True, 1.0, [], "1e-5", " 1", "1_0", "NaN", "Infinity",
                      Decimal("1E-100000000"), Decimal("1E+100000000"),
                      str(numeric.MAX_COEFFICIENT+1), "0."+"1"*29):
            with self.subTest(value=value), self.assertRaises(ValueError):
                numeric.exact(value)

    def test_exact_intermediate_domain(self):
        for value in (Fraction(1, 3), Fraction(1, 10**29),
                      Fraction(numeric.MAX_COEFFICIENT+1)):
            with self.subTest(value=value), self.assertRaises(ValueError):
                numeric.representable(value)
        self.assertEqual(numeric.representable(Fraction(1, 2**28)), Fraction(1, 2**28))
        sample = numeric.Sample("x", Fraction(1), Fraction(0), Fraction(1, 10**28), Fraction(1))
        with self.assertRaisesRegex(ValueError, "rounding"):
            numeric.predict(sample, Fraction(1, 10))

    def test_prediction_saturates_at_quantity_and_never_negative(self):
        sample = numeric.Sample("x", Fraction(4), Fraction(1), Fraction(8), Fraction(5))
        for factor, expected in ((0, 4), (Fraction(1, 4), 3), (Fraction(1, 2), 1), (1, 0)):
            self.assertEqual(numeric.predict(sample, Fraction(factor)), expected)

    def test_causal_at_or_better_liquidity_and_eligible_aggressor(self):
        # For each side, split the eight visible units across best and
        # at-limit prices. Worse depth and ineligible prints do not count.
        for row in self.root["observations"]:
            snapshot = row["snapshot"]
            if row["side"] == "Buy":
                snapshot["bids"] = [
                    {"price": "100.5", "quantity": "2"},
                    {"price": "100", "quantity": "6"},
                    {"price": "99", "quantity": "99"},
                ]
                worse_price = "100.5"
            else:
                snapshot["asks"] = [
                    {"price": "100.5", "quantity": "2"},
                    {"price": "101", "quantity": "6"},
                    {"price": "102", "quantity": "99"},
                ]
                worse_price = "100.5"
            trade = row["trades"][0]
            row["trades"].extend([
                dict(trade, trade_id=trade["trade_id"]+"-side", side=row["side"], quantity="999"),
                dict(trade, trade_id=trade["trade_id"]+"-price", price=worse_price, quantity="999"),
            ])
        self.assertEqual(self.review()["exact_training_minima"], 1)

    def test_snapshot_and_trade_schema_or_causality_refusals(self):
        changes = [
            ("snapshot", "is_snapshot", False),
            ("snapshot", "sequence", True),
            ("snapshot", "sequence", -1),
            ("snapshot", "source_range", {"first": 1, "last": 1}),
            ("snapshot", "symbol", "OTHER"),
            ("snapshot", "timestamp", "2026-01-01T00:00:09.899999999Z"),
            ("snapshot", "timestamp", "2026-01-01T00:00:10.000000001Z"),
            ("snapshot", "bids", []),
            ("snapshot", "bids", [{"price": "101", "quantity": "8"}]),
            ("snapshot", "bids", [{"price": "100", "quantity": "0"}]),
            ("snapshot", "bids", [{"price": "99", "quantity": "8"},
                                  {"price": "100", "quantity": "1"}]),
            ("snapshot", "bids", [{"price": "100", "quantity": "8"},
                                  {"price": "100", "quantity": "1"}]),
            ("snapshot", "extra", "not part of schema"),
            ("trade", "symbol", "OTHER"), ("trade", "venue", "Okx"),
            ("trade", "side", None), ("trade", "side", "Unknown"),
            ("trade", "trade_id", ""), ("trade", "trade_id", None),
            ("trade", "timestamp", "2026-01-01T00:00:10Z"),
            ("trade", "timestamp", "2026-01-01T00:00:13.000000001Z"),
            ("trade", "quantity", "0"), ("trade", "price", "-1"),
            ("trade", "extra", "not part of schema"),
            ("order", "side", "Unknown"), ("order", "limit_price", "101"),
            ("order", "limit_price", "99"), ("order", "quantity", "0"),
            ("order", "observed_filled", "5"), ("order", "extra", True),
        ]
        original = copy.deepcopy(self.root)
        for scope, key, value in changes:
            with self.subTest(scope=scope, key=key, value=value), self.assertRaises(ValueError):
                self.root = copy.deepcopy(original)
                row = self.root["observations"][0]
                target = row["snapshot"] if scope == "snapshot" else row["trades"][0] if scope == "trade" else row
                target[key] = value
                self.review()

    def test_duplicate_trade_across_training_and_holdout(self):
        self.root["observations"][2]["trades"][0]["trade_id"] = self.root["observations"][0]["trades"][0]["trade_id"]
        with self.assertRaisesRegex(ValueError, "duplicate trade"):
            self.review()

    def test_unordered_trades_refused_even_when_ineligible(self):
        row = self.root["observations"][0]
        trade = row["trades"][0]
        row["trades"].append(dict(trade, trade_id="early", side="Buy",
                                  timestamp="2026-01-01T00:00:10.5Z"))
        with self.assertRaisesRegex(ValueError, "noncausal trade"):
            self.review()

    def test_exact_snapshot_age_and_trade_end_boundary(self):
        row = self.root["observations"][0]
        row["snapshot"]["timestamp"] = "2026-01-01T09:00:09.9+09:00"
        row["trades"][0]["timestamp"] = row["observed_until"]
        self.review()

    def test_maker_label_requires_eligible_volume(self):
        self.root["observations"][0]["trades"][0]["quantity"] = "1"
        with self.assertRaisesRegex(ValueError, "maker label"):
            self.review()

    def test_fabricated_quantity_passes_structural_but_not_numeric_review(self):
        for field, value in (("visible_ahead", "9"), ("eligible_volume", "8"),
                             ("predicted_filled", "2")):
            with self.subTest(field=field):
                self.report = fixture_report(self.root)
                self.report["holdout_predictions"][0][field] = value
                base.report_shape(self.root, self.report)
                with self.assertRaisesRegex(ValueError, "numeric holdout quantity"):
                    self.review()

    def test_fabricated_score_passes_structural_but_not_numeric_review(self):
        for where, key, value in (
                ("training", "mean_observed_fill_fraction", "0.9"),
                ("training", "mean_predicted_fill_fraction", "0.9"),
                ("training", "mean_absolute_fill_fraction_error", "0.9"),
                ("holdout", "mean_predicted_fill_fraction", "0.9"),
                ("holdout", "mean_absolute_fill_fraction_error", "0.9")):
            with self.subTest(where=where, key=key):
                self.report = fixture_report(self.root)
                target = self.report["training_candidates"][0]["training"] if where == "training" else self.report["holdout"]
                target[key] = value
                base.report_shape(self.root, self.report)
                with self.assertRaisesRegex(ValueError, "numeric score fraction"):
                    self.review()

    def test_fabricated_training_full_fill_counts(self):
        score = self.report["training_candidates"][0]["training"]
        score.update(predicted_full_fills=0, full_fill_mismatches=0)
        base.report_shape(self.root, self.report)
        with self.assertRaisesRegex(ValueError, "numeric score count"):
            self.review()

    def test_fraction_tolerance_at_boundary_and_exact_full_fill_counts(self):
        group = [numeric.Sample("x", Fraction(3), Fraction(1), Fraction(0), Fraction(2))]
        computed, predictions = numeric.score(group, Fraction(0))
        self.assertEqual(predictions, [Fraction(2)])
        actual = dict(computed, mean_absolute_fill_fraction_error="0.3333333333333333333333333333",
                      mean_predicted_fill_fraction="0.6666666666666666666666666667",
                      mean_observed_fill_fraction="0.3333333333333333333333333333")
        numeric.compare_score(actual, computed)
        actual["mean_predicted_fill_fraction"] = "0.66666666666666666665"
        with self.assertRaisesRegex(ValueError, "fraction mismatch"):
            numeric.compare_score(actual, computed)

    def test_training_exact_ties(self):
        # Zero visible volume makes every candidate predict the same fill.
        # Use an in-spread passive order and prints at that limit.
        for row in self.root["observations"]:
            row["limit_price"] = "100.5"
            row["trades"][0]["price"] = "100.5"
        grid, orders, holdout = base.input_shape(self.root)
        training, held = numeric.samples(self.root, orders, holdout)
        self.assertTrue(all(sample.visible == 0 for sample in training+held))
        def wire_score(value):
            return {key: str(float(item)) if isinstance(item, Fraction) else item
                    for key, item in value.items()}
        self.report["training_candidates"] = [
            {"factor": str(float(factor)), "training": wire_score(numeric.score(training, Fraction(factor))[0])}
            for factor in grid]
        self.report.update(selected_factor="1", tied_training_candidates=len(grid),
                           training_identifiable=False)
        score, predictions = numeric.score(held, Fraction(1))
        self.report["holdout"] = wire_score(score)
        for row, sample, predicted in zip(self.report["holdout_predictions"], held, predictions):
            row.update(visible_ahead="0", eligible_volume=str(sample.traded), predicted_filled=str(predicted))
        result = self.review()
        self.assertEqual(result["exact_training_minima"], len(grid))
        self.assertEqual(result["training_candidates_within_rounding_band"], len(grid))
        self.assertTrue(result["selected_factor_is_exact_minimum"])

    def test_near_minimum_diagnostic_does_not_claim_rounding_parity(self):
        # A structurally self-consistent reported tie can select the
        # larger factor even when the exact rational errors differ below
        # the reviewer's tolerance. This is a synthetic comparison, not
        # a claim that Rust actually rounds this particular pair to a tie.
        tiny = "0." + "0"*21 + "1"
        self.root["factors"] = ["0", tiny]
        for row in self.root["observations"][:2]:
            row["trades"][0]["quantity"] = "3"
            row["observed_filled"] = "3"
        _, orders, holdout = base.input_shape(self.root)
        training, held = numeric.samples(self.root, orders, holdout)

        def wire(value):
            if not isinstance(value, Fraction):
                return value
            with localcontext() as context:
                context.prec = 28
                return format(Decimal(value.numerator)/Decimal(value.denominator), "f")

        def wire_score(value):
            return {key: wire(item) for key, item in value.items()}

        score, _ = numeric.score(training, Fraction(0))
        self.report["training_candidates"] = [
            {"factor": factor, "training": wire_score(score)} for factor in ("0", tiny)]
        self.report.update(selected_factor=tiny, tied_training_candidates=2,
                           training_identifiable=False)
        score, predictions = numeric.score(held, numeric.exact(tiny))
        self.report["holdout"] = wire_score(score)
        for row, sample, prediction in zip(self.report["holdout_predictions"], held, predictions):
            row.update(visible_ahead=wire(sample.visible), eligible_volume=wire(sample.traded),
                       predicted_filled=wire(prediction))
        result = self.review()
        self.assertEqual(result["exact_training_minima"], 1)
        self.assertEqual(result["training_candidates_within_rounding_band"], 2)
        self.assertFalse(result["selected_factor_is_exact_minimum"])

    def test_work_and_market_and_rational_budgets(self):
        for key, limit in (("MAX_GRID_WORK", 19), ("MAX_MARKET_ROWS", 11),
                           ("MAX_RATIONAL_BITS", 1)):
            with self.subTest(key=key), patch.object(numeric, key, limit), self.assertRaises(ValueError):
                self.review()


class SelectionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.parent = Path(temp.name)
        self.root = self.parent / "selection"
        self.root.mkdir()
        self.raw = FIXTURE.read_bytes()
        self.report = fixture_report(json.loads(self.raw))
        self.publish()

    def publish(self):
        report = encode(self.report)
        marker = base.selection_bytes(base.selection_for(self.raw, report, "a"*64))
        for name, raw in (("input.json", self.raw), ("report.json", report), ("selection.json", marker)):
            (self.root/name).write_bytes(raw)
        self.selected = base.digest(marker)

    def test_review_without_executing_binary_and_deterministic(self):
        with patch.object(base, "execute") as execute:
            result = numeric.review(self.root, self.selected)
            execute.assert_not_called()
        self.assertEqual(result, numeric.review(self.root, self.selected))
        self.assertEqual(result["selection_sha256"], self.selected)
        self.assertTrue(result["bounded_numeric_comparison_performed"])
        for field in ("calibration_reexecuted", "exact_rust_rounding_parity_verified",
                      "independent_provenance_verified", "empirical_calibration_qualified",
                      "deployment_authorized"):
            self.assertIs(result[field], False)
        self.assertNotIn("order-1", json.dumps(result))

    def test_self_consistent_fabricated_selection_refused(self):
        self.report["holdout_predictions"][0]["visible_ahead"] = "9"
        self.publish()
        base.verify(self.root, self.selected)
        with self.assertRaisesRegex(ValueError, "numeric holdout quantity"):
            numeric.review(self.root, self.selected)

    def test_bad_marker_and_late_replacements(self):
        with self.assertRaises(ValueError):
            numeric.review(self.root, "0"*64)
        original = numeric.review_arithmetic
        for name in ("selection.json", "input.json", "report.json"):
            path = self.root/name
            def replace(root, report):
                result = original(root, report)
                other = self.parent/"replacement"
                other.write_bytes(path.read_bytes())
                os.replace(other, path)
                return result
            with self.subTest(name=name), patch.object(numeric, "review_arithmetic", replace), self.assertRaises(ValueError):
                numeric.review(self.root, self.selected)

    def test_all_leaves_pinned_before_first_read_and_closed(self):
        opened = []
        original_open = os.open
        original_read = base.read_regular
        def track(*args, **kwargs):
            fd = original_open(*args, **kwargs)
            if kwargs.get("dir_fd") is not None and args[0] in ("selection.json", "input.json", "report.json"):
                opened.append(fd)
            return fd
        def inspect(fd, limit, consume):
            self.assertEqual(len(set(opened)), 3)
            for leaf in opened:
                os.fstat(leaf)
            return original_read(fd, limit, consume)
        with patch.object(base.os, "open", track), patch.object(base, "read_regular", inspect):
            numeric.review(self.root, self.selected)
        for fd in opened:
            with self.assertRaises(OSError):
                os.fstat(fd)

    def test_partial_open_failure_closes_prior_leaves(self):
        path = self.root/"report.json"
        path.unlink()
        path.symlink_to(self.root/"input.json")
        opened = []
        original_open = os.open
        def track(*args, **kwargs):
            fd = original_open(*args, **kwargs)
            opened.append(fd)
            return fd
        with patch.object(base.os, "open", track), self.assertRaises(OSError):
            numeric.review(self.root, self.selected)
        self.assertEqual(len(opened), 3)
        for fd in opened:
            with self.assertRaises(OSError):
                os.fstat(fd)

    def test_late_same_size_bytes_changed_even_with_coalesced_metadata(self):
        original = numeric.review_arithmetic
        path = self.root/"report.json"
        real_identity = base.identity
        def mutate(root, report):
            result = original(root, report)
            raw = path.read_bytes()
            path.write_bytes(bytes([raw[0]^1])+raw[1:])
            return result
        with patch.object(base, "identity", side_effect=lambda info: real_identity(info)[:5]), \
                patch.object(numeric, "review_arithmetic", mutate), self.assertRaisesRegex(ValueError, "bytes changed"):
            numeric.review(self.root, self.selected)

    def test_cli_and_redaction(self):
        command = [sys.executable, "-B", numeric.__file__, str(self.root), "--sha256", self.selected]
        result = subprocess.run(command, capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), numeric.review(self.root, self.selected))
        self.report["holdout_predictions"][0]["visible_ahead"] = "9"
        self.publish()
        command[-1] = self.selected
        result = subprocess.run(command, capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, "")
        self.assertNotIn(str(self.root), result.stderr)
        self.assertIn("refused", result.stderr)


if __name__ == "__main__":
    unittest.main()
