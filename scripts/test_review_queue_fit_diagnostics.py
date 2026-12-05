"""Regression tests for exact queue fit geometry and selected evidence."""
from copy import deepcopy
from fractions import Fraction
import json
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

import qualify_queue_calibration as base
import review_queue_calibration_numeric as numeric
import review_queue_fit_diagnostics as diagnostics
from test_qualify_queue_calibration import FIXTURE, encode, fixture_report

F = Fraction
ZERO, ONE = F(0), F(1)


def sample(quantity, observed, visible, traded):
    return numeric.Sample("order", *map(F, (quantity, observed, visible, traded)))


def wire(value):
    value = F(value)
    return {"numerator": str(value.numerator), "denominator": str(value.denominator)}


def bounds(low, high):
    return {"lower": wire(low), "upper": wire(high)}


class GeometryTests(unittest.TestCase):
    def test_intervals(self):
        for inputs, expected in (
            ((4, 0, 8, 0), (ZERO, ONE)),
            ((4, 0, 8, 4), (F(1, 2), ONE)),
            ((4, 0, 8, 8), (ONE, ONE)),
            ((4, 0, 8, 9), None),
            ((4, 4, 8, 4), (ZERO, ZERO)),
            ((4, 4, 8, 6), (ZERO, F(1, 4))),
            ((4, 4, 8, 12), (ZERO, ONE)),
            ((4, 2, 8, 6), (F(1, 2), F(1, 2))),
            ((4, 2, 8, 11), None),
            ((4, 1, 3, 2), (F(1, 3), F(1, 3))),
            ((4, 2, 0, 2), (ZERO, ONE)),
            ((4, 1, 0, 2), None),
        ):
            with self.subTest(inputs=inputs):
                self.assertEqual(diagnostics.exact_fit(sample(*inputs)), expected)

    def test_direct_formula_on_rational_grid(self):
        for q in range(1, 5):
            for v in range(5):
                for t in range(7):
                    for y in range(min(q, t)+1):
                        result = diagnostics.exact_fit(sample(q, y, v, t))
                        for i in range(13):
                            f = F(i, 12)
                            expected = min(F(q), max(ZERO, F(t)-F(v)*f)) == y
                            self.assertEqual(diagnostics.contains(result, f), expected)

    def test_invalid_geometry(self):
        for inputs in ((0, 0, 0, 0), (4, -1, 2, 4), (4, 5, 2, 5),
                       (4, 3, 2, 2), (4, 0, -1, 0), (4, 0, 0, -1)):
            with self.subTest(inputs=inputs), self.assertRaises(ValueError):
                diagnostics.exact_fit(sample(*inputs))

    def test_intersection(self):
        self.assertEqual(diagnostics.intersection((ZERO, F(1, 2)), (F(1, 2), ONE)),
                         (F(1, 2), F(1, 2)))
        self.assertIsNone(diagnostics.intersection((ZERO, F(1, 3)), (F(1, 2), ONE)))
        self.assertIsNone(diagnostics.intersection(None, (ZERO, ONE)))

    def test_non_decimal_fit_point(self):
        result = diagnostics.partition([sample(4, 1, 3, 2)], F(1, 2))
        self.assertEqual(result["joint_continuous_exact_fit"], bounds(F(1, 3), F(1, 3)))
        self.assertFalse(result["selected_factor_inside_joint_exact_fit"])


class PartitionTests(unittest.TestCase):
    def test_disjoint_fit_points(self):
        result = diagnostics.partition([sample(4, 2, 8, 4), sample(4, 2, 8, 8)], F(1, 2))
        self.assertEqual(result["individual_continuous_fit_counts"],
                         {"no_factor": 0, "all_factors": 0, "single_factor": 2, "interval": 0})
        self.assertIsNone(result["joint_continuous_exact_fit"])
        self.assertEqual(result["selected_error_direction_counts"],
                         {"underpredicted": 1, "exact": 0, "overpredicted": 1})
        self.assertEqual(result["selected_mean_signed_fill_fraction_error"], wire(0))
        self.assertEqual(result["selected_score"][diagnostics.LOSS], wire(F(1, 2)))

    def test_insensitivity(self):
        group = [sample(4, 4, 0, 4), sample(4, 1, 0, 4),
                 sample(4, 0, 8, 0), sample(4, 2, 8, 6)]
        result = diagnostics.partition(group, F(1, 2))
        self.assertEqual(result["factor_insensitive_observations"], 3)
        self.assertEqual(result["individual_continuous_fit_counts"],
                         {"no_factor": 1, "all_factors": 2, "single_factor": 1, "interval": 0})
        self.assertEqual(result["observed_label_counts"],
                         {"zero_fill": 1, "partial_fill": 2, "full_fill": 1})
        self.assertEqual(result["observations_with_some_exact_fit_by_label"],
                         {"zero_fill": 1, "partial_fill": 1, "full_fill": 1})
        self.assertEqual(result["selected_exact_fill_matches"], 3)
        self.assertEqual(result["mean_endpoint_fill_fraction_span"], wire(F(1, 4)))

    def test_plateau(self):
        result = diagnostics.partition([sample(4, 0, 8, 2), sample(4, 4, 8, 10)], F(1, 2))
        self.assertEqual(result["joint_continuous_exact_fit"], bounds(F(1, 4), F(3, 4)))
        self.assertTrue(result["selected_factor_inside_joint_exact_fit"])
        self.assertEqual(result["individual_continuous_fit_counts"]["interval"], 2)

    def test_baseline_can_outperform_selected(self):
        result = diagnostics.partition([sample(4, 4, 8, 4)], F(1, 2))
        self.assertEqual(result["selected_minus_no_queue_mean_absolute_error"], wire(1))
        self.assertEqual(result["selected_minus_full_queue_mean_absolute_error"], wire(0))
        self.assertEqual(result["selected_mean_signed_fill_fraction_error"], wire(-1))

    def test_invalid_partitions(self):
        with self.assertRaises(ValueError):
            diagnostics.partition([], ZERO)
        with self.assertRaises(ValueError):
            diagnostics.partition([sample(1, 0, F(1, 10**28), 1)], F(1, 10))


class GridTests(unittest.TestCase):
    def test_flat_and_disconnected_minima(self):
        flat = numeric.ReviewedGrid({}, [], [], {ZERO: F(1, 4), ONE: F(1, 4)}, ONE)
        result = diagnostics.grid_diagnostics(flat)
        self.assertTrue(result["grid_error_is_flat"])
        self.assertEqual(result["exact_minimum_factors"], [wire(0), wire(1)])
        self.assertIsNone(result["gap_to_next_distinct_error"])
        grid = numeric.ReviewedGrid({}, [], [], {ZERO: ZERO, F(1, 2): F(1, 4), ONE: ZERO}, ONE)
        result = diagnostics.grid_diagnostics(grid)
        self.assertFalse(result["grid_error_is_flat"])
        self.assertEqual(result["exact_minimum_factors"], [wire(0), wire(1)])
        self.assertEqual(result["gap_to_next_distinct_error"], wire(F(1, 4)))

    def test_near_minimum_is_not_exact(self):
        tiny = numeric.SCORE_TOLERANCE
        grid = numeric.ReviewedGrid({}, [], [], {ZERO: ZERO, F(1, 2): tiny, ONE: 3*tiny}, F(1, 2))
        result = diagnostics.grid_diagnostics(grid)
        self.assertEqual(result["exact_minimum_factors"], [wire(0)])
        self.assertEqual(result["factors_within_numeric_rounding_band"], [wire(0), wire(F(1, 2))])
        self.assertEqual(result["selected_excess_over_exact_minimum"], wire(tiny))

    def test_expected_fixture_and_immutability(self):
        inputs = json.loads(FIXTURE.read_bytes())
        report = fixture_report(inputs)
        before = deepcopy((inputs, report))
        result = diagnostics.diagnostics(inputs, report)
        self.assertEqual((inputs, report), before)
        self.assertEqual(result["training_grid"]["selected_factor"], wire(F(1, 2)))
        self.assertEqual(result["training_grid"]["gap_to_next_distinct_error"], wire(F(3, 8)))
        for key in ("training", "holdout"):
            self.assertEqual(result[key]["joint_continuous_exact_fit"], bounds(F(1, 2), F(1, 2)))
            self.assertEqual(result[key]["selected_exact_fill_matches"], 2)
        self.assertEqual(result["holdout"]["mean_endpoint_fill_fraction_span"], wire(F(7, 8)))
        self.assertEqual(result["holdout"]["selected_minus_no_queue_mean_absolute_error"], wire(-F(1, 2)))

    def test_holdout_is_not_used_to_select_factor(self):
        from decimal import Decimal
        inputs = json.loads(FIXTURE.read_bytes())
        report = fixture_report(inputs)
        original = diagnostics.diagnostics(inputs, report)
        inputs["observations"][2]["observed_filled"] = "0"
        _, orders, held_ids = base.input_shape(inputs)
        _, held = numeric.samples(inputs, orders, held_ids)
        score, _ = numeric.score(held, F(1, 2))
        report["holdout"] = {
            key: format(Decimal(value.numerator)/Decimal(value.denominator), "f")
            if isinstance(value, F) else value for key, value in score.items()}
        report["holdout_predictions"][0]["observed_filled"] = "0"
        changed = diagnostics.diagnostics(inputs, report)
        self.assertEqual(original["training_grid"], changed["training_grid"])
        self.assertEqual(original["training"], changed["training"])
        self.assertNotEqual(original["holdout"], changed["holdout"])

    def test_tampered_score_rejected_before_diagnostics(self):
        inputs = json.loads(FIXTURE.read_bytes())
        report = fixture_report(inputs)
        report["holdout"]["mean_absolute_fill_fraction_error"] = "0.1"
        with patch.object(diagnostics, "partition") as partition, self.assertRaises(ValueError):
            diagnostics.diagnostics(inputs, report)
        partition.assert_not_called()

    def test_score_work_limit(self):
        inputs = json.loads(FIXTURE.read_bytes())
        report = fixture_report(inputs)
        grid = numeric.review_details(inputs, report)
        with patch.object(numeric, "review_details", return_value=grid), patch.object(numeric, "MAX_GRID_WORK", 11):
            with self.assertRaises(ValueError):
                diagnostics.diagnostics(inputs, report)


class SelectionTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.inputs = FIXTURE.read_bytes()
        self.report = fixture_report(json.loads(self.inputs))
        self.publish()

    def publish(self):
        raw = encode(self.report)
        marker = base.selection_bytes(base.selection_for(self.inputs, raw, "a"*64))
        for name, value in (("input.json", self.inputs), ("report.json", raw), ("selection.json", marker)):
            self.root.joinpath(name).write_bytes(value)
        self.digest = base.digest(marker)

    def test_deterministic_selected_evidence_and_claims(self):
        with patch.object(base, "execute") as execute:
            result = diagnostics.review(self.root, self.digest)
            execute.assert_not_called()
        self.assertEqual(result, diagnostics.review(self.root, self.digest))
        self.assertEqual(result["selection_sha256"], self.digest)
        self.assertEqual(result["input_sha256"], base.digest(self.inputs))
        self.assertEqual(result["evidence"], "synthetic")
        self.assertTrue(result["selected_bytes_verified"])
        self.assertTrue(result["continuous_fit_is_algebraic_only"])
        for name in ("holdout_used_for_factor_selection", "calibration_reexecuted",
                     "independent_provenance_verified", "statistical_confidence_established",
                     "empirical_calibration_qualified", "deployment_authorized"):
            self.assertIs(result[name], False)
        self.assertNotIn("order-1", json.dumps(result))

    def test_wrong_digest_and_fabricated_report(self):
        with self.assertRaises(ValueError):
            diagnostics.review(self.root, "0"*64)
        self.report["holdout_predictions"][0]["visible_ahead"] = "9"
        self.publish()
        base.verify(self.root, self.digest)
        with self.assertRaises(ValueError):
            diagnostics.review(self.root, self.digest)

    def test_same_bytes_replacement_during_diagnostics(self):
        actual = diagnostics.diagnostics
        path = self.root / "input.json"

        def replace(inputs, report):
            result = actual(inputs, report)
            replacement = self.root / "other.json"
            replacement.write_bytes(path.read_bytes())
            replacement.replace(path)
            return result

        with patch.object(diagnostics, "diagnostics", side_effect=replace), self.assertRaises(ValueError):
            diagnostics.review(self.root, self.digest)

    def test_cli_fail_closed(self):
        import io
        args = [str(self.root), "--sha256", self.digest]
        with patch("sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(diagnostics.main(args), 0)
            self.assertEqual(json.loads(output.getvalue()), diagnostics.review(self.root, self.digest))
        self.root.joinpath("report.json").write_bytes(b"{}")
        with patch("sys.stdout", new_callable=io.StringIO) as output, patch("sys.stderr", new_callable=io.StringIO) as errors:
            self.assertEqual(diagnostics.main(args), 1)
            self.assertEqual(output.getvalue(), "")
            self.assertNotIn(str(self.root), errors.getvalue())


if __name__ == "__main__":
    unittest.main()
