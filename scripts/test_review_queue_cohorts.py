"""Deterministic selected-cohort accounting and admission tests."""
from copy import deepcopy
from fractions import Fraction as F
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import qualify_queue_calibration as base
import review_queue_calibration_numeric as numeric
import review_queue_cohorts as cohorts
from test_qualify_queue_calibration import FIXTURE, encode, fixture_report


def wire(n, d=1):
    value = F(n,d)
    return {"numerator": str(value.numerator), "denominator": str(value.denominator)}


def sample(q, actual, visible=0, traded=0):
    return numeric.Sample("id", F(q), F(actual), F(visible), F(traded))


class CategoryTests(unittest.TestCase):
    def test_ratio_boundaries(self):
        for v,q,expected in [(0,4,"zero"),(F(1,10),4,"positive_below_one"),
                             (4,4,"one_or_more"),(8,4,"one_or_more")]:
            self.assertEqual(cohorts.ratio_category(F(v),F(q)),expected)
        for v,q in [(-1,4),(0,0),(1,-1)]:
            with self.assertRaises(ValueError):
                cohorts.ratio_category(F(v),F(q))

    def test_snapshot_age_exact_ns_boundaries(self):
        for v,expected in [(0,"zero"),(1,"positive_up_to_100"),
                           (100_000_000,"positive_up_to_100"),
                           (100_000_001,"over_100_up_to_1000"),
                           (1_000_000_000,"over_100_up_to_1000"),
                           (1_000_000_001,"over_1000")]:
            self.assertEqual(cohorts.age_category(v),expected)
        for v in [-1,True,0.1]:
            with self.assertRaises(ValueError):
                cohorts.age_category(v)

    def test_horizon_exact_ns_boundaries(self):
        for v,expected in [(1,"up_to_1000"),(1_000_000_000,"up_to_1000"),
                           (1_000_000_001,"over_1000_up_to_10000"),
                           (10_000_000_000,"over_1000_up_to_10000"),
                           (10_000_000_001,"over_10000")]:
            self.assertEqual(cohorts.horizon_category(v),expected)
        for v in [-1,0,True,0.1]:
            with self.assertRaises(ValueError):
                cohorts.horizon_category(v)

    def test_label_boundaries(self):
        for actual,expected in [(0,"zero"),(F(1,10),"partial"),(4,"full")]:
            self.assertEqual(cohorts.label(F(actual),F(4)),expected)
        for q,actual in [(0,0),(4,-1),(4,5)]:
            with self.assertRaises(ValueError):
                cohorts.label(F(actual),F(q))


class TotalsTests(unittest.TestCase):
    def test_empty_cohort_has_null_averages(self):
        result = cohorts.Totals().report()
        self.assertEqual(result["samples"],0)
        self.assertEqual(result["sum_order_quantity"],wire(0))
        for key,value in result.items():
            if "mean_" in key or "weighted_" in key:
                self.assertIsNone(value)
        self.assertEqual(sum(sum(row.values()) for row in
                             result["observed_by_predicted_fill_class"].values()),0)

    def test_sample_vs_quantity_weighting_and_exact_squared_error(self):
        result = cohorts.Totals()
        result.add(sample(1,1),F(0))
        result.add(sample(9,0),F(3))
        report = result.report()
        self.assertEqual(report["sample_mean_absolute_fill_fraction_error"],wire(2,3))
        self.assertEqual(report["sample_mean_signed_fill_fraction_error"],wire(-1,3))
        self.assertEqual(report["sample_mean_squared_fill_fraction_error"],wire(5,9))
        self.assertEqual(report["quantity_weighted_absolute_fill_fraction_error"],wire(2,5))
        self.assertEqual(report["quantity_weighted_signed_fill_fraction_error"],wire(1,5))
        self.assertEqual(report["error_directions"],{"under":1,"exact":0,"over":1})
        self.assertEqual(report["observed_by_predicted_fill_class"]["full"]["zero"],1)
        self.assertEqual(report["observed_by_predicted_fill_class"]["zero"]["partial"],1)

    def test_all_nine_confusion_cells(self):
        totals = cohorts.Totals()
        for actual in range(3):
            for prediction in range(3):
                totals.add(sample(2,actual),F(prediction))
        result = totals.report()
        self.assertEqual(result["samples"],9)
        for row in result["observed_by_predicted_fill_class"].values():
            self.assertEqual(list(row.values()),[1,1,1])
        self.assertEqual(result["error_directions"],{"under":3,"exact":3,"over":3})

    def test_merge_exact_accumulators_not_averages(self):
        a,b,combined = cohorts.Totals(),cohorts.Totals(),cohorts.Totals()
        for row, prediction, group in [(sample(3,2),F(1),a),(sample(7,0),F(4),b),
                                       (sample(2,1),F(1),b)]:
            group.add(row,prediction)
            combined.add(row,prediction)
        a.merge(b)
        self.assertEqual(a.signature(),combined.signature())
        self.assertEqual(a.report(),combined.report())

    def test_corrupted_direction_and_error_accounting_refused(self):
        total = cohorts.Totals()
        total.add(sample(1,1),F(0))
        total.directions["exact"] += 1
        with self.assertRaises(ValueError):
            total.report()
        total.directions["exact"] -= 1
        total.signed = F(5)
        with self.assertRaises(ValueError):
            total.report()

    def test_rational_budget_refused(self):
        total = cohorts.Totals()
        with patch.object(numeric,"MAX_RATIONAL_BITS",4):
            with self.assertRaises(ValueError):
                total.add(sample(17,1),F(0))


class ReviewTests(unittest.TestCase):
    def setUp(self):
        self.inputs = json.loads(FIXTURE.read_bytes())
        self.report = fixture_report(self.inputs)

    def test_fixture_fixed_factor_and_all_dimensions_reconcile(self):
        result = cohorts.diagnostics(self.inputs,self.report)
        self.assertEqual(result["selected_factor"],wire(1,2))
        for partition in ("training","holdout"):
            data = result[partition]
            self.assertEqual(data["overall"]["samples"],2)
            self.assertEqual(data["overall"]["error_directions"]["exact"],2)
            self.assertEqual(data["overall"]["sample_mean_squared_fill_fraction_error"],wire(0))
            for dimension,names in cohorts.DIMENSIONS.items():
                groups = data["dimensions"][dimension]
                self.assertEqual(set(groups),set(names))
                self.assertEqual(sum(g["samples"] for g in groups.values()),2)
            self.assertEqual(data["dimensions"]["snapshot_age_ms"]["positive_up_to_100"]["samples"],2)
            self.assertEqual(data["dimensions"]["visible_ahead_to_order_quantity"]["one_or_more"]["samples"],2)
            self.assertEqual(data["dimensions"]["observation_horizon_ms"]["over_1000_up_to_10000"]["samples"],2)

    def test_only_selected_factor_used_in_partition(self):
        grid = numeric.review_details(self.inputs,self.report)
        _,orders,_ = base.input_shape(self.inputs)
        original = numeric.predict
        factors = []
        def tracked(row,factor):
            factors.append(factor)
            return original(row,factor)
        with patch.object(numeric,"predict",side_effect=tracked):
            cohorts.partition(grid.holdout,orders,grid.selected)
        self.assertEqual(set(factors),{F(1,2)})
        self.assertEqual(len(factors),2*len(grid.holdout))

    def test_bad_report_and_holdout_prediction_refused(self):
        for key,value in [("predicted_filled","2"),("visible_ahead","7"),("eligible_volume","8")]:
            bad = deepcopy(self.report)
            bad["holdout_predictions"][0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                cohorts.diagnostics(self.inputs,bad)

    def test_input_with_changed_identity_refused(self):
        bad = deepcopy(self.inputs)
        bad["observations"][0]["snapshot"]["symbol"]="wrong"
        with self.assertRaises(ValueError):
            cohorts.diagnostics(bad,self.report)

    def test_sample_identity_and_noncausal_row_refused(self):
        grid = numeric.review_details(self.inputs,self.report)
        row = deepcopy(self.inputs["observations"][0])
        row["order_id"]="wrong"
        with self.assertRaises(ValueError):
            cohorts.cohort(grid.training[0],row)
        row["order_id"]=grid.training[0].order_id
        row["snapshot"]["timestamp"]="2026-01-01T00:00:11Z"
        with self.assertRaises(ValueError):
            cohorts.cohort(grid.training[0],row)

    def test_selected_contract_and_mutation_refusal(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            raw,report = encode(self.inputs),encode(self.report)
            marker = base.selection_bytes(base.selection_for(raw,report,"a"*64))
            for name,data in [("selection.json",marker),("input.json",raw),("report.json",report)]:
                (root/name).write_bytes(data)
            digest = base.digest(marker)
            output = cohorts.review(root,digest)
            self.assertTrue(output["selected_bytes_verified"])
            for claim in ("holdout_used_for_factor_selection","calibration_reexecuted",
                          "independent_provenance_verified","statistical_confidence_established",
                          "empirical_calibration_qualified","deployment_authorized"):
                self.assertIs(output[claim],False)
            (root/"input.json").write_bytes(raw+b" ")
            with self.assertRaises(ValueError):
                cohorts.review(root,digest)

    def test_no_cross_partition_pooling(self):
        result = cohorts.diagnostics(self.inputs,self.report)
        for name in ("training","holdout"):
            self.assertEqual(result[name]["overall"]["sum_order_quantity"],wire(8))
            self.assertEqual(result[name]["overall"]["samples"],2)

    def test_cohort_work_budget(self):
        grid = numeric.review_details(self.inputs,self.report)
        with patch.object(numeric,"review_details",return_value=grid), \
                patch.object(numeric,"MAX_GRID_WORK",10):
            with self.assertRaises(ValueError):
                cohorts.diagnostics(self.inputs,self.report)


if __name__ == "__main__":
    unittest.main()
