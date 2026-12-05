"""Fixed, paired benchmark diagnostics and evidence refusal regressions."""
from copy import deepcopy
from fractions import Fraction as F
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import qualify_queue_calibration as base
import review_queue_benchmarks as bench
import review_queue_calibration_numeric as numeric
from test_qualify_queue_calibration import FIXTURE, encode, fixture_report
from test_review_queue_cohorts import wire


def sample(name,q,actual,visible=0,traded=0):
    return numeric.Sample(name,F(q),F(actual),F(visible),F(traded))


class LossTests(unittest.TestCase):
    def test_loss_domains_and_exact_values(self):
        self.assertEqual(bench.loss(F(1,3),F(2,3),"absolute"),F(1,3))
        self.assertEqual(bench.loss(F(1,3),F(2,3),"squared"),F(1,9))
        for value in (-F(1),F(2),0,True,0.5):
            with self.subTest(value=value),self.assertRaises(ValueError):
                bench.loss(value,F(0),"absolute")
        with self.assertRaises(ValueError):
            bench.loss(F(0),F(1),"other")

    def test_zero_mean_delta_does_not_hide_regressions(self):
        p=bench.PairedLoss()
        for a,b in ((F(0),F(1,2)),(F(3,4),F(1,4)),(F(1,3),F(1,3))):
            p.add(a,b)
        r=p.report()
        self.assertEqual(r["outcome_counts"],dict.fromkeys(bench.OUTCOMES,1))
        self.assertEqual(r["mean_selected_minus_baseline_loss"],wire(0))
        self.assertEqual(r["sum_improvement_magnitude"],wire(1,2))
        self.assertEqual(r["sum_regression_magnitude"],wire(1,2))
        self.assertEqual(r["minimum_paired_loss_delta"],wire(-1,2))
        self.assertEqual(r["maximum_paired_loss_delta"],wire(1,2))
        self.assertEqual(r["relative_loss_reduction"],wire(0))

    def test_relative_reduction_negative_or_undefined(self):
        p=bench.PairedLoss()
        p.add(F(1),F(0))
        self.assertIsNone(p.report()["relative_loss_reduction"])
        p.add(F(1),F(1,4))
        self.assertEqual(p.report()["relative_loss_reduction"],wire(-7))

    def test_empty_loss_group_is_not_zero_mean(self):
        p=bench.PairedLoss().report()
        self.assertEqual(p["samples"],0)
        for key in ("mean_selected_loss","mean_baseline_loss","mean_selected_minus_baseline_loss",
                    "minimum_paired_loss_delta","maximum_paired_loss_delta","relative_loss_reduction"):
            self.assertIsNone(p[key])
        self.assertEqual(p["sum_improvement_magnitude"],wire(0))

    def test_merge_partitions_exactly(self):
        a,b,total=bench.PairedLoss(),bench.PairedLoss(),bench.PairedLoss()
        for p,x,y in ((a,F(1,7),F(1,9)),(b,F(2,3),F(3,4)),(b,F(0),F(1))):
            p.add(x,y)
            total.add(x,y)
        a.merge(b)
        self.assertEqual(a.signature(),total.signature())
        self.assertEqual(a.report(),total.report())

    def test_corrupt_accounting_refused(self):
        p=bench.PairedLoss()
        p.add(F(0),F(1))
        p.gains=F(0)
        with self.assertRaises(ValueError):
            p.report()
        p.gains=F(1)
        p.maximum=-F(2)
        with self.assertRaises(ValueError):
            p.report()

    def test_correctness_matrices_distinguish_partial_and_zero(self):
        p=bench.Comparison()
        for chosen,other,actual in ((0,0,0),(F(1,2),0,F(1,3)),
                                    (0,1,1),(0,1,F(1,2))):
            p.add(F(chosen),F(other),F(actual))
        r=p.report()
        self.assertEqual(r["three_class_correctness"],
            {"both_correct":1,"selected_only_correct":1,"baseline_only_correct":1,"neither_correct":1})
        self.assertEqual(r["full_fill_binary_correctness"],
            {"both_correct":2,"selected_only_correct":1,"baseline_only_correct":1,"neither_correct":0})
        p.classes[True,True]+=1
        with self.assertRaises(ValueError):
            p.report()

    def test_training_mean_is_order_equal_not_quantity_weighted(self):
        rows=[sample("a",1,1),sample("b",9,0),sample("c",3,1)]
        self.assertEqual(bench.training_reference(rows),F(4,9))
        with self.assertRaises(ValueError):
            bench.training_reference([])


class PartitionTests(unittest.TestCase):
    def test_mixed_errors_and_missing_side(self):
        rows=[sample("a",4,2,4,4),sample("b",4,4,4,4)]
        orders={r.order_id:{"order_id":r.order_id,"side":"Buy"} for r in rows}
        result=bench.partition(rows,orders,F(1,2),F(1,3))
        a=result["overall"]["no_queue"]["losses"]["absolute"]
        self.assertEqual(a["outcome_counts"],{"selected_better":1,"equal":0,"selected_worse":1})
        self.assertEqual(a["mean_selected_minus_baseline_loss"],wire(0))
        self.assertEqual(result["side_counts"],{"Buy":2,"Sell":0})
        for report in result["by_passive_side"]["Sell"].values():
            self.assertEqual(report["losses"]["absolute"]["samples"],0)
            self.assertIsNone(report["losses"]["squared"]["mean_selected_loss"])

    def test_nonrepresentable_constant_is_diagnostic_only(self):
        row=sample("a",1,1,0,0)
        orders={"a":{"order_id":"a","side":"Sell"}}
        result=bench.partition([row],orders,F(1,2),F(1,3))
        r=result["overall"]["training_mean_fill_fraction"]["losses"]["absolute"]
        self.assertEqual(r["mean_baseline_loss"],wire(2,3))
        self.assertEqual(r["mean_selected_minus_baseline_loss"],wire(1,3))

    def test_invalid_side_identity_and_reference(self):
        rows=[sample("a",2,1)]
        for row in ({"order_id":"b","side":"Buy"},{"order_id":"a","side":"Unknown"}):
            with self.assertRaises(ValueError):
                bench.partition(rows,{"a":row},F(1,2),F(1,2))
        with self.assertRaises(ValueError):
            bench.partition(rows,{"a":{"order_id":"a","side":"Buy"}},F(1,2),F(2))


class ReviewTests(unittest.TestCase):
    def setUp(self):
        self.inputs=json.loads(FIXTURE.read_bytes())
        self.report=fixture_report(self.inputs)

    def test_fixture_exact_reference_and_holdout_loss(self):
        result=bench.diagnostics(self.inputs,self.report)
        self.assertEqual(result["selected_factor"],wire(1,2))
        self.assertEqual(result["training_mean_fill_fraction_baseline"],wire(3,8))
        for partition in ("training","holdout"):
            data=result[partition]
            self.assertEqual(data["samples"],2)
            self.assertEqual(set(data["overall"]),set(bench.BASELINES))
            for item in data["overall"].values():
                self.assertEqual(item["losses"]["absolute"]["mean_selected_loss"],wire(0))
        holdout=result["holdout"]["overall"]
        self.assertEqual(holdout["training_mean_fill_fraction"]["losses"]["absolute"]["mean_baseline_loss"],wire(3,8))
        self.assertEqual(holdout["zero_fill"]["losses"]["squared"]["mean_baseline_loss"],wire(9,32))
        self.assertEqual(holdout["full_fill"]["losses"]["absolute"]["mean_baseline_loss"],wire(5,8))

    def test_only_training_labels_used_for_reference(self):
        grid=numeric.review_details(self.inputs,self.report)
        original=bench.training_reference
        with patch.object(bench,"training_reference",wraps=original) as tracked:
            bench.diagnostics(self.inputs,self.report)
        tracked.assert_called_once_with(grid.training)

    def test_holdout_only_selected_and_fixed_endpoints_predicted(self):
        grid=numeric.review_details(self.inputs,self.report)
        _,orders,_=base.input_shape(self.inputs)
        factors=[]
        original=numeric.predict
        def track(row,factor):
            factors.append(factor)
            return original(row,factor)
        with patch.object(numeric,"predict",side_effect=track):
            bench.partition(grid.holdout,orders,grid.selected,F(3,8))
        self.assertEqual(set(factors),{F(0),F(1,2),F(1)})
        self.assertEqual(len(factors),6*len(grid.holdout))

    def test_bad_selected_report_refused(self):
        bad=deepcopy(self.report)
        bad["holdout_predictions"][0]["predicted_filled"]="0"
        with self.assertRaises(ValueError):
            bench.diagnostics(self.inputs,bad)

    def test_bounded_additional_work(self):
        grid=numeric.review_details(self.inputs,self.report)
        with patch.object(numeric,"review_details",return_value=grid), \
                patch.object(numeric,"MAX_GRID_WORK",10):
            with self.assertRaises(ValueError):
                bench.diagnostics(self.inputs,self.report)

    def test_selected_closure_and_cli(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            raw,report=encode(self.inputs),encode(self.report)
            marker=base.selection_bytes(base.selection_for(raw,report,"a"*64))
            for name,data in (("selection.json",marker),("input.json",raw),("report.json",report)):
                (root/name).write_bytes(data)
            digest=base.digest(marker)
            result=bench.review(root,digest)
            self.assertTrue(result["selected_bytes_verified"])
            for flag in ("holdout_used_for_baseline_fit","holdout_used_for_factor_selection",
                         "constant_fraction_baseline_is_execution_model","calibration_reexecuted",
                         "independent_provenance_verified","statistical_confidence_established",
                         "empirical_calibration_qualified","deployment_authorized"):
                self.assertIs(result[flag],False)
            cmd=[sys.executable,"-B",str(Path(bench.__file__).resolve()),str(root),"--sha256",digest]
            completed=subprocess.run(cmd,capture_output=True,check=True)
            self.assertEqual(json.loads(completed.stdout),result)
            (root/"input.json").write_bytes(raw+b" ")
            refused=subprocess.run(cmd,capture_output=True)
            self.assertEqual(refused.returncode,1)
            self.assertEqual(refused.stdout,b"")
            self.assertNotIn(str(root).encode(),refused.stderr)


if __name__=="__main__":
    unittest.main()
