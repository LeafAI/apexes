"""Exact continuous training geometry and selected evidence regressions."""
from copy import deepcopy
from fractions import Fraction as F
import itertools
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
import review_queue_continuous_training as continuous
from test_qualify_queue_calibration import FIXTURE, encode, fixture_report
from test_review_queue_cohorts import wire

ZERO, ONE = F(0), F(1)


def sample(i, quantity, observed, visible, traded):
    return numeric.Sample(str(i), F(quantity), F(observed), F(visible), F(traded))


def direct(rows, factor):
    # Independent clipped quantity expression.
    fills = [min(row.quantity, max(ZERO, row.traded-row.visible*factor)) for row in rows]
    return sum(abs(fill-row.observed)/row.quantity for fill,row in zip(fills,rows))/len(rows)


def geometry(rows, selected=F(1,2), factors=(ZERO,F(1,2),ONE)):
    errors = {factor:direct(rows,factor) for factor in factors}
    return continuous.geometry(rows,errors,selected)


class SweepTests(unittest.TestCase):
    def test_interior_optimum_between_grid_points(self):
        rows = [sample(0,4,1,3,3)]
        result = geometry(rows)
        self.assertEqual(result["continuous_minimum_mean_absolute_error"],wire(0))
        self.assertEqual(result["configured_grid_minimum_mean_absolute_error"],wire(1,8))
        self.assertEqual(result["selected_loss_decomposition"],{
            "individual_attainability_floor":wire(0),
            "additional_common_factor_loss":wire(0),
            "additional_configured_grid_loss":wire(1,8),
            "additional_selected_factor_loss":wire(0)})
        self.assertEqual(result["exact_minimum_set"]["lowest_factor_boundary"],wire(2,3))
        self.assertEqual(result["exact_minimum_set"]["isolated_points"],1)
        self.assertFalse(result["exact_minimum_set"]["selected_inside"])

    def test_model_floor_distinct_from_shared_factor_conflict(self):
        rows = [sample(0,4,0,0,2),sample(1,4,4,4,4),sample(2,4,0,4,4)]
        result = geometry(rows)
        self.assertEqual(result["individually_unattainable_labels"],1)
        self.assertEqual(result["selected_loss_decomposition"],{
            "individual_attainability_floor":wire(1,6),
            "additional_common_factor_loss":wire(1,3),
            "additional_configured_grid_loss":wire(0),
            "additional_selected_factor_loss":wire(0)})
        self.assertEqual(result["exact_minimum_set"]["total_factor_width"],wire(1))

    def test_disconnected_minima_are_not_a_single_interval(self):
        rows = [sample(0,1,1,4,1),sample(1,1,0,4,4)]
        result = geometry(rows,ZERO)
        minima = result["exact_minimum_set"]
        self.assertEqual(minima["components"],2)
        self.assertEqual(minima["isolated_points"],2)
        self.assertEqual(minima["total_factor_width"],wire(0))
        self.assertEqual(minima["lowest_factor_boundary"],wire(0))
        self.assertEqual(minima["highest_factor_boundary"],wire(1))
        self.assertTrue(minima["selected_inside"])
        self.assertEqual(result["continuous_rounding_band_set"]["components"],2)
        self.assertFalse(geometry(rows)["exact_minimum_set"]["selected_inside"])

    def test_full_flat_loss_and_endpoint_plateaus(self):
        flat = geometry([sample(0,4,1,0,2)])
        self.assertEqual(flat["exact_minimum_set"]["total_factor_width"],wire(1))
        self.assertEqual(flat["interior_knots"],0)
        self.assertEqual(flat["segment_direction_counts"],{"rising":0,"falling":0,"flat":1})
        partial = geometry([sample(0,1,1,4,3)])
        self.assertEqual(partial["exact_minimum_set"]["highest_factor_boundary"],wire(1,2))
        self.assertEqual(partial["exact_minimum_set"]["positive_width_components"],1)
        self.assertTrue(partial["exact_minimum_set"]["selected_inside"])

    def test_near_minimum_width_uses_exact_crossings(self):
        points=[(ZERO,ONE),(F(1,3),ZERO),(ONE,ONE)]
        self.assertEqual(continuous.sublevel(points,F(1,4)),[(F(1,4),F(1,2))])
        self.assertEqual(continuous.sublevel(points,ZERO),[(F(1,3),F(1,3))])
        self.assertEqual(continuous.sublevel(points,ONE),[(ZERO,ONE)])

    def test_selected_loss_above_grid_minimum_separate(self):
        result=geometry([sample(0,1,1,4,1)],ONE)
        self.assertEqual(result["selected_loss_decomposition"]["additional_selected_factor_loss"],wire(1))
        self.assertEqual(result["selected_loss_decomposition"]["additional_configured_grid_loss"],wire(0))

    def test_exact_sweep_matches_direct_at_knots_and_between_them(self):
        rows = [sample(0,3,1,7,4),sample(1,2,2,5,4),sample(2,7,0,3,2),
                sample(3,4,1,0,2),sample(4,3,3,7,5)]
        points=continuous.sweep(rows)
        for factor, value in points:
            self.assertEqual(value,direct(rows,factor))
        for (a,_),(b,_) in zip(points,points[1:]):
            for f in (F(1,3),F(1,2),F(2,3)):
                factor=a+(b-a)*f
                self.assertEqual(continuous.at(points,factor),direct(rows,factor))
        for f in (ZERO,ONE,F(2,7),F(9,13)):
            self.assertEqual(continuous.at(points,f),direct(rows,f))

    def test_exhaustive_small_sample_pairs(self):
        rows = [sample(i,q,y,v,t) for i,(q,y,v,t) in enumerate(
            (q,y,v,t) for q in (1,2) for t in (0,1,2,3)
            for v in (0,1,3) for y in range(min(q,t)+1))]
        for a,b in itertools.product(rows,repeat=2):
            selected=[a,b]
            points=continuous.sweep(selected)
            for f in (ZERO,F(1,7),F(1,3),F(1,2),F(2,3),ONE):
                self.assertEqual(continuous.at(points,f),direct(selected,f))
            exact_candidates={x for r in selected for x in continuous.knots(r)}
            self.assertEqual(min(y for _,y in points),min(direct(selected,f) for f in exact_candidates))

    def test_coincident_breakpoints_and_zero_slope_changes(self):
        rows=[sample(0,4,0,4,4),sample(1,4,4,4,4)]
        points=continuous.sweep(rows)
        self.assertEqual(points,[(ZERO,F(1,2)),(ONE,F(1,2))])
        result=geometry(rows)
        self.assertEqual(result["exact_minimum_set"]["components"],1)
        self.assertEqual(result["exact_minimum_set"]["total_factor_width"],wire(1))

    def test_mismatched_grid_and_limits_refused(self):
        rows=[sample(0,4,1,3,3)]
        with self.assertRaisesRegex(ValueError,"disagree"):
            continuous.geometry(rows,{ZERO:F(0),ONE:F(0)},ZERO)
        with self.assertRaises(ValueError):
            continuous.geometry(rows,{ZERO:F(0)},ONE)
        with patch.object(numeric,"MAX_GRID_WORK",4),self.assertRaisesRegex(ValueError,"budget"):
            continuous.sweep(rows)
        with self.assertRaises(ValueError):
            continuous.sweep([])
        with self.assertRaises(ValueError):
            continuous.sweep([sample(0,4,5,1,5)])

    def test_linear_sample_loss_work_not_quadratic_refitting(self):
        rows=[sample(i,3,1,3+i,4) for i in range(20)]
        with patch.object(continuous,"loss",wraps=continuous.loss) as measured:
            points=continuous.sweep(rows)
        self.assertLessEqual(measured.call_count,6*len(rows))
        self.assertLessEqual(len(points),3*len(rows)+2)


class SelectedTests(unittest.TestCase):
    def setUp(self):
        self.inputs=json.loads(FIXTURE.read_bytes())
        self.report=fixture_report(self.inputs)

    def test_selected_fixture_and_holdout_isolation(self):
        grid=numeric.review_details(self.inputs,self.report)
        with patch.object(continuous,"geometry",wraps=continuous.geometry) as measured:
            result=continuous.diagnostics(self.inputs,self.report)
        self.assertEqual(measured.call_args.args,(grid.training,grid.errors,grid.selected))
        self.assertFalse(set(r.order_id for r in grid.training)&set(r.order_id for r in grid.holdout))
        self.assertEqual(result["training_samples"],2)
        self.assertEqual(result["continuous_minimum_mean_absolute_error"],wire(0))
        self.assertEqual(result["selected_factor"],wire(1,2))

    def test_tampered_holdout_report_refused_before_analysis(self):
        bad=deepcopy(self.report)
        bad["holdout_predictions"][0]["predicted_filled"]="0"
        with patch.object(continuous,"geometry") as measured,self.assertRaises(ValueError):
            continuous.diagnostics(self.inputs,bad)
        measured.assert_not_called()

    def selected(self, root):
        raw,report=encode(self.inputs),encode(self.report)
        marker=base.selection_bytes(base.selection_for(raw,report,"a"*64))
        for name,data in (("selection.json",marker),("input.json",raw),("report.json",report)):
            (root/name).write_bytes(data)
        return base.digest(marker)

    def test_cli_and_selected_bytes_and_claims(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            digest=self.selected(root)
            result=continuous.review(root,digest)
            self.assertTrue(result["selected_bytes_verified"])
            for key in ("holdout_used_for_factor_selection","new_production_factor_selected",
                        "calibration_reexecuted","independent_provenance_verified",
                        "empirical_calibration_qualified","deployment_authorized"):
                self.assertIs(result[key],False)
            cmd=[sys.executable,"-B",str(Path(continuous.__file__).resolve()),str(root),"--sha256"]
            done=subprocess.run(cmd+[digest],capture_output=True,check=True)
            self.assertEqual(json.loads(done.stdout),result)
            refused=subprocess.run(cmd+["0"*64],capture_output=True)
            self.assertEqual(refused.returncode,1)
            self.assertEqual(refused.stdout,b"")
            self.assertNotIn(str(root).encode(),refused.stderr)

    def test_mutation_or_same_byte_replacement_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            digest=self.selected(root)
            path=root/"input.json"
            raw=path.read_bytes()
            path.write_bytes(raw+b" ")
            with self.assertRaises(ValueError):
                continuous.review(root,digest)
            path.write_bytes(raw)
            original=continuous.diagnostics
            def replace(inputs,report):
                result=original(inputs,report)
                replacement=root/"replacement"
                replacement.write_bytes(raw)
                os.replace(replacement,path)
                return result
            with patch.object(continuous,"diagnostics",replace),self.assertRaises(ValueError):
                continuous.review(root,digest)


if __name__=="__main__":
    unittest.main()
