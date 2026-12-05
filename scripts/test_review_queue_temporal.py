"""Exact chronological queue diagnostics and evidence admission regressions."""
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
import review_queue_calibration_numeric as numeric
import review_queue_temporal as temporal
from test_qualify_queue_calibration import FIXTURE, encode, fixture_report


def wire(n,d=1):
    value = F(n,d)
    return {"numerator":str(value.numerator),"denominator":str(value.denominator)}


class TimingTests(unittest.TestCase):
    def test_exact_offset_and_nanosecond_timestamps(self):
        self.assertEqual(temporal.stamp("1970-01-01T09:00:00.000000001+09:00"),1)
        self.assertEqual(temporal.stamp("1969-12-31T23:59:59.999999999Z"),-1)
        self.assertEqual(temporal.stamp("1970-01-01T00:00:00Z"),0)

    def test_empty_and_singleton_distributions(self):
        empty = temporal.distribution([])
        self.assertEqual(empty["count"],0)
        self.assertEqual(empty["sum_ns"],0)
        for key in ("min_ns","max_ns","mean_ns","p50_ns","p95_ns","p99_ns"):
            self.assertIsNone(empty[key])
        single = temporal.distribution([17])
        self.assertEqual(single["mean_ns"],wire(17))
        for key in ("min_ns","max_ns","p50_ns","p95_ns","p99_ns"):
            self.assertEqual(single[key],17)

    def test_nearest_rank_and_exact_mean(self):
        result = temporal.distribution([9,3,1,0])
        self.assertEqual(result["mean_ns"],wire(13,4))
        self.assertEqual(result["p50_ns"],1)
        self.assertEqual(result["p95_ns"],9)
        self.assertEqual(result["p99_ns"],9)
        for value in (-1,True,0.1,None):
            with self.assertRaises(ValueError):
                temporal.distribution([value])

    def test_sequence_observation_only(self):
        result = temporal.sequence_summary([1,4,4,3,None,6,7])
        self.assertEqual(result["snapshots_with_sequence"],6)
        self.assertEqual(result["snapshots_without_sequence"],1)
        self.assertEqual(result["adjacent_pairs"],{
            "advanced":2,"equal":1,"regressed":1,"missing":2})
        self.assertIs(result["native_continuity_verified"],False)
        for value in (-1,2**64,True,"1"):
            with self.assertRaises(ValueError):
                temporal.sequence_summary([value])

    def test_tape_boundary_spacing_and_equal_print_timestamps(self):
        row = {"trades":[{"timestamp":"1970-01-01T00:00:00.000000002Z"},
                         {"timestamp":"1970-01-01T00:00:00.000000002Z"},
                         {"timestamp":"1970-01-01T00:00:00.000000005Z"}]}
        result = temporal.tape_timing(row,0,5)
        self.assertEqual(result,{"rows":3,"same_timestamp_pairs":1,
            "inter_print_gaps":[0,3],"first_print_wait":2,
            "last_print_to_end":0,"maximum_spacing":3,"empty_horizon":None})

    def test_empty_tape_is_not_asserted_as_complete(self):
        self.assertEqual(temporal.tape_timing({"trades":[]},10,17),
                         {"rows":0,"same_timestamp_pairs":0,"inter_print_gaps":[],
                          "first_print_wait":None,"last_print_to_end":None,
                          "maximum_spacing":7,"empty_horizon":7})

    def test_tape_rejects_noncausal_prints(self):
        for times in [[0],[6],[4,3]]:
            row = {"trades":[{"timestamp":f"1970-01-01T00:00:0{time}Z"} for time in times]}
            with self.assertRaises(ValueError):
                temporal.tape_timing(row,0,5*10**9)


class ReviewTests(unittest.TestCase):
    def setUp(self):
        self.inputs = json.loads(FIXTURE.read_bytes())
        self.report = fixture_report(self.inputs)
        self.rows = self.inputs["observations"]

    def test_fixture_exact_time_accounting(self):
        result = temporal.diagnostics(self.inputs,self.report)
        self.assertEqual(result["selected_factor"],wire(1,2))
        for name in ("training","holdout"):
            partition = result[name]["temporal_support"]
            self.assertEqual(partition["orders"],2)
            self.assertEqual(partition["elapsed_span_ns"],13_050_000_000)
            self.assertEqual(partition["selected_window_duration_ns"],6_100_000_000)
            self.assertEqual(partition["between_selected_windows_ns"],6_950_000_000)
            self.assertEqual(partition["selected_window_fraction_of_span"],wire(122,261))
            self.assertEqual(partition["snapshot_age"]["mean_ns"],wire(50_000_000))
            self.assertEqual(partition["observation_horizon"]["mean_ns"],wire(3_000_000_000))
            self.assertEqual(partition["snapshot_sequences"]["adjacent_pairs"]["advanced"],1)
            tape = partition["retained_tape"]
            self.assertEqual(tape["rows"],2)
            self.assertEqual(tape["orders_with_prints"],2)
            self.assertEqual(tape["orders_without_prints"],0)
            self.assertEqual(tape["first_print_wait"]["sum_ns"],2_000_000_000)
            self.assertEqual(tape["last_print_to_end"]["sum_ns"],4_000_000_000)
            self.assertEqual(tape["within_order_adjacent_print_spacing"]["count"],0)
            self.assertEqual(tape["maximum_spacing_per_order_including_boundaries"]["p99_ns"],
                             2_000_000_000)

    def test_model_eligible_tape_reconciles_both_sides(self):
        grid = numeric.review_details(self.inputs,self.report)
        rows = deepcopy(self.rows[:2])
        for row in rows:
            first = row["trades"][0]
            same_side = dict(first, side=row["side"], trade_id="same-"+row["order_id"])
            outside = dict(first, price="101" if row["side"]=="Buy" else "100",
                           trade_id="outside-"+row["order_id"])
            row["trades"].extend([same_side,outside])
        result = temporal.eligible_tape(grid.training,rows)
        self.assertEqual(result["rows_by_model_eligibility"],{
            "same_side":2,"opposite_side_outside_limit":2,"eligible":2})
        self.assertEqual(result["sum_eligible_quantity"],wire(11))
        self.assertEqual(result["orders_with_eligible_prints"],2)
        self.assertEqual(result["orders_without_eligible_prints"],0)
        self.assertEqual(result["first_eligible_print_wait"]["mean_ns"],wire(10**9))
        self.assertEqual(result["maximum_eligible_spacing_per_order_including_boundaries"]["max_ns"],
                         2*10**9)

    def test_retained_but_no_eligible_prints_and_volume_mismatch(self):
        grid = numeric.review_details(self.inputs,self.report)
        row = deepcopy(self.rows[0])
        row["trades"][0]["side"] = row["side"]
        sample = grid.training[0]
        with self.assertRaisesRegex(ValueError,"eligible tape volume mismatch"):
            temporal.eligible_tape([sample],[row])
        sample = numeric.Sample(sample.order_id,sample.quantity,F(0),sample.visible,F(0))
        result = temporal.eligible_tape([sample],[row])
        self.assertEqual(result["rows_by_model_eligibility"]["same_side"],1)
        self.assertEqual(result["orders_without_eligible_prints"],1)
        self.assertEqual(result["first_eligible_print_wait"]["count"],0)
        self.assertEqual(result["no_eligible_print_observation_horizon"]["mean_ns"],wire(3*10**9))
        self.assertEqual(result["sum_eligible_quantity"],wire(0))

    def test_split_gap_is_exact_and_not_combined_into_partitions(self):
        result = temporal.diagnostics(self.inputs,self.report)
        self.assertEqual(result["split"],{
            "holdout_boundary_unix_ns":str(temporal.stamp(self.inputs["holdout_start"])),
            "training_end_to_boundary_ns":2_000_000_000,
            "boundary_to_holdout_snapshot_ns":4_950_000_000,
            "training_end_to_holdout_snapshot_ns":6_950_000_000,
            "adjacent_snapshot_sequence_comparison":"advanced"})
        self.assertTrue(all(x==wire(0) for key,x in result["holdout_minus_training"].items()
                            if "error" in key))
        self.assertEqual(result["holdout_minus_training"]["sample_mean_observed_fill_fraction"],wire(0))

    def test_empty_tape_order_and_missing_sequence(self):
        rows = deepcopy(self.rows[:2])
        rows[0]["trades"] = []
        rows[0]["snapshot"].pop("sequence")
        result = temporal.chronology(rows)
        self.assertEqual(result["snapshot_sequences"]["adjacent_pairs"]["missing"],1)
        self.assertEqual(result["retained_tape"]["orders_without_prints"],1)
        self.assertEqual(result["retained_tape"]["empty_observation_horizon"]["max_ns"],3_000_000_000)
        self.assertEqual(result["retained_tape"]["maximum_spacing_per_order_including_boundaries"]["max_ns"],
                         3_000_000_000)

    def test_overlapping_and_empty_intervals_refused(self):
        with self.assertRaises(ValueError):
            temporal.chronology([])
        rows = deepcopy(self.rows[:2])
        rows[1]["snapshot"]["timestamp"] = rows[0]["observed_until"]
        with self.assertRaises(ValueError):
            temporal.chronology(rows)

    def test_residual_runs_exact_chronological_signs(self):
        result = temporal.residual_runs([F(-1),F(-1,2),F(0),F(1),F(1,4),F(-1),F(0)])
        self.assertEqual(result,{"counts":{"under":3,"exact":2,"over":2},
            "runs":{"under":2,"exact":2,"over":1},
            "longest_run_orders":{"under":2,"exact":1,"over":2},
            "adjacent_sign_changes":4})
        self.assertEqual(temporal.residual_runs([])["adjacent_sign_changes"],0)

    def test_fixed_halves_reconcile_and_no_alternate_factors(self):
        grid = numeric.review_details(self.inputs,self.report)
        factors = []
        original = numeric.predict
        def tracked(sample,factor):
            factors.append(factor)
            return original(sample,factor)
        with patch.object(numeric,"predict",side_effect=tracked):
            result = temporal.fixed_factor_partition(grid.holdout,self.rows[2:],grid.selected)
        self.assertEqual(factors,[F(1,2),F(1,2)])
        errors = result["fixed_factor_errors"]
        self.assertEqual(errors["earlier_half_by_order_count"]["samples"],1)
        self.assertEqual(errors["later_half_by_order_count"]["samples"],1)
        self.assertEqual(errors["overall"]["samples"],2)
        self.assertEqual(errors["residual_sign_runs"]["longest_run_orders"]["exact"],2)

    def test_odd_and_single_sample_partition(self):
        grid = numeric.review_details(self.inputs,self.report)
        samples = grid.training+grid.holdout
        for n in (1,3):
            data = temporal.fixed_factor_partition(samples[:n],self.rows[:n],grid.selected)
            errors = data["fixed_factor_errors"]
            self.assertEqual(errors["earlier_half_by_order_count"]["samples"],(n+1)//2)
            self.assertEqual(errors["later_half_by_order_count"]["samples"],n//2)
            if n == 1:
                self.assertIsNone(errors["later_half_by_order_count"]["sample_mean_absolute_fill_fraction_error"])

    def test_sample_order_mismatch_refused(self):
        grid = numeric.review_details(self.inputs,self.report)
        with self.assertRaises(ValueError):
            temporal.fixed_factor_partition(grid.training,list(reversed(self.rows[:2])),grid.selected)

    def test_modified_report_and_temporal_work_budget_refused(self):
        bad = deepcopy(self.report)
        bad["holdout_predictions"][0]["predicted_filled"]="2"
        with self.assertRaises(ValueError):
            temporal.diagnostics(self.inputs,bad)
        grid = numeric.review_details(self.inputs,self.report)
        with patch.object(numeric,"review_details",return_value=grid), \
                patch.object(numeric,"MAX_GRID_WORK",31):
            with self.assertRaises(ValueError):
                temporal.diagnostics(self.inputs,self.report)

    def test_selected_digest_cli_and_provenance_limits(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            raw,report = encode(self.inputs),encode(self.report)
            marker = base.selection_bytes(base.selection_for(raw,report,"a"*64))
            for name,data in (("selection.json",marker),("input.json",raw),("report.json",report)):
                (root/name).write_bytes(data)
            digest = base.digest(marker)
            result = temporal.review(root,digest)
            self.assertIs(result["selected_bytes_verified"],True)
            self.assertIs(result["numeric_comparison_performed"],True)
            for claim in ("holdout_used_for_factor_selection","native_trade_coverage_verified",
                          "snapshot_sequence_continuity_verified","independent_provenance_verified",
                          "calibration_reexecuted","statistical_confidence_established",
                          "empirical_calibration_qualified","deployment_authorized"):
                self.assertIs(result[claim],False)
            script = Path(temporal.__file__).resolve()
            command = [sys.executable,"-B",str(script),str(root),"--sha256",digest]
            completed = subprocess.run(command,capture_output=True,check=True)
            self.assertEqual(json.loads(completed.stdout),result)
            (root/"input.json").write_bytes(raw+b" ")
            failed = subprocess.run(command,capture_output=True)
            self.assertEqual(failed.returncode,1)
            self.assertEqual(failed.stdout,b"")
            self.assertIn(b"refused",failed.stderr)


if __name__ == "__main__":
    unittest.main()
