"""Independent brute-force reference and selected deletion review regressions."""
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
import review_queue_training_stability as stability
from test_qualify_queue_calibration import FIXTURE, encode, fixture_report
from test_review_queue_cohorts import wire

FACTORS = (F(0), F(1,2), F(1))


def sample(i, q, actual, visible=4, traded=4):
    return numeric.Sample(str(i), F(q), F(actual), F(visible), F(traded))


def scores(rows, factors=FACTORS):
    return {factor: numeric.score(rows, factor)[0][numeric.SCORE_FIELDS[0]]
            for factor in factors}


def evaluate(rows, selected=None, sides=None, factors=FACTORS):
    errors = scores(rows, factors)
    selected = min(errors, key=lambda f: (errors[f], f)) if selected is None else selected
    return stability.sensitivity(rows, errors, selected, sides or ["Buy"]*len(rows))


class ExactTests(unittest.TestCase):
    def test_two_incompatible_labels_switch_training_winner(self):
        rows = [sample(1,4,4), sample(2,4,0)]
        result = evaluate(rows, F(1,2), ["Buy","Sell"])
        data = result["overall"]
        self.assertEqual(result["full_training_exact_minima"], 3)
        self.assertEqual(data["unique_exact_minimum_deletions"], 2)
        self.assertEqual(data["selected_is_exact_minimum"], 0)
        self.assertEqual(data["smallest_exact_winner_differs_from_selected"], 2)
        self.assertEqual(data["smallest_exact_winner_differs_from_full_training_exact_winner"], 1)
        self.assertEqual(data["selected_excess_remaining_mean_error"]["mean"], wire(1,2))
        self.assertEqual(data["absolute_factor_displacement"]["mean"], wire(1,2))
        self.assertEqual(data["removed_sample_loss_at_deletion_winner"]["mean"], wire(1))
        self.assertEqual(data["removed_sample_loss_at_original_selected_factor"]["mean"], wire(1,2))
        self.assertEqual(data["removed_sample_loss_comparison"],
                         {"deletion_winner_better":0,"equal":0,"deletion_winner_worse":2})
        self.assertEqual([row["smallest_exact_winner"] for row in data["factor_counts"]], [1,0,1])
        self.assertEqual(result["by_removed_passive_side"]["Buy"]["factor_counts"][2]["smallest_exact_winner"],1)
        self.assertEqual(result["by_removed_passive_side"]["Sell"]["factor_counts"][0]["smallest_exact_winner"],1)

    def test_identical_interior_labels_are_stable(self):
        rows = [sample(i,4,2) for i in range(4)]
        result = evaluate(rows)["overall"]
        self.assertEqual(result["selected_is_exact_minimum"],4)
        self.assertEqual(result["smallest_exact_winner_differs_from_selected"],0)
        self.assertEqual(result["selected_excess_remaining_mean_error"]["maximum"],wire(0))
        self.assertEqual(result["removed_sample_loss_at_deletion_winner"]["maximum"],wire(0))

    def test_flat_grid_distinguishes_tie_membership_from_winner(self):
        rows = [sample(i,4,0,visible=0,traded=0) for i in range(3)]
        data = evaluate(rows,F(1))["overall"]
        self.assertEqual(data["selected_is_exact_minimum"],3)
        self.assertEqual(data["multiple_exact_minima_deletions"],3)
        self.assertEqual(data["maximum_exact_tie_count"],3)
        self.assertEqual(data["smallest_exact_winner_differs_from_selected"],3)
        self.assertEqual(data["selected_excess_remaining_mean_error"]["mean"],wire(0))
        self.assertEqual([row["exact_minimum_member"] for row in data["factor_counts"]],[3,3,3])
        self.assertEqual([row["smallest_exact_winner"] for row in data["factor_counts"]],[3,0,0])

    def test_single_training_sample_has_no_deletion_fit(self):
        result = evaluate([sample(0,4,2)])
        self.assertFalse(result["available"])
        self.assertEqual(result["unavailable_reason"],"single_training_sample")
        self.assertEqual(result["overall"]["deletions"],0)
        self.assertIsNone(result["overall"]["maximum_exact_tie_count"])
        self.assertIsNone(result["overall"]["removed_sample_loss_at_deletion_winner"]["mean"])
        self.assertEqual(result["by_removed_passive_side"]["Sell"]["deletions"],0)

    def test_empty_side_is_not_a_zero_error(self):
        result = evaluate([sample(0,4,2),sample(1,4,2)])
        empty = result["by_removed_passive_side"]["Sell"]
        self.assertEqual(empty["deletions"],0)
        self.assertIsNone(empty["selected_excess_remaining_mean_error"]["mean"])
        self.assertEqual([row["exact_minimum_member"] for row in empty["factor_counts"]],[0,0,0])

    def test_rounding_band_is_distinct_from_exact_minimum(self):
        # Near-flat scores with a difference of exactly 10^-21.
        rows = [sample(i,10**21,0,visible=1,traded=1) for i in range(2)]
        data = evaluate(rows,F(0))["overall"]
        self.assertEqual(data["selected_is_exact_minimum"],0)
        self.assertEqual(data["selected_within_rounding_band"],2)
        self.assertEqual(data["selected_excess_remaining_mean_error"]["mean"],wire(1,10**21))

    def test_deleted_label_does_not_choose_its_own_winner(self):
        rows = [sample(0,4,0),sample(1,4,4),sample(2,4,4)]
        data = evaluate(rows)["overall"]
        self.assertEqual(data["removed_sample_loss_at_deletion_winner"]["mean"],wire(1,3))
        self.assertEqual(data["removed_sample_loss_comparison"]["equal"],3)

    def test_brute_force_every_remaining_grid_against_fast_subtraction(self):
        for observed in itertools.product(range(0,5,2),repeat=3):
            rows = [sample(i,4,o) for i,o in enumerate(observed)]
            selected = min(scores(rows), key=lambda f:(scores(rows)[f],f))
            data = evaluate(rows,selected)["overall"]
            expected_winners = dict.fromkeys(FACTORS,0)
            expected_minima = dict.fromkeys(FACTORS,0)
            excesses = []
            removed = []
            for index,row in enumerate(rows):
                other = rows[:index]+rows[index+1:]
                errors = scores(other)
                minimum = min(errors.values())
                winner = min(f for f in FACTORS if errors[f]==minimum)
                expected_winners[winner] += 1
                for f in FACTORS:
                    expected_minima[f] += int(errors[f]==minimum)
                excesses.append(errors[selected]-minimum)
                removed.append(numeric.score([row],winner)[0][numeric.SCORE_FIELDS[0]])
            with self.subTest(observed=observed):
                self.assertEqual([r["smallest_exact_winner"] for r in data["factor_counts"]],
                                 list(expected_winners.values()))
                self.assertEqual([r["exact_minimum_member"] for r in data["factor_counts"]],
                                 list(expected_minima.values()))
                self.assertEqual(data["selected_excess_remaining_mean_error"]["mean"],
                                 wire((sum(excesses)/3).numerator,(sum(excesses)/3).denominator))
                self.assertEqual(data["removed_sample_loss_at_deletion_winner"]["mean"],
                                 wire((sum(removed)/3).numerator,(sum(removed)/3).denominator))

    def test_budget_and_inconsistent_grid_refused(self):
        rows = [sample(0,4,2),sample(1,4,2)]
        errors = scores(rows)
        with patch.object(numeric,"MAX_GRID_WORK",5), self.assertRaisesRegex(ValueError,"budget"):
            stability.sensitivity(rows,errors,F(1,2),["Buy","Sell"])
        bad = dict(errors)
        bad[F(0)] = F(3,4)
        with self.assertRaises(ValueError):
            stability.sensitivity(rows,bad,F(1,2),["Buy","Sell"])
        with self.assertRaises(ValueError):
            stability.sensitivity(rows,errors,F(1,2),["Buy"])
        with self.assertRaises(ValueError):
            stability.sensitivity(rows,errors,F(0),["Buy","Sell"])

    def test_additional_prediction_work_is_linear_and_no_holdout(self):
        rows = [sample(i,4,2) for i in range(7)]
        errors = scores(rows)
        with patch.object(numeric,"predict",wraps=numeric.predict) as predict:
            stability.sensitivity(rows,errors,F(1,2),["Buy"]*7)
        self.assertEqual(predict.call_count,7*len(FACTORS))
        self.assertEqual({call.args[0].order_id for call in predict.call_args_list},
                         {row.order_id for row in rows})


class SelectionTests(unittest.TestCase):
    def setUp(self):
        self.inputs = json.loads(FIXTURE.read_bytes())
        self.report = fixture_report(self.inputs)

    def test_real_selected_fixture(self):
        result = stability.diagnostics(self.inputs,self.report)
        self.assertEqual(result["training_samples"],2)
        self.assertEqual(result["selected_factor"],wire(1,2))
        self.assertEqual(result["overall"]["deletions"],2)
        self.assertEqual(result["overall"]["selected_is_exact_minimum"],2)
        self.assertEqual(result["overall"]["removed_sample_loss_at_deletion_winner"]["mean"],wire(0))

    def test_only_training_rows_pass_to_deletion_fit(self):
        grid = numeric.review_details(self.inputs,self.report)
        with patch.object(stability,"sensitivity",wraps=stability.sensitivity) as check:
            stability.diagnostics(self.inputs,self.report)
        self.assertEqual(check.call_args.args[0],grid.training)
        self.assertEqual(check.call_args.args[1],grid.errors)
        self.assertEqual(check.call_args.args[2],grid.selected)
        self.assertFalse(set(r.order_id for r in grid.training)&set(r.order_id for r in grid.holdout))

    def test_tampered_holdout_prediction_refused_before_deletion(self):
        bad = deepcopy(self.report)
        bad["holdout_predictions"][0]["predicted_filled"]="0"
        with patch.object(stability,"sensitivity") as check, self.assertRaises(ValueError):
            stability.diagnostics(self.inputs,bad)
        check.assert_not_called()

    def selected(self, root):
        raw,report=encode(self.inputs),encode(self.report)
        marker=base.selection_bytes(base.selection_for(raw,report,"a"*64))
        for name,data in (("selection.json",marker),("input.json",raw),("report.json",report)):
            (root/name).write_bytes(data)
        return base.digest(marker)

    def test_cli_pin_and_redacted_refusal(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            digest=self.selected(root)
            result=stability.review(root,digest)
            self.assertTrue(result["selected_bytes_verified"])
            for key in ("holdout_used_for_factor_selection","alternative_holdout_factors_evaluated",
                        "new_production_factor_selected","statistical_confidence_established",
                        "empirical_calibration_qualified","deployment_authorized"):
                self.assertIs(result[key],False)
            command=[sys.executable,"-B",str(Path(stability.__file__).resolve()),str(root),"--sha256",digest]
            done=subprocess.run(command,capture_output=True,check=True)
            self.assertEqual(json.loads(done.stdout),result)
            (root/"input.json").write_bytes((root/"input.json").read_bytes()+b" ")
            refused=subprocess.run(command,capture_output=True)
            self.assertEqual(refused.returncode,1)
            self.assertEqual(refused.stdout,b"")
            self.assertNotIn(str(root).encode(),refused.stderr)

    def test_same_bytes_path_replacement_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            digest=self.selected(root)
            original=stability.diagnostics
            def replace(inputs,report):
                result=original(inputs,report)
                replacement=root/"replacement"
                replacement.write_bytes((root/"input.json").read_bytes())
                os.replace(replacement,root/"input.json")
                return result
            with patch.object(stability,"diagnostics",replace),self.assertRaises(ValueError):
                stability.review(root,digest)


if __name__=="__main__":
    unittest.main()
