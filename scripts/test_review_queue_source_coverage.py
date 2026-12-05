"""Regression and refusal tests for selected queue source coverage diagnostics."""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import review_queue_source_coverage as coverage
import review_queue_source_closure as closure
import test_review_queue_source_closure as fixtures
from test_review_queue_source_closure import receipts
from test_qualify_queue_calibration import FIXTURE, fixture_report, encode
import qualify_queue_calibration as base


class CoverageTests(unittest.TestCase):
    def setUp(self):
        self.inputs = json.loads(FIXTURE.read_bytes())
        self.report = fixture_report(self.inputs)
        self.market, self.orders = receipts(self.inputs)

    def result(self):
        closure.reconcile(self.inputs,self.report,self.market,self.orders)
        return coverage.coverage(self.inputs,self.report,self.market,self.orders)

    def test_cohort_counts_and_receipt_duration(self):
        result = self.result()
        self.assertEqual(result["receipt_window_ns"],60_000_000_000)
        self.assertEqual(result["sample_window_duration_ns"] +
                         result["outside_sample_window_duration_ns"],60_000_000_000)
        self.assertEqual(result["unselected_snapshot_rows"],0)
        for group in result["cohorts"].values():
            self.assertEqual(group["samples"],2)
            self.assertEqual(group["trade_rows"],2)
            self.assertEqual(group["snapshot_age_ns"]["count"],2)
            self.assertEqual(group["maximum_recorded_print_gap_per_window_ns"]["count"],2)
            self.assertEqual(group["eligible_trade_rows"]+group["ineligible_trade_rows"],2)
        self.assertEqual(result["cohorts"]["training"]["maker_fill_rows"],2)
        self.assertEqual(result["cohorts"]["holdout"]["maker_fill_rows"],1)
        self.assertFalse(result["market_completeness_verified"])

    def test_outside_prints_classified_without_claiming_missing_data(self):
        template = self.market["trades"][0]
        for i,t in enumerate(("2026-01-01T00:00:00Z","2026-01-01T00:00:15Z",
                              "2026-01-01T00:01:00Z")):
            self.market["trades"].append({**template,"trade_id":f"outside-{i}","timestamp":t})
        self.market["trades"].sort(key=lambda t:base.timestamp(t["timestamp"]))
        result = self.result()
        self.assertEqual(result["retained_trade_rows_outside_windows"],
                         {"before_first_window":1,"between_windows":1,"after_last_window":1})
        self.assertFalse(result["outside_window_prints_are_missing_data"])

    def test_empty_tape_distribution(self):
        self.assertEqual(coverage.distribution([]),
                         {"count":0,"minimum":None,"median_lower":None,"maximum":None})
        self.assertEqual(coverage.distribution([9,1,4,3])["median_lower"],3)
        with self.assertRaises(ValueError):
            coverage.distribution([-1])
        with self.assertRaises(ValueError):
            coverage.distribution([True])

    def test_acceptance_excluded_and_horizon_included(self):
        first=self.inputs["observations"][0]
        before=deepcopy(self.market["trades"][0])
        before.update(trade_id="at-acceptance",timestamp=first["accepted_at"])
        self.market["trades"].insert(0,before)
        end=deepcopy(self.market["trades"][0])
        end.update(trade_id="at-horizon",timestamp=first["observed_until"],side=first["side"])
        first["trades"].append(end)
        self.market["trades"].insert(2,end)
        result=self.result()
        self.assertEqual(result["retained_trade_rows_outside_windows"]["before_first_window"],1)
        group=result["cohorts"]["training"]
        self.assertEqual(group["trade_rows"],3)
        self.assertGreaterEqual(group["trades_at_horizon"],1)
        self.assertGreaterEqual(group["ineligible_trade_rows"],1)

    def test_extra_unused_snapshot(self):
        row = deepcopy(self.market["snapshots"][0])
        row["timestamp"]="2026-01-01T00:00:00Z"
        self.market["snapshots"].insert(0,row)
        result=self.result()
        self.assertEqual(result["unselected_snapshot_rows"],1)
        self.assertEqual(result["snapshot_interval_ns"]["count"],4)
        self.assertFalse(result["snapshot_sequence_continuity_verified"])

    def test_missing_snapshot_sequences_are_counted_not_repaired(self):
        self.inputs["observations"][0]["snapshot"].pop("sequence",None)
        self.market["snapshots"][0].pop("sequence",None)
        result=self.result()
        self.assertGreaterEqual(result["cohorts"]["training"]["snapshot_sequence_missing"],1)

    def test_multiple_fill_rows_preserve_quantity(self):
        before=self.result()["cohorts"]["training"]
        fills=self.orders["orders"][0]["fills"]
        first=deepcopy(fills[0])
        first.update(fill_id="split",quantity="0.125")
        fills[0]["quantity"]="1.875"
        fills.insert(0,first)
        after=self.result()["cohorts"]["training"]
        self.assertEqual(after["maker_fill_rows"],before["maker_fill_rows"]+1)
        self.assertEqual(after["observed_maker_fill_volume"],before["observed_maker_fill_volume"])
        self.assertEqual(after["multiple_fill_samples"],1)
        self.assertFalse(self.result()["fill_latency_measures_exchange_execution_latency"])

    def test_zero_fill_window_contributes_full_window_gap(self):
        group=coverage.Cohort()
        row=self.inputs["observations"][0]
        row["observed_filled"]="0"
        start,end,snapshots,trades=closure.market_index(self.market,self.inputs)
        snapshot=snapshots[0]
        group.add(row,snapshot,[],{"fills":[]},self.inputs["max_snapshot_age_ms"]*10**6)
        out=group.report()
        duration=out["window_duration_ns"]["maximum"]
        self.assertEqual(out["empty_trade_windows"],1)
        self.assertEqual(out["windows_without_eligible_trades"],1)
        self.assertEqual(out["zero_fill_samples"],1)
        self.assertEqual(out["maximum_recorded_fill_gap_per_window_ns"]["maximum"],duration)
        self.assertEqual(out["maximum_eligible_print_gap_per_window_ns"]["maximum"],duration)
        self.assertIsNone(out["acceptance_to_first_fill_ns"]["minimum"])
        self.assertIsNone(out["acceptance_to_first_trade_ns"]["minimum"])

    def test_exact_nanosecond_gap_and_median(self):
        a=base.timestamp("2026-01-01T00:00:00.999999999Z")
        b=base.timestamp("2026-01-01T00:00:01Z")
        self.assertEqual(coverage.ns(a,b),1)
        self.assertEqual(coverage.distribution([1,0])["median_lower"],0)

    def test_eligibility_both_sides(self):
        from fractions import Fraction as F
        t=(None,None,"Sell",F(100),F(1))
        self.assertTrue(coverage.eligible("Buy",F(100),t))
        self.assertFalse(coverage.eligible("Buy",F(99),t))
        self.assertFalse(coverage.eligible("Sell",F(99),t))
        t=(None,None,"Buy",F(100),F(1))
        self.assertTrue(coverage.eligible("Sell",F(100),t))
        self.assertFalse(coverage.eligible("Sell",F(101),t))

    def test_fraction_and_gap_claims(self):
        result=self.result()
        from fractions import Fraction
        r=result["sample_duration_fraction_of_receipt"]
        self.assertEqual(Fraction(int(r["numerator"]),int(r["denominator"])),
                         Fraction(result["sample_window_duration_ns"],result["receipt_window_ns"]))
        self.assertFalse(result["recorded_print_gaps_prove_feed_loss"])

    def test_source_closure_refuses_omitted_print(self):
        extra=deepcopy(self.market["trades"][0])
        extra["trade_id"]="missing"
        self.market["trades"].insert(1,extra)
        with self.assertRaises(ValueError):
            self.result()


class PinnedCoverageTests(unittest.TestCase):
    def setUp(self):
        # Reuse the exact selected fixture without inheriting unrelated tests.
        fixtures.SelectionTests.setUp(self)

    def write_marker(self):
        return fixtures.SelectionTests.write_marker(self)

    def test_selected_contract_and_cli(self):
        result=coverage.review(self.root,self.digest)
        self.assertEqual(result["kind"],"queue_calibration_source_coverage_review")
        self.assertTrue(result["selected_bytes_verified"])
        self.assertTrue(result["normalized_receipts_reconciled"])
        self.assertFalse(result["empirical_calibration_qualified"])
        self.assertFalse(result["deployment_authorized"])
        self.assertNotIn("fill-0",json.dumps(result))
        cmd=[sys.executable,"-B",str(Path(coverage.__file__).resolve()),str(self.root),"--sha256"]
        good=subprocess.run(cmd+[self.digest],capture_output=True,check=True)
        self.assertEqual(json.loads(good.stdout),result)
        bad=subprocess.run(cmd+["0"*64],capture_output=True)
        self.assertEqual(bad.returncode,1)
        self.assertEqual(bad.stdout,b"")
        self.assertNotIn(str(self.root).encode(),bad.stderr)

    def test_mutation_during_diagnostics_refused(self):
        original=coverage.coverage
        def mutate(*args):
            result=original(*args)
            path=self.root/"market.json"
            path.write_bytes(path.read_bytes()+b" ")
            return result
        with patch.object(coverage,"coverage",mutate),self.assertRaises(ValueError):
            coverage.review(self.root,self.digest)

    def test_no_diagnostics_before_source_closure(self):
        with patch.object(closure,"reconcile",side_effect=ValueError("bad source")):
            with patch.object(coverage,"coverage") as diagnostic:
                with self.assertRaises(ValueError):
                    coverage.review(self.root,self.digest)
                diagnostic.assert_not_called()


if __name__=="__main__":
    unittest.main()
