"""Daily retained partition and support reconciliation regressions."""
from datetime import date, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import acquire_depth_evidence as acquisition
import review_depth_daily as daily
import review_depth_inventory as inventory
import review_depth_journal as journal
from test_qualify_paired_depth import instrument
from test_review_depth_journal import fixture, serialize
import test_review_depth_journal as fixtures
from test_review_depth_payload import seal

SCRIPT = Path(__file__).with_name("review_depth_daily.py")


def prepared(market="spot", across_days=False):
    rows, selection, bundle = fixture(market)
    seal(market, rows, selection, bundle, across_days=across_days)
    result = inventory.inspect(bundle, serialize(rows), selection, instrument(market))
    return bundle, selection, result["observation_support"]


class DayTests(unittest.TestCase):
    def setUp(self):
        self.day = date(2026, 12, 1)
        self.start = daily.day_start(self.day)

    def test_exact_utc_midnight(self):
        self.assertEqual(daily.day_start(self.day + timedelta(days=1)) - self.start,
                         daily.DAY_NS)
        part = daily.Daily(self.day, 2)
        part.add(0, self.start, "snapshot")
        part.add(1, self.start + daily.DAY_NS - 1, "increment")
        result = part.report()
        self.assertEqual(result["within_day_observation_span_ns"], daily.DAY_NS - 1)
        self.assertEqual(result["end_event_index_exclusive"], 2)
        with self.assertRaises(ValueError):
            part.add(2, self.start + daily.DAY_NS, "increment")

    def test_empty_partition_has_null_boundaries(self):
        result = daily.Daily(self.day, 0).report()
        for key in ("first_event_ns", "last_event_ns", "first_event_index",
                    "end_event_index_exclusive"):
            self.assertIsNone(result[key])
        self.assertFalse(result["has_retained_events"])
        self.assertEqual(result["within_day_observation_span_ns"], 0)

    def test_equal_timestamps_preserve_events(self):
        part = daily.Daily(self.day, 2)
        part.add(0, self.start, "snapshot")
        part.add(1, self.start, "increment")
        self.assertEqual(part.report()["within_day_observation_span_ns"], 0)
        self.assertEqual(part.report()["events"], 2)

    def test_bad_event_indices_and_counts(self):
        part = daily.Daily(self.day, 2)
        part.add(2, self.start + 1, "snapshot")
        for index, stamp, kind in ((4, self.start + 1, "increment"),
                                   (3, self.start, "increment"),
                                   (3, self.start + 1, "other")):
            with self.subTest(index=index, stamp=stamp, kind=kind):
                with self.assertRaises(ValueError):
                    part.add(index, stamp, kind)
        with self.assertRaisesRegex(ValueError, "count mismatch"):
            part.report()

    def test_support_piece_bounds(self):
        part = daily.Daily(self.day, 0)
        for start, end in ((self.start-1, self.start+1),
                           (self.start, self.start),
                           (self.start, self.start+daily.DAY_NS+1)):
            with self.assertRaises(ValueError):
                part.add_piece(start, end)
        part.add_piece(self.start, self.start + daily.DAY_NS)
        with self.assertRaisesRegex(ValueError, "exceeds"):
            part.add_piece(self.start, self.start+1)

    def test_cross_midnight_half_open_allocation(self):
        days = [daily.Daily(self.day + timedelta(days=i), 0) for i in range(3)]
        boundary = self.start + daily.DAY_NS
        segments = [{"snapshot_ns": boundary-2, "first_increment_ns": boundary-1,
                     "last_increment_ns": boundary}]
        self.assertEqual(daily.allocate_support(days, self.start, segments), (1, 1, 1))
        self.assertEqual([day.bridged_ns for day in days], [1, 0, 0])
        self.assertEqual([day.segment_starts for day in days], [1, 0, 0])
        self.assertEqual([day.segment_ends for day in days], [0, 1, 0])

    def test_support_across_empty_intermediate_day(self):
        days = [daily.Daily(self.day + timedelta(days=i), 0) for i in range(3)]
        start = self.start + daily.DAY_NS - 1
        end = self.start + 2*daily.DAY_NS + 1
        segment = {"snapshot_ns": start, "first_increment_ns": start,
                   "last_increment_ns": end}
        self.assertEqual(daily.allocate_support(days, self.start, [segment]),
                         (1, daily.DAY_NS + 2, 3))
        self.assertEqual([day.bridged_ns for day in days], [1, daily.DAY_NS, 1])
        self.assertEqual(days[1].report()["events"], 0)

    def test_zero_duration_segment_and_invalid_order(self):
        days = [daily.Daily(self.day, 0)]
        segment = {"snapshot_ns": self.start, "first_increment_ns": self.start,
                   "last_increment_ns": self.start}
        self.assertEqual(daily.allocate_support(days, self.start, [segment]), (0, 0, 0))
        self.assertEqual(days[0].segment_starts, 1)
        self.assertEqual(days[0].segment_ends, 1)
        for bad in (dict(segment, snapshot_ns=self.start+1),
                    dict(segment, last_increment_ns=self.start-1),
                    dict(segment, snapshot_ns=self.start-1)):
            with self.assertRaises(ValueError):
                daily.allocate_support([daily.Daily(self.day, 0)], self.start, [bad])

    def test_empty_run_examples_bounded_and_exact(self):
        rows = [{"day": (self.day + timedelta(days=i)).isoformat(), "events": i % 2}
                for i in range(100)]
        report = daily.empty_runs(rows)
        self.assertEqual(report["runs"], 50)
        self.assertEqual(report["longest_run_days"], 1)
        self.assertEqual(len(report["examples"]), daily.MAX_EXAMPLES)
        self.assertEqual(report["omitted_examples"], 50-daily.MAX_EXAMPLES)
        self.assertEqual(daily.empty_runs([])["longest_run_days"], 0)


class ReconciliationTests(unittest.TestCase):
    def test_single_day_exact_accounting_both_markets(self):
        for market in ("spot", "usd_m_perpetual"):
            with self.subTest(market=market):
                bundle, selection, support = prepared(market)
                result = daily.daily(bundle, selection, support)
                self.assertEqual(result["partition_count"], 1)
                self.assertEqual(result["nonempty_partition_count"], 1)
                self.assertEqual(result["empty_partition_count"], 0)
                self.assertEqual(result["events_by_kind"],
                                 {"snapshot": 2, "increment": 3, "invalidation": 4})
                self.assertEqual(result["bridged_support_ns"], 1)
                self.assertEqual(result["days"][0]["segment_starts"], 2)
                self.assertEqual(result["days"][0]["segment_ends"], 2)
                self.assertEqual(result["cross_day_segments"], 0)
                self.assertEqual(result["between_nonempty_day_observation_span_ns"], 0)
                self.assertFalse(result["empty_partitions_are_upstream_empty_days"])
                self.assertFalse(result["bridged_support_is_continuous_market_coverage"])

    def test_empty_day_not_interpolated_across_reset(self):
        bundle, selection, support = prepared(across_days=True)
        result = daily.daily(bundle, selection, support)
        self.assertEqual(result["partition_count"], 3)
        self.assertEqual(result["empty_partition_count"], 1)
        self.assertEqual([row["events"] for row in result["days"]], [6, 0, 3])
        self.assertEqual(result["days"][1]["bridged_support_ns"], 0)
        self.assertEqual(result["empty_partition_runs"]["examples"],
                         [{"first_day": "2026-12-02", "last_day": "2026-12-02", "days": 1}])
        self.assertEqual(result["within_day_observation_span_ns"] +
                         result["between_nonempty_day_observation_span_ns"],
                         support["recorded_span_ns"])

    def test_partition_counts_and_order_refused(self):
        for field, value in (("event_count", 8), ("event_count", True),
                             ("day", "2026-12-02")):
            bundle, selection, support = prepared()
            bundle["dataset"]["manifest"]["partitions"][0][field] = value
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                daily.daily(bundle, selection, support)

    def test_support_summary_mismatch_refused(self):
        for key in ("first_recorded_ns", "last_recorded_ns", "recorded_span_ns",
                    "bridged_observation_span_ns"):
            bundle, selection, support = prepared()
            support[key] += 1
            with self.subTest(key=key), self.assertRaises(ValueError):
                daily.daily(bundle, selection, support)

    def test_reordered_event_refused(self):
        bundle, selection, support = prepared()
        bundle["events"][2], bundle["events"][3] = bundle["events"][3], bundle["events"][2]
        with self.assertRaisesRegex(ValueError, "regressed"):
            daily.daily(bundle, selection, support)


class SelectedPairTests(unittest.TestCase):
    def setUp(self):
        self.builder = fixtures.PairedTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)

    def test_pair_is_deterministic_without_live_calls(self):
        self.builder.build(seal)
        with patch.object(acquisition.depth_capture_process.subprocess, "Popen") as run:
            result = daily.verify(self.builder.root, self.builder.selected)
            run.assert_not_called()
        self.assertEqual(result, daily.verify(self.builder.root, self.builder.selected))
        self.assertTrue(result["selected_daily_partition_counts_verified"])
        self.assertTrue(result["selected_inventory_conservation_verified"])
        for key in ("upstream_completeness_verified", "independently_attested",
                    "replay_executed", "deployment_authorized",
                    "continuous_market_coverage_verified"):
            self.assertFalse(result[key])
        self.assertEqual([m["daily_partition_coverage"]["partition_count"]
                          for m in result["markets"]], [1, 1])

    def test_digest_valid_but_wrong_partition_count_refused(self):
        def mutate(market, rows, selection, bundle):
            seal(market, rows, selection, bundle)
            bundle["dataset"]["manifest"]["partitions"][0]["event_count"] += 1
        self.builder.build(mutate)
        with self.assertRaises(ValueError):
            daily.verify(self.builder.root, self.builder.selected)

    def test_late_leaf_replacement_refused(self):
        self.builder.build(seal)
        original = daily.inspect

        def mutate(bundle, raw, selection, selected_instrument):
            result = original(bundle, raw, selection, selected_instrument)
            if selection["market"] == "usd_m_perpetual":
                target = self.builder.root / "spot" / "qualified.json"
                replacement = target.with_name("replacement")
                replacement.write_bytes(target.read_bytes())
                os.replace(replacement, target)
            return result

        with patch.object(daily, "inspect", side_effect=mutate), self.assertRaises(ValueError):
            daily.verify(self.builder.root, self.builder.selected)

    def test_cli_success_and_refusal(self):
        self.builder.build(seal)
        command = [sys.executable, "-B", str(SCRIPT), str(self.builder.root), "--sha256"]
        good = subprocess.run(command + [self.builder.selected], capture_output=True, check=True)
        self.assertEqual(json.loads(good.stdout), daily.verify(self.builder.root, self.builder.selected))
        bad = subprocess.run(command + ["0"*64], capture_output=True)
        self.assertEqual(bad.returncode, 1)
        self.assertEqual(bad.stdout, b"")
        self.assertNotIn(str(self.builder.root).encode(), bad.stderr)


if __name__ == "__main__":
    unittest.main()
