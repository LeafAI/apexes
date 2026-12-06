"""Independent paired calendar support accounting and selected closure tests."""
from datetime import date, timedelta
import itertools
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import unittest
from unittest.mock import patch

import acquire_depth_evidence as acquisition
import review_depth_daily as daily
import review_depth_paired_daily as paired
import review_depth_payload as payload
import test_review_depth_journal as fixtures
from test_review_depth_payload import seal

DAY = paired.DAY
DATE = date(2026, 12, 1)
START = daily.day_start(DATE)
SCRIPT = Path(__file__).with_name("review_depth_paired_daily.py")


def ranges(bits):
    """Independent unit-grid oracle for contiguous occupied cells."""
    return [(i, j) for i, j in itertools.combinations(range(len(bits)+1), 2)
            if all(bits[i:j]) and (i == 0 or not bits[i-1])
            and (j == len(bits) or not bits[j])]


def market(name, first, count, spans):
    """Synthetic already-verified daily summary, independent of interval splitter."""
    begin = START + first*DAY
    rows = []
    for index in range(count):
        a = begin + index*DAY
        duration = sum(max(0, min(a+DAY, end)-max(a, start))
                       for start, end in spans)
        rows.append({"day": (DATE+timedelta(days=first+index)).isoformat(),
                     "events": index+1, "bridged_support_ns": duration})
    return {"market": name, "daily_partition_coverage": {"days": rows},
            "observation_support": {
                "segments": [{"first_increment_ns": a, "last_increment_ns": b}
                             for a, b in spans],
                "bridged_observation_span_ns": sum(b-a for a,b in spans),
                "first_recorded_ns": begin,
                "last_recorded_ns": begin+count*DAY-1}}


class PartitionTests(unittest.TestCase):
    def test_exhaustive_small_grid(self):
        for left in itertools.product((0,1), repeat=5):
            for right in itertools.product((0,1), repeat=5):
                expected = [("both" if a and b else "spot_only" if a
                             else "perpetual_only" if b else "neither")
                            for a,b in zip(left,right)]
                actual = paired.partition(0,5,ranges(left),ranges(right))
                self.assertEqual([kind for kind,a,b in actual
                                  for _ in range(a,b)], expected)
                self.assertTrue(all(a[0] != b[0] for a,b in zip(actual,actual[1:])))
                summary = paired.state_summary(actual)
                for key in paired.CLASSES:
                    self.assertEqual(summary[key]["duration_ns"], expected.count(key))

    def test_randomized_boundary_conservation(self):
        rng = random.Random(839)
        for _ in range(100):
            left = [rng.randrange(2) for _ in range(40)]
            right = [rng.randrange(2) for _ in range(40)]
            a,b = ranges(left),ranges(right)
            result = paired.state_summary(paired.partition(0,40,a,b))
            self.assertEqual(result["both"]["duration_ns"],
                             sum(x and y for x,y in zip(left,right)))
            self.assertEqual(sum(v["duration_ns"] for v in result.values()), 40)

    def test_adjacent_intervals_coalesce(self):
        self.assertEqual(paired.partition(0,10,[(0,2),(2,5)],[(5,8)]),
                         [("spot_only",0,5),("perpetual_only",5,8),("neither",8,10)])

    def test_full_overlap_and_empty(self):
        for a,b,key in (([(0,10)],[(0,10)],"both"),([],[],"neither"),
                        ([(0,10)],[],"spot_only"),([],[(0,10)],"perpetual_only")):
            self.assertEqual(paired.partition(0,10,a,b), [(key,0,10)])

    def test_invalid_partition_inputs(self):
        for rows in ([(-1,2)],[(1,11)],[(2,2)],[(1,4),(3,5)],
                     [(5,6),(2,3)],[(False,2)],[(1,2.0)]):
            for left,right in ((rows,[]),([],rows)):
                with self.subTest(rows=rows), self.assertRaises(ValueError):
                    paired.partition(0,10,left,right)
        for start,end in ((0,0),(2,1),(False,1),(0,1.5)):
            with self.assertRaises(ValueError):
                paired.partition(start,end,[],[])

    def test_longest_piece_and_counts(self):
        report = paired.state_summary(paired.partition(0,20,[(1,3),(9,15)],[]))
        self.assertEqual(report["spot_only"],
                         {"duration_ns":8,"pieces":2,"longest_piece_ns":6})
        self.assertEqual(report["neither"],
                         {"duration_ns":12,"pieces":3,"longest_piece_ns":6})
        self.assertEqual(report["both"],
                         {"duration_ns":0,"pieces":0,"longest_piece_ns":0})


class DayAllocationTests(unittest.TestCase):
    def test_exact_midnight_and_nanosecond(self):
        d = START+DAY
        self.assertEqual(paired.intervals_by_day([(d-1,d),(d,d+1)],START,2),
                         [[(d-1,d)],[(d,d+1)]])

    def test_empty_intermediate_days_with_spanning_interval(self):
        self.assertEqual(paired.intervals_by_day([(START+DAY-1,START+3*DAY+1)],START,4),
                         [[(START+DAY-1,START+DAY)],
                          [(START+DAY,START+2*DAY)],
                          [(START+2*DAY,START+3*DAY)],
                          [(START+3*DAY,START+3*DAY+1)]])

    def test_empty_input(self):
        self.assertEqual(paired.intervals_by_day([],START,3), [[],[],[]])

    def test_budget_refusal(self):
        for n in (0,-1,True,payload.MAX_PARTITIONS+1):
            with self.assertRaises(ValueError):
                paired.intervals_by_day([],START,n)

    def test_overlap_and_outside_refusal(self):
        for rows in ([(START-1,START+1)],[(START,START+DAY+1)],
                     [(START,START)],[(START,START+3),(START+2,START+4)]):
            with self.assertRaises(ValueError):
                paired.intervals_by_day(rows,START,1)


class CalendarTests(unittest.TestCase):
    def test_exact_four_state_conservation(self):
        a = market("spot",0,1,[(START+1,START+5)])
        b = market("usd_m_perpetual",0,1,[(START+3,START+7)])
        result = paired.calendar([a,b])
        self.assertEqual(result["support_duration_ns"],
                         {"both":2,"spot_only":2,"perpetual_only":2,"neither":DAY-6})
        self.assertEqual(result["intersection_share_of_union"],
                         {"numerator":"1","denominator":"3"})

    def test_disjoint_calendar_and_unselected_null(self):
        a = market("spot",0,1,[(START+1,START+2)])
        b = market("usd_m_perpetual",2,1,[(START+2*DAY+1,START+2*DAY+2)])
        result = paired.calendar([a,b])
        self.assertEqual(result["calendar_days"],3)
        self.assertEqual([r["selected_calendar_scope"] for r in result["days"]],
                         ["spot_only","neither","perpetual_only"])
        self.assertEqual(result["days"][1]["retained_events"],
                         {"spot":None,"usd_m_perpetual":None})
        self.assertEqual(result["support_duration_ns"]["neither"],3*DAY-2)
        self.assertIsNone(result["days"][1]["intersection_share_of_union"])

    def test_selected_empty_is_distinct_from_unselected(self):
        a = market("spot",0,2,[])
        a["daily_partition_coverage"]["days"][1]["events"] = 0
        b = market("usd_m_perpetual",0,1,[])
        result = paired.calendar([a,b])
        self.assertEqual(result["days"][1]["retained_events"],
                         {"spot":0,"usd_m_perpetual":None})
        self.assertIsNone(result["intersection_share_of_union"])

    def test_cross_midnight_pair(self):
        d = START+DAY
        a = market("spot",0,2,[(d-3,d+5)])
        b = market("usd_m_perpetual",0,2,[(d-1,d+2)])
        result = paired.calendar([a,b])
        self.assertEqual([r["support_states"]["both"]["duration_ns"]
                          for r in result["days"]],[1,2])
        self.assertEqual(result["support_duration_ns"]["both"],3)

    def test_invalid_marginal_refused(self):
        a = market("spot",0,1,[(START+1,START+3)])
        b = market("usd_m_perpetual",0,1,[])
        a["daily_partition_coverage"]["days"][0]["bridged_support_ns"] = 1
        with self.assertRaisesRegex(ValueError,"daily support mismatch"):
            paired.calendar([a,b])

    def test_global_mismatch_refused(self):
        a = market("spot",0,1,[(START+1,START+3)])
        b = market("usd_m_perpetual",0,1,[])
        a["observation_support"]["bridged_observation_span_ns"] = 3
        with self.assertRaisesRegex(ValueError,"calendar conservation"):
            paired.calendar([a,b])

    def test_wrong_order_and_noncontiguous_days_refused(self):
        a = market("spot",0,2,[])
        b = market("usd_m_perpetual",0,1,[])
        with self.assertRaises(ValueError):
            paired.calendar([b,a])
        a["daily_partition_coverage"]["days"][1]["day"] = "2026-12-03"
        with self.assertRaises(ValueError):
            paired.calendar([a,b])

    def test_union_budget_refused(self):
        a = market("spot",0,1,[])
        b = market("usd_m_perpetual",payload.MAX_PARTITIONS,1,[])
        with self.assertRaisesRegex(ValueError,"union calendar budget"):
            paired.calendar([a,b])

    def test_limitations_explicit(self):
        result = paired.calendar([market("spot",0,1,[]),
                                  market("usd_m_perpetual",0,1,[])])
        for key in ("unselected_calendar_is_missing_data",
                    "neither_support_is_exchange_downtime",
                    "overlapping_support_is_simultaneous_availability"):
            self.assertIs(result[key],False)


class SelectedPairTests(unittest.TestCase):
    def setUp(self):
        self.builder = fixtures.PairedTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)

    def test_deterministic_offline_pair(self):
        self.builder.build(seal)
        with patch.object(acquisition.depth_capture_process.subprocess, "Popen") as run:
            result = paired.verify(self.builder.root,self.builder.selected)
            run.assert_not_called()
        self.assertEqual(result,paired.verify(self.builder.root,self.builder.selected))
        self.assertTrue(result["paired_daily_support_conservation_verified"])
        self.assertEqual(result["paired_daily_support"]["support_duration_ns"]["both"],1)
        for key in ("upstream_completeness_verified","independently_attested",
                    "replay_executed","deployment_authorized",
                    "continuous_market_coverage_verified"):
            self.assertFalse(result[key])

    def test_asymmetric_retained_calendar(self):
        def mutate(market_name,rows,selection,bundle):
            seal(market_name,rows,selection,bundle,across_days=market_name=="spot")
        self.builder.build(mutate)
        report = paired.verify(self.builder.root,self.builder.selected)["paired_daily_support"]
        self.assertEqual(report["calendar_days"],3)
        self.assertEqual(report["days"][1]["retained_events"],
                         {"spot":0,"usd_m_perpetual":None})
        self.assertEqual(report["days"][2]["selected_calendar_scope"],"spot_only")

    def test_rehashed_wrong_partition_refused(self):
        def mutate(market_name,rows,selection,bundle):
            seal(market_name,rows,selection,bundle)
            bundle["dataset"]["manifest"]["partitions"][0]["event_count"] += 1
        self.builder.build(mutate)
        with self.assertRaises(ValueError):
            paired.verify(self.builder.root,self.builder.selected)

    def test_late_same_bytes_replacement_refused(self):
        self.builder.build(seal)
        original = daily.inspect
        def mutate(bundle,raw,selection,instrument):
            result = original(bundle,raw,selection,instrument)
            if selection["market"] == "usd_m_perpetual":
                target = self.builder.root/"spot"/"qualified.json"
                replacement = target.with_name("replacement")
                replacement.write_bytes(target.read_bytes())
                os.replace(replacement,target)
            return result
        with patch.object(daily,"inspect",side_effect=mutate), self.assertRaises(ValueError):
            paired.verify(self.builder.root,self.builder.selected)

    def test_cli_selected_digest_and_refusal(self):
        self.builder.build(seal)
        command = [sys.executable,"-B",str(SCRIPT),str(self.builder.root),"--sha256"]
        good = subprocess.run(command+[self.builder.selected],capture_output=True,check=True)
        self.assertEqual(json.loads(good.stdout),paired.verify(self.builder.root,self.builder.selected))
        bad = subprocess.run(command+["0"*64],capture_output=True)
        self.assertEqual(bad.returncode,1)
        self.assertEqual(bad.stdout,b"")
        self.assertNotIn(str(self.builder.root).encode(),bad.stderr)


if __name__ == "__main__":
    unittest.main()
