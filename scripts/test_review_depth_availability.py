"""Exact retained observation support and native range diagnostics."""
from copy import deepcopy
import unittest
from unittest.mock import patch

import qualify_paired_depth as paired
import review_depth_availability as availability
import review_depth_book as book
import review_depth_journal as journal
import test_review_depth_journal as fixtures
from test_review_depth_book import populate, populated, rational
from test_review_depth_journal import serialize, at
from test_qualify_paired_depth import instrument


def update_segments(bundle,selection):
    scan=journal.Segments(selection["market"])
    for index,event in enumerate(bundle["events"]):
        value,stamp,invalid=journal.depth(event,selection["symbol"])
        scan.add(index,value,stamp,invalid)
    bundle["dataset"]["collector_receipts"]["segmentation"]=scan.finish()


def inspect(market="spot",mutate=None):
    rows,selection,bundle=populated(market)
    if mutate:
        mutate(bundle)
        update_segments(bundle,selection)
    return availability.inspect(bundle,serialize(rows),selection,instrument(market))


class ArithmeticTests(unittest.TestCase):
    def test_exact_interval_statistics(self):
        g=availability.Gaps()
        self.assertIsNone(g.report()["mean_ns"])
        for n in (0,1,4):
            g.add(n)
        self.assertEqual(g.report(),{"count":3,"zero_count":1,"sum_ns":5,
                                     "min_ns":0,"max_ns":4,"mean_ns":rational(5,3)})
        for bad in (-1,True,1.0):
            with self.assertRaises(ValueError):
                g.add(bad)

    def test_corrupt_interval_summary_refused(self):
        g=availability.Gaps()
        g.add(1)
        g.total=2
        with self.assertRaises(ValueError):
            g.report()

    def test_range_arithmetic(self):
        for first,last,expected in (
                (8,12,("overlap",2,5,3,0)),
                (11,12,("adjacent",2,2,0,0)),
                (12,13,("numeric_gap",3,2,0,1))):
            self.assertEqual(availability.native_range({"first":first,"last":last},10),expected)
        with self.assertRaises(ValueError):
            availability.native_range({"first":8,"last":10},10)

    def test_range_at_u64_boundary(self):
        top=journal.U64
        self.assertEqual(availability.native_range({"first":0,"last":top},top-1),
                         ("overlap",1,top+1,top,0))

    def test_intersection(self):
        cases=[
            ([],[(0,4)],(0,0)),
            ([(0,1)],[(1,2)],(0,0)),
            ([(0,10)],[(2,4),(6,8)],(4,2)),
            ([(0,3),(5,9)],[(1,7)],(4,2)),
            ([(0,5),(5,7)],[(0,5),(5,7)],(7,2)),
        ]
        for a,b,result in cases:
            self.assertEqual(availability.overlap(a,b),result)
            self.assertEqual(availability.overlap(b,a),result)

    def test_invalid_intersection_and_share(self):
        for rows in ([(0,0)],[(2,1)],[(0,3),(2,4)],[(4,5),(0,1)]):
            with self.assertRaises(ValueError):
                availability.overlap(rows,[(0,1)])
        self.assertIsNone(availability.ratio(0,0))
        self.assertEqual(availability.ratio(3,8),rational(3,8))
        for a,b in ((1,0),(-1,3),(5,4)):
            with self.assertRaises(ValueError):
                availability.ratio(a,b)


class SupportTests(unittest.TestCase):
    def test_all_adjacent_intervals_partition_recorded_span(self):
        for market in paired.MARKETS:
            r=inspect(market)["observation_support"]
            self.assertEqual(r["recorded_span_ns"],8)
            self.assertEqual(r["bridged_observation_span_ns"],1)
            self.assertEqual(r["bridged_share_of_recorded_span"],rational(1,8))
            self.assertEqual([r["adjacent_intervals"][k]["count"] for k in availability.KINDS],
                             [2,1,2,1,2])
            self.assertEqual([r["adjacent_intervals"][k]["sum_ns"] for k in availability.KINDS],
                             [2,1,2,1,2])
            self.assertEqual([s["increments"] for s in r["segments"]],[2,1])
            self.assertEqual([s["bridged_observation_span_ns"] for s in r["segments"]],[1,0])

    def test_market_native_ranges_differ(self):
        for market,relation,width,old in (("spot","adjacent","6","0"),
                                         ("usd_m_perpetual","overlap","9","3")):
            r=inspect(market)["observation_support"]["native_range_diagnostics"]
            self.assertEqual(r["relation_counts"][relation],3)
            self.assertEqual(r["by_increment_position"]["first_increment"][relation],2)
            self.assertEqual(r["by_increment_position"]["later_increment"][relation],1)
            self.assertEqual(r["sum_numeric_sequence_advance"],"6")
            self.assertEqual(r["sum_native_range_width"],width)
            self.assertEqual(r["sum_range_labels_at_or_below_prior"],old)
            self.assertFalse(r["numeric_gaps_are_missing_frames"])

    def test_linked_perpetual_numeric_gap(self):
        def mutate(bundle):
            bundle["events"][3]["Depth"]["source_range"]["first"]=14
        r=inspect("usd_m_perpetual",mutate)["observation_support"]["native_range_diagnostics"]
        self.assertEqual(r["relation_counts"],{"adjacent":0,"numeric_gap":1,"overlap":2})
        self.assertEqual(r["sum_numeric_labels_between_prior_and_range"],"1")
        self.assertEqual(r["sum_numeric_sequence_advance"],"6")

    def test_spot_numeric_gap_refused(self):
        def mutate(bundle):
            bundle["events"][3]["Depth"]["source_range"]["first"]=14
        with self.assertRaises(ValueError):
            inspect("spot",mutate)

    def test_equal_timestamps(self):
        def mutate(bundle):
            for event in bundle["events"]:
                event["Depth"]["timestamp"]=at(0)
        r=inspect(mutate=mutate)["observation_support"]
        self.assertEqual(r["recorded_span_ns"],0)
        self.assertEqual(r["bridged_observation_span_ns"],0)
        self.assertIsNone(r["bridged_share_of_recorded_span"])
        self.assertEqual(sum(g["zero_count"] for g in r["adjacent_intervals"].values()),8)
        self.assertEqual(availability.intervals(r["segments"]),[])

    def test_no_extrapolation(self):
        def mutate(bundle):
            for event,n in zip(bundle["events"],[0,10,20,30,40,50,60,70,999]):
                event["Depth"]["timestamp"]=at(n)
        r=inspect(mutate=mutate)["observation_support"]
        self.assertEqual(r["recorded_span_ns"],999)
        self.assertEqual(r["bridged_observation_span_ns"],10)
        self.assertEqual(r["adjacent_intervals"]["last_increment_to_invalidation"]["sum_ns"],939)
        self.assertEqual(r["adjacent_intervals"]["snapshot_to_first_increment"]["sum_ns"],20)

    def test_reconciliation_and_budget(self):
        rows,selection,bundle=populated()
        result=book.inspect(bundle,serialize(rows),selection)["book"]
        for key in ("snapshots","increments","invalidations"):
            wrong=deepcopy(result)
            wrong[key]+=1
            with self.assertRaises(ValueError):
                availability.inspect_support(bundle["events"],selection,wrong)
        wrong=deepcopy(result)
        wrong["segments"][0]["recorded_observation_span_ns"]+=1
        with self.assertRaises(ValueError):
            availability.inspect_support(bundle["events"],selection,wrong)
        with patch.object(book,"MAX_EVENTS",8),self.assertRaises(ValueError):
            availability.inspect_support(bundle["events"],selection,result)


class PairTests(unittest.TestCase):
    def setUp(self):
        self.builder=fixtures.PairedTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)
        self.builder.build(populate)

    def verify(self):
        return availability.verify(self.builder.root,self.builder.selected)

    def test_exact_pair_and_claim_ceiling(self):
        r=self.verify()
        self.assertEqual(r,self.verify())
        p=r["recorded_pair_support"]
        self.assertEqual(p["recorded_span_intersection_ns"],8)
        self.assertEqual(p["bridged_span_intersection_ns"],1)
        self.assertEqual(p["bridged_span_union_ns"],1)
        self.assertEqual(p["bridged_intersection_share_of_union"],rational(1))
        self.assertEqual(p["bridged_intersection_share_of_recorded_span_intersection"],rational(1,8))
        for k in ("cross_market_clock_synchronization_verified","simultaneous_market_availability_verified"):
            self.assertIs(p[k],False)
        for k in ("continuous_market_coverage_verified","independently_attested",
                  "historical_exchange_grid_attested","original_exchange_frames_verified",
                  "execution_replay_equivalence_verified","replay_executed","deployment_authorized"):
            self.assertIs(r[k],False)

    def test_disjoint_recorded_windows(self):
        def mutate(market,rows,selection,bundle):
            populate(market,rows,selection,bundle)
            if market=="usd_m_perpetual":
                for i,event in enumerate(bundle["events"]):
                    event["Depth"]["timestamp"]=at(100+i)
                update_segments(bundle,selection)
        self.builder.build(mutate)
        p=self.verify()["recorded_pair_support"]
        self.assertEqual(p["recorded_span_intersection_ns"],0)
        self.assertEqual(p["bridged_span_intersection_ns"],0)
        self.assertEqual(p["bridged_span_union_ns"],2)
        self.assertIsNone(p["bridged_intersection_share_of_recorded_span_intersection"])

    def test_changed_selected_artifact_refused(self):
        path=self.builder.root/"spot"/"qualified.json"
        path.write_bytes(path.read_bytes()+b" ")
        with self.assertRaises(ValueError):
            self.verify()

    def test_wrong_selected_digest_refused(self):
        with self.assertRaises(ValueError):
            availability.verify(self.builder.root,"0"*64)


if __name__=="__main__":
    unittest.main()
