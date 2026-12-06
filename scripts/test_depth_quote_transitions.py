"""Exact quote transition accounting over retained, synchronized segments."""
from copy import deepcopy
from fractions import Fraction as F
import itertools
import json
import unittest
from unittest.mock import patch

import depth_quote_transitions as q
import review_depth_book as book
import review_depth_inventory as inventory
import test_review_depth_journal as fixtures
from test_review_depth_book import populated, row, rational
from test_review_depth_payload import seal


def top(bid, ask, bq=1, aq=1):
    return {"bids": (F(bid), F(bq)), "asks": (F(ask), F(aq))}


def segment(*values):
    s = q.Segment()
    for value in values:
        s.add(value)
    pc = {side:sum(a[side][0] != b[side][0] for a,b in zip(values,values[1:]))
          for side in q.SIDES}
    lc = {side:sum(a[side] != b[side] for a,b in zip(values,values[1:]))
          for side in q.SIDES}
    return s.finish(len(values), pc, lc), pc, lc


def result(*values):
    s, pc, lc = segment(*values)
    return s.report(1,len(values)-1,pc,lc)


def decoded(value):
    return F(int(value["numerator"]), int(value["denominator"]))


class MovementTests(unittest.TestCase):
    def test_exact_signed_conservation_and_absolute_variation(self):
        m = q.Movement()
        values = [F(3,10),F(-1,10),F(0),F(-2,10),F(4,10)]
        for delta in values:
            m.add(delta)
        r = m.report(5,F(2,5))
        self.assertEqual(r["direction_counts"],{"up":2,"down":2,"equal":1})
        self.assertEqual(decoded(r["sum_positive"]),F(7,10))
        self.assertEqual(decoded(r["sum_negative_magnitude"]),F(3,10))
        self.assertEqual(decoded(r["net"]),sum(values))
        self.assertEqual(decoded(r["sum_absolute"]),sum(map(abs,values)))
        self.assertEqual(decoded(r["largest_absolute"]),F(2,5))

    def test_empty_and_zero_movements_distinguished(self):
        m = q.Movement()
        empty = m.report(0,F(0))
        self.assertIsNone(empty["largest_absolute"])
        m.add(F(0))
        self.assertEqual(m.report(1,F(0))["largest_absolute"],rational(0))

    def test_large_and_tiny_values_preserve_exactness(self):
        m = q.Movement()
        values = [F(2**96-1),F(-1,10**28),F(1,10**28)]
        for delta in values:
            m.add(delta)
        r = m.report(3,F(2**96-1))
        self.assertEqual(decoded(r["sum_absolute"]),sum(map(abs,values)))
        self.assertEqual(decoded(r["largest_absolute"]),F(2**96-1))

    def test_non_fraction_inputs_refused(self):
        for v in (True,0,0.1,"1",None):
            with self.subTest(v=v), self.assertRaises(ValueError):
                q.Movement().add(v)

    def test_merge_preserves_counts_and_extrema_without_boundary(self):
        a,b=q.Movement(),q.Movement()
        for delta in (F(-3),F(0)):
            a.add(delta)
        for delta in (F(1),F(2)):
            b.add(delta)
        a.merge(b)
        r=a.report(4,F(0))
        self.assertEqual(r["direction_counts"],{"down":1,"equal":1,"up":2})
        self.assertEqual(decoded(r["sum_absolute"]),6)
        self.assertEqual(decoded(r["largest_absolute"]),3)

    def test_bad_counts_conservation_or_extrema_refused(self):
        for mutate in (
            lambda m:m.counts.update({"extra":0}),
            lambda m:m.counts.update({"up":1}),
            lambda m:setattr(m,"up",F(3)),
            lambda m:setattr(m,"largest",None),
            lambda m:setattr(m,"largest",F(0)),
        ):
            m=q.Movement()
            m.add(F(2))
            mutate(m)
            with self.subTest(mutate=mutate),self.assertRaises(ValueError):
                m.report(1,F(2))


class SegmentTests(unittest.TestCase):
    def test_all_nine_bid_ask_direction_pairs(self):
        for bid_change,ask_change in itertools.product((-1,0,1),repeat=2):
            r=result(top(10,20),top(10+bid_change,20+ask_change))
            pair=r["bid_ask_price_direction_pairs"]
            for a,b in itertools.product(q.DIRECTIONS,repeat=2):
                self.assertEqual(pair[a][b],int(a==q.direction(bid_change) and
                                               b==q.direction(ask_change)))
            self.assertEqual(decoded(r["price_movements"]["spread"]["net"]),
                             ask_change-bid_change)
            self.assertEqual(decoded(r["price_movements"]["doubled_midpoint"]["net"]),
                             ask_change+bid_change)

    def test_same_price_quantity_classes_are_exclusive(self):
        r=result(top(10,20,2,3),top(10,20,3,2),top(10,20,1,2),
                 top(11,21,20,40),top(10,20,20,40))
        for side in q.SIDES:
            c=r["top_change_classes"][side]
            self.assertEqual(c["price_up"],1)
            self.assertEqual(c["price_down"],1)
            self.assertEqual(sum(c.values()),4)
        b=r["same_price_best_quantity_movements"]["bids"]
        a=r["same_price_best_quantity_movements"]["asks"]
        self.assertEqual(b["direction_counts"],{"up":1,"down":1,"equal":0})
        self.assertEqual(a["direction_counts"],{"up":0,"down":1,"equal":1})
        self.assertEqual(decoded(b["sum_positive"]),1)
        self.assertEqual(decoded(b["sum_negative_magnitude"]),2)
        self.assertEqual(decoded(a["sum_absolute"]),1)

    def test_price_change_excludes_quantity_comparison_even_if_equal_size(self):
        r=result(top(10,20,100,100),top(11,19,100,100))
        for side in q.SIDES:
            self.assertIsNone(r["same_price_best_quantity_movements"][side]["largest_absolute"])
            self.assertEqual(sum(r["same_price_best_quantity_movements"][side]
                                 ["direction_counts"].values()),0)

    def test_constant_quote_is_not_missing_observation(self):
        r=result(top(10,20),top(10,20),top(10,20))
        for side in q.SIDES:
            self.assertEqual(r["top_change_classes"][side]["unchanged"],2)
            self.assertEqual(r["same_price_best_quantity_movements"][side]
                             ["largest_absolute"],rational(0))
        for m in r["price_movements"].values():
            self.assertEqual(m["direction_counts"]["equal"],2)

    def test_round_trip_price_retains_variation_not_just_net(self):
        r=result(top(10,20),top(12,22),top(10,20))
        b=r["price_movements"]["bid_price"]
        self.assertEqual(decoded(b["net"]),0)
        self.assertEqual(decoded(b["sum_absolute"]),4)
        self.assertEqual(decoded(r["price_movements"]["spread"]["sum_absolute"]),0)
        self.assertEqual(decoded(r["price_movements"]["doubled_midpoint"]["sum_absolute"]),8)

    def test_fractional_midpoint_is_not_rounded(self):
        r=result(top(F(1,10),F(3,10)),top(F(2,10),F(3,10)))
        self.assertEqual(decoded(r["price_movements"]["doubled_midpoint"]["net"]),F(1,10))
        self.assertEqual(decoded(r["price_movements"]["spread"]["net"]),F(-1,10))

    def test_malformed_endpoints_refuse(self):
        for bad in ({},top(0,20),top(10,10),top(11,10),top(10,20,0,1),
                    {"bids":(1,2),"asks":(3,4)},
                    {"bids":(F(1),),"asks":(F(3),F(4))}):
            with self.subTest(bad=bad),self.assertRaises(ValueError):
                q.Segment().add(bad)

    def test_unbridged_and_double_closed_segment_refuse(self):
        s=q.Segment()
        s.add(top(10,20))
        with self.assertRaises(ValueError):
            s.finish(1,{}, {})
        s.add(top(10,20))
        counts=dict.fromkeys(q.SIDES,0)
        s.finish(2,counts,counts)
        with self.assertRaises(ValueError):
            s.finish(2,counts,counts)

    def test_segment_does_not_alias_caller_dict(self):
        s=q.Segment()
        original=top(10,20)
        s.add(original)
        original["bids"]=(F(9),F(1))
        s.add(top(11,20))
        t=s.finish(2,{"bids":1,"asks":0},{"bids":1,"asks":0})
        self.assertEqual(t.movements["bid_price"].net,1)

    def test_counts_reconcile_existing_best_price_and_level_changes(self):
        a,b=top(10,20),top(11,20,1,2)
        for pc,lc in (({"bids":0,"asks":0},{"bids":1,"asks":1}),
                      ({"bids":1,"asks":0},{"bids":1,"asks":0})):
            s=q.Segment()
            s.add(a);s.add(b)
            with self.assertRaisesRegex(ValueError,"existing top change"):
                s.finish(2,pc,lc)

    def test_joint_marginals_and_derived_net_refuse_tamper(self):
        for mutate in (
            lambda t:(t.joint.clear(),t.joint.update({("equal","up"):1})),
            lambda t:t.endpoint_net.update(spread=F(0)),
            lambda t:t.top["bids"].update({"unchanged":1}),
            lambda t:t.quantity_net.update(asks=F(9)),
        ):
            t,pc,lc=segment(top(10,20),top(11,20,1,2))
            mutate(t)
            with self.subTest(mutate=mutate),self.assertRaises(ValueError):
                t.report(1,1,pc,lc)


class AggregateTests(unittest.TestCase):
    def test_no_transition_across_reset_even_if_endpoint_differs(self):
        a,ap,al=segment(top(10,20),top(11,21))
        b,bp,bl=segment(top(100,200),top(99,199))
        total=q.Totals()
        total.merge(a);total.merge(b)
        pc={s:ap[s]+bp[s] for s in q.SIDES}
        lc={s:al[s]+bl[s] for s in q.SIDES}
        r=total.report(2,2,pc,lc)
        self.assertEqual(decoded(r["price_movements"]["bid_price"]["net"]),0)
        self.assertEqual(decoded(r["price_movements"]["bid_price"]["sum_absolute"]),2)
        self.assertEqual(decoded(r["price_movements"]["doubled_midpoint"]["sum_absolute"]),4)
        self.assertTrue(r["reset_boundaries_excluded"])
        for claim in ("quantity_changes_are_execution_flow","unobserved_price_path_inferred",
                      "cross_market_movements_aggregated"):
            self.assertIs(r[claim],False)

    def test_unclosed_segment_cannot_merge(self):
        t=q.Totals()
        with self.assertRaises(ValueError):
            t.merge(q.Totals())

    def test_count_mismatch_refused(self):
        t,pc,lc=segment(top(10,20),top(10,20))
        for segments,transitions in ((2,1),(1,2),(0,0)):
            with self.assertRaisesRegex(ValueError,"segment inventory"):
                t.report(segments,transitions,pc,lc)


class ReconstructionTests(unittest.TestCase):
    def test_existing_two_market_fixture_exact_movement(self):
        for market in ("spot","usd_m_perpetual"):
            _,selection,bundle=populated(market)
            before=deepcopy(bundle)
            r=book.reconstruct(bundle["events"],selection)["quote_transitions"]
            self.assertEqual(bundle,before)
            self.assertEqual(r["segments"],2)
            self.assertEqual(r["within_segment_transitions"],3)
            self.assertEqual(decoded(r["price_movements"]["bid_price"]["net"]),F(1,2))
            self.assertEqual(decoded(r["price_movements"]["ask_price"]["net"]),0)
            self.assertEqual(decoded(r["price_movements"]["bid_price"]["sum_absolute"]),F(5,2))
            self.assertEqual(decoded(r["price_movements"]["spread"]["sum_absolute"]),F(5,2))
            self.assertEqual(r["top_change_classes"]["bids"]["same_price_quantity_up"],1)
            self.assertEqual(r["top_change_classes"]["asks"]["unchanged"],1)
            self.assertEqual(r["bid_ask_price_direction_pairs"],
                             {"down":{"down":0,"equal":1,"up":0},
                              "equal":{"down":1,"equal":0,"up":0},
                              "up":{"down":0,"equal":0,"up":1}})

    def test_empty_deltas_and_absent_deletions_are_observed_unchanged(self):
        _,selection,bundle=populated()
        events=bundle["events"]
        events[2]["Depth"].update(bids=[row(98,0)],asks=[])
        events[3]["Depth"].update(bids=[],asks=[])
        events[7]["Depth"].update(bids=[],asks=[])
        r=book.reconstruct(events,selection)["quote_transitions"]
        self.assertEqual(r["bid_ask_price_direction_pairs"]["equal"]["equal"],3)
        for side in q.SIDES:
            self.assertEqual(r["top_change_classes"][side]["unchanged"],3)
            self.assertEqual(decoded(r["same_price_best_quantity_movements"][side]["sum_absolute"]),0)

    def test_last_segment_open_and_closed_have_same_transitions(self):
        _,selection,bundle=populated()
        whole=book.reconstruct(bundle["events"],selection)["quote_transitions"]
        partial=book.reconstruct(bundle["events"][:-1],selection)["quote_transitions"]
        self.assertEqual(whole,partial)

    def test_event_budget_enforced_before_quote_result(self):
        _,selection,bundle=populated()
        with patch.object(book,"MAX_EVENTS",1),self.assertRaises(ValueError):
            book.reconstruct(bundle["events"],selection)

    def test_reconciliation_after_segment_tampering_refuses(self):
        _,selection,bundle=populated()
        original=book.Segment.report
        def mutate(s):
            report=original(s)
            report["best_price_changes"]["bids"]+=1
            return report
        with patch.object(book.Segment,"report",mutate),self.assertRaises(ValueError):
            book.reconstruct(bundle["events"],selection)


class SelectedTests(unittest.TestCase):
    def setUp(self):
        self.builder=fixtures.PairedTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)
        self.builder.build(seal)

    def test_pinned_pair_includes_independent_per_market_quote_summaries(self):
        r=inventory.verify(self.builder.root,self.builder.selected)
        self.assertEqual(r,inventory.verify(self.builder.root,self.builder.selected))
        for market in r["markets"]:
            summary=market["book"]["quote_transitions"]
            self.assertTrue(summary["reset_boundaries_excluded"])
            self.assertFalse(summary["cross_market_movements_aggregated"])
            self.assertEqual(summary["within_segment_transitions"],market["book"]["increments"])
        self.assertFalse(r["deployment_authorized"])
        self.assertFalse(r["continuous_market_coverage_verified"])
        self.assertFalse(r["replay_executed"])

    def test_no_partial_report_on_late_selected_byte_change(self):
        original=q.Totals.report
        path=self.builder.root/"spot"/"qualified.json"
        def mutate(t,*args):
            result=original(t,*args)
            if t.segments==2:
                path.write_bytes(path.read_bytes()+b" ")
            return result
        with patch.object(q.Totals,"report",mutate),self.assertRaises(ValueError):
            inventory.verify(self.builder.root,self.builder.selected)


if __name__=="__main__":
    unittest.main()
