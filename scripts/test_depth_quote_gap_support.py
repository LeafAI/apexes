"""Independent exact oracle for quote gap-conditioned retained observations."""
from copy import deepcopy
from fractions import Fraction as F
import itertools
import unittest
from unittest.mock import patch

import depth_quote_gap_support as timing
import depth_quote_transitions as quotes
import review_depth_book as book
import review_depth_inventory as inventory
import test_review_depth_journal as fixtures
from test_review_depth_book import populated, row
from test_review_depth_payload import seal
from test_depth_quote_transitions import top

FIRST, NEXT = timing.KINDS


def wire(n):
    n=F(n)
    return {"numerator":str(n.numerator),"denominator":str(n.denominator)}


def direction(n):
    return "down" if n<0 else "up" if n>0 else "equal"


def metric(top, key):
    b,a=(top[s][0] for s in ("bids","asks"))
    return {"bid_price":b,"ask_price":a,"spread":a-b,"doubled_midpoint":a+b}[key]


def movements(values):
    positive=sum((d for d in values if d>0),F(0))
    negative=-sum((d for d in values if d<0),F(0))
    return {
        "direction_counts":{k:sum(direction(d)==k for d in values) for k in quotes.DIRECTIONS},
        "sum_positive":wire(positive),"sum_negative_magnitude":wire(negative),
        "net":wire(positive-negative),"sum_absolute":wire(positive+negative),
        "largest_absolute":wire(max(map(abs,values))) if values else None,
    }


def oracle_group(rows):
    gaps=[gap for _,gap,_,_ in rows]
    changes={key:[metric(b,key)-metric(a,key) for _,_,a,b in rows] for key in quotes.METRICS}
    pairs=list(zip(map(direction,changes["bid_price"]),map(direction,changes["ask_price"])))
    return {
        "observation_gaps":{"count":len(gaps),"zero_count":gaps.count(0),"sum_ns":sum(gaps),
                            "minimum_ns":min(gaps,default=None),"maximum_ns":max(gaps,default=None)},
        "price_movements":{k:movements(v) for k,v in changes.items()},
        "bid_ask_price_direction_pairs":{a:{b:pairs.count((a,b)) for b in quotes.DIRECTIONS}
                                        for a in quotes.DIRECTIONS},
    }


def oracle_bucket(gap):
    return next(b for b in reversed(timing.BOUNDS) if gap>=b)


def oracle(rows):
    return {
        "all_within_segment":oracle_group(rows),
        "by_transition_kind":{k:oracle_group([r for r in rows if r[0]==k])
                              for k in timing.KINDS},
        "by_gap_bucket":{str(b):oracle_group([r for r in rows if oracle_bucket(r[1])==b])
                         for b in timing.BOUNDS},
        "by_transition_kind_and_gap_bucket":{
            k:{str(b):oracle_group([r for r in rows if r[0]==k and oracle_bucket(r[1])==b])
               for b in timing.BOUNDS} for k in timing.KINDS},
        "gap_bucket_lower_bounds_ns":list(timing.BOUNDS),
        "reset_boundaries_excluded":True,
        "observation_gaps_are_exchange_latency":False,
        "unobserved_price_path_inferred":False,
        "time_weighted_prices_estimated":False,
        "cross_market_movements_aggregated":False,
    }


def support(rows):
    s=timing.Support()
    for r in rows:
        s.add(*r)
    return s


def references(rows):
    count=sum(r[0]==FIRST for r in rows)
    result=oracle_group(rows)
    quote={"segments":count,"within_segment_transitions":len(rows),
           "price_movements":result["price_movements"],
           "bid_ask_price_direction_pairs":result["bid_ask_price_direction_pairs"]}
    return quote,count,len(rows),sum(r[1] for r in rows),max((r[1] for r in rows),default=0)


def result(rows):
    return support(rows).report(*references(rows))


class GroupTests(unittest.TestCase):
    def test_fixed_boundaries_and_preceding_nanoseconds(self):
        for bound in timing.BOUNDS:
            self.assertEqual(timing.bucket(bound),bound)
            if bound:
                self.assertEqual(timing.bucket(bound-1),oracle_bucket(bound-1))
        self.assertEqual(timing.bucket(timing.MAX_GAP),timing.BOUNDS[-1])

    def test_invalid_gap_types(self):
        for value in (-1,True,None,1.5,"1",timing.MAX_GAP+1):
            with self.subTest(value=value),self.assertRaises(ValueError):
                timing.bucket(value)

    def test_empty_and_zero_gap_distinct(self):
        empty=timing.Group().report()
        self.assertEqual(empty,oracle_group([]))
        row=(FIRST,0,top(10,20),top(11,20))
        s=support([row])
        self.assertEqual(s.groups[FIRST,0].report(0),oracle_group([row]))
        self.assertEqual(s.groups[FIRST,1].report(1),empty)

    def test_zero_time_can_have_nonzero_movement(self):
        row=(FIRST,0,top(10,20),top(12,21))
        r=result([row])["by_gap_bucket"]["0"]
        self.assertEqual(r["observation_gaps"]["sum_ns"],0)
        self.assertEqual(r["price_movements"]["bid_price"]["sum_absolute"],wire(2))
        self.assertEqual(r["price_movements"]["spread"]["net"],wire(-1))

    def test_positive_time_can_have_zero_movement(self):
        row=(FIRST,10**9,top(10,20),top(10,20))
        r=result([row])["all_within_segment"]
        self.assertEqual(r["observation_gaps"]["sum_ns"],10**9)
        self.assertEqual(r["price_movements"]["bid_price"]["largest_absolute"],wire(0))

    def test_all_direction_pairs_and_exact_fractions(self):
        rows=[]
        for x,y in itertools.product((-1,0,1),repeat=2):
            rows.append((FIRST,1,top(F(1,10),F(3,10)),
                         top(F(1,10)+F(x,100),F(3,10)+F(y,100))))
        self.assertEqual(result(rows),oracle(rows))
        self.assertEqual(result(rows)["all_within_segment"]["bid_ask_price_direction_pairs"],
                         {a:dict.fromkeys(quotes.DIRECTIONS,1) for a in quotes.DIRECTIONS})

    def test_large_exact_movement_not_float(self):
        n=2**96-4
        rows=[(FIRST,0,top(1,3),top(n,n+2)),
              (NEXT,timing.MAX_GAP,top(n,n+2),top(F(1,10**28),F(2,10**28)))]
        self.assertEqual(result(rows),oracle(rows))

    def test_invalid_endpoint_does_not_mutate_group(self):
        g=timing.Group()
        before=g.report()
        for bad in ({},top(0,2),top(2,2),top(3,2)):
            with self.subTest(bad=bad),self.assertRaises(ValueError):
                g.add(1,top(1,2),bad)
            self.assertEqual(g.report(),before)

    def test_bad_gap_does_not_mutate_group(self):
        g=timing.Group()
        with self.assertRaises(ValueError):
            g.add(-1,top(1,2),top(1,2))
        self.assertEqual(g.report(),oracle_group([]))

    def test_merge_exact_moments_and_extrema(self):
        a,b=timing.Group(),timing.Group()
        rows=[(FIRST,1,top(10,20),top(9,20)),
              (NEXT,0,top(9,20),top(10,20)),
              (FIRST,10**9,top(10,20),top(10,18))]
        for _,gap,old,new in rows[:2]:
            a.add(gap,old,new)
        for _,gap,old,new in rows[2:]:
            b.add(gap,old,new)
        a.merge(b)
        a.merge(timing.Group())
        self.assertEqual(a.report(),oracle_group(rows))
        self.assertEqual(b.report(),oracle_group(rows[2:]))

    def test_invalid_bucket_membership(self):
        g=timing.Group()
        g.add(1,top(10,20),top(11,20))
        with self.assertRaisesRegex(ValueError,"outside selected bucket"):
            g.report(0)

    def test_tampered_count_extrema_and_joint_marginals_refused(self):
        for mutate in (
            lambda g:setattr(g,"count",True),
            lambda g:setattr(g,"zero",1),
            lambda g:setattr(g,"minimum",2),
            lambda g:setattr(g,"total",0),
            lambda g:g.joint.update({("down","down"):1}),
            lambda g:(g.joint.clear(),g.joint.update({("down","equal"):1})),
            lambda g:setattr(g.movements["spread"],"up",F(3)),
        ):
            g=timing.Group()
            g.add(1,top(10,20),top(11,20))
            with self.subTest(mutate=mutate),self.assertRaises(ValueError):
                mutate(g)
                g.report()


class SupportTests(unittest.TestCase):
    def rows(self):
        rows=[]
        for kind in timing.KINDS:
            for i,bound in enumerate(timing.BOUNDS):
                rows.append((kind,bound,top(10,20),top(10+i%3-1,20+(i+1)%3-1)))
        return rows

    def test_complete_partition_matches_oracle(self):
        rows=self.rows()
        self.assertEqual(result(rows),oracle(rows))

    def test_empty_inventory_is_exact(self):
        self.assertEqual(result([]),oracle([]))

    def test_invalid_transition_kind(self):
        s=timing.Support()
        with self.assertRaises(ValueError):
            s.add("invalidation_to_snapshot",1,top(1,2),top(3,4))
        self.assertEqual(s.report(*references([])),oracle([]))

    def test_disjoint_segment_endpoints_never_compared(self):
        rows=[(FIRST,0,top(10,20),top(11,20)),
              (FIRST,1,top(100,200),top(99,200))]
        r=result(rows)["all_within_segment"]
        self.assertEqual(r["price_movements"]["bid_price"]["net"],wire(0))
        self.assertEqual(r["price_movements"]["bid_price"]["sum_absolute"],wire(2))
        self.assertEqual(r["observation_gaps"]["count"],2)

    def test_independent_reference_count_span_and_maximum(self):
        rows=self.rows()
        args=list(references(rows))
        for i in (1,2,3,4):
            bad=args.copy()
            bad[i]+=1
            with self.subTest(index=i),self.assertRaises(ValueError):
                support(rows).report(*bad)

    def test_all_movement_fields_and_pair_cells_reconcile(self):
        rows=self.rows()
        q,*args=references(rows)
        for metric_name in quotes.METRICS:
            for field in ("net","sum_positive","sum_negative_magnitude",
                          "sum_absolute","largest_absolute"):
                bad=deepcopy(q)
                bad["price_movements"][metric_name][field]=wire(1234)
                with self.subTest(metric=metric_name,field=field),self.assertRaisesRegex(
                        ValueError,"movement reconciliation"):
                    support(rows).report(bad,*args)
        bad=deepcopy(q)
        bad["bid_ask_price_direction_pairs"]["up"]["up"]+=1
        with self.assertRaisesRegex(ValueError,"movement reconciliation"):
            support(rows).report(bad,*args)

    def test_swapped_kind_counts_refused(self):
        rows=[(FIRST,1,top(10,20),top(11,20)),
              (NEXT,1,top(11,20),top(12,20)),
              (NEXT,1,top(12,20),top(13,20))]
        s=support(rows)
        s.groups[FIRST,1],s.groups[NEXT,1]=s.groups[NEXT,1],s.groups[FIRST,1]
        with self.assertRaisesRegex(ValueError,"transition kind"):
            s.report(*references(rows))

    def test_swapped_bucket_refused_even_when_total_matches(self):
        rows=[(FIRST,1,top(10,20),top(11,20)),
              (NEXT,10**6,top(11,20),top(12,20))]
        s=support(rows)
        s.groups[FIRST,1],s.groups[FIRST,10**6]=s.groups[FIRST,10**6],s.groups[FIRST,1]
        with self.assertRaisesRegex(ValueError,"outside selected bucket"):
            s.report(*references(rows))


class BookTests(unittest.TestCase):
    def test_two_markets_keep_exact_fixture_transition_classes(self):
        expected=[(FIRST,1,top(100,101,2,3),top(99,101,5,3)),
                  (NEXT,1,top(99,101,5,3),top(F(201,2),102,6,4)),
                  (FIRST,1,top(90,110,1,2),top(90,109,2,1))]
        for market in ("spot","usd_m_perpetual"):
            _,selection,bundle=populated(market)
            original=deepcopy(bundle)
            value=book.reconstruct(bundle["events"],selection)
            self.assertEqual(value["quote_gap_support"],oracle(expected))
            self.assertEqual(bundle,original)

    def test_equal_time_and_reset_gap_are_not_interpolated(self):
        _,selection,bundle=populated()
        events=bundle["events"]
        events[2]["Depth"]["timestamp"]=events[1]["Depth"]["timestamp"]
        value=book.reconstruct(events,selection)["quote_gap_support"]
        self.assertEqual(value["by_gap_bucket"]["0"]["observation_gaps"]["count"],1)
        self.assertEqual(value["by_gap_bucket"]["0"]["price_movements"]["bid_price"]["net"],wire(-1))
        self.assertEqual(value["all_within_segment"]["observation_gaps"]["sum_ns"],3)
        self.assertTrue(value["reset_boundaries_excluded"])

    def test_quantity_only_and_absent_delete_count_as_zero_price_movement(self):
        _,selection,bundle=populated()
        events=bundle["events"]
        events[2]["Depth"].update(bids=[row(100,5),row(98,0)],asks=[])
        events[3]["Depth"].update(bids=[],asks=[])
        events[7]["Depth"].update(bids=[],asks=[])
        r=book.reconstruct(events,selection)["quote_gap_support"]["all_within_segment"]
        self.assertEqual(r["bid_ask_price_direction_pairs"]["equal"]["equal"],3)
        self.assertEqual(r["price_movements"]["spread"]["sum_absolute"],wire(0))

    def test_open_terminal_segment_same_diagnostic_as_closed(self):
        _,selection,bundle=populated()
        full=book.reconstruct(bundle["events"],selection)
        partial=book.reconstruct(bundle["events"][:-1],selection)
        self.assertEqual(full["quote_gap_support"],partial["quote_gap_support"])

    def test_independently_retained_segment_span_tampering_refused(self):
        _,selection,bundle=populated()
        original=book.Segment.report
        def altered(s):
            value=original(s)
            value["recorded_observation_span_ns"]+=1
            return value
        with patch.object(book.Segment,"report",altered),self.assertRaisesRegex(ValueError,"span"):
            book.reconstruct(bundle["events"],selection)


class SelectedTests(unittest.TestCase):
    def setUp(self):
        self.builder=fixtures.PairedTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)
        self.builder.build(seal)

    def test_selected_pair_reproducible_and_no_cross_market_aggregation(self):
        r=inventory.verify(self.builder.root,self.builder.selected)
        self.assertEqual(r,inventory.verify(self.builder.root,self.builder.selected))
        for market in r["markets"]:
            b=market["book"]
            diagnostic=b["quote_gap_support"]
            self.assertEqual(diagnostic["all_within_segment"]["price_movements"],
                             b["quote_transitions"]["price_movements"])
            self.assertFalse(diagnostic["cross_market_movements_aggregated"])
            self.assertFalse(diagnostic["time_weighted_prices_estimated"])
        self.assertFalse(r["deployment_authorized"])
        self.assertFalse(r["continuous_market_coverage_verified"])

    def test_late_selected_mutation_refused(self):
        original=timing.Support.report
        path=self.builder.root/"spot"/"qualified.json"
        def altered(s,*args):
            r=original(s,*args)
            path.write_bytes(path.read_bytes()+b" ")
            return r
        with patch.object(timing.Support,"report",altered),self.assertRaises(ValueError):
            inventory.verify(self.builder.root,self.builder.selected)


if __name__=="__main__":
    unittest.main()
