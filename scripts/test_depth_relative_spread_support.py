"""Independent fractional oracle for relative spread and observed gap support."""
from copy import deepcopy
from fractions import Fraction as F
from itertools import product
import unittest
from unittest.mock import patch

import depth_relative_spread_support as relative
import depth_quote_gap_support as gaps
import depth_quote_transitions as quotes
import review_depth_book as book
import review_depth_inventory as inventory
import test_review_depth_journal as fixtures
from test_review_depth_book import populated
from test_review_depth_payload import seal
from test_depth_quote_transitions import top
from test_depth_quote_gap_support import oracle as price_oracle, oracle_bucket
from test_depth_quote_imbalance_gap_support import expected as imbalance_oracle, windows, direction as im_direction

BOUNDS=relative.BOUNDS
DIRS=quotes.DIRECTIONS
FIRST,NEXT=gaps.KINDS
FIELD="relative_spread_support"


def ratio(t):
    b,a=(t[s][0] for s in quotes.SIDES)
    return 20000*(a-b)/(a+b)


def band(t):
    return max(b for b in BOUNDS if b<=ratio(t))


def direction(a,b):
    return "down" if b<a else "up" if b>a else "equal"


def features(a,b):
    p,q=(a[s][0] for s in quotes.SIDES)
    x,y=(b[s][0] for s in quotes.SIDES)
    return (direction(q-p,y-x),direction(p+q,x+y),im_direction(a,b),
            direction(ratio(a),ratio(b)))


def moments(values):
    return {"count":len(values),"sum_ns":sum(values),"sum_squared_ns2":sum(x*x for x in values),
            "zero_count":values.count(0),"minimum_ns":min(values,default=None),
            "maximum_ns":max(values,default=None)}


def group(rows):
    entries=[(g,band(a),band(b),features(a,b)) for _,g,a,b in rows]
    return {
        "transitions":len(rows),
        "direction_counts":{d:sum(f[-1]==d for _,a,b,f in entries) for d in DIRS},
        "before_band_counts":{str(x):sum(a==x for _,a,b,f in entries) for x in BOUNDS},
        "after_band_counts":{str(x):sum(b==x for _,a,b,f in entries) for x in BOUNDS},
        "band_transition_counts":{str(x):{str(y):sum((a,b)==(x,y) for _,a,b,f in entries)
                                         for y in BOUNDS} for x in BOUNDS},
        "within_band_direction_counts":{str(x):{d:sum((a,b,f[-1])==(x,x,d)
                                                       for _,a,b,f in entries) for d in DIRS}
                                       for x in BOUNDS},
        "direction_by_absolute_spread_midpoint_and_imbalance":{
            a:{m:{i:{r:sum(f==(a,m,i,r) for _,x,y,f in entries) for r in DIRS}
                  for i in DIRS} for m in DIRS} for a in DIRS},
        "observation_gaps":moments([g for g,_,_,_ in entries]),
        "observation_gaps_by_relative_direction":{
            d:moments([g for g,_,_,f in entries if f[-1]==d]) for d in DIRS},
    }


def expected(series):
    rows=windows(series)
    return {"relative_spread_bps_band_lower_bounds":list(BOUNDS),
            "band_lower_bounds_inclusive":True,
            "gap_bucket_lower_bounds_ns":list(gaps.BOUNDS),
            "observation_inventory":{
                "segments":len(series),"observations":sum(len(t) for t,_ in series),
                "observed_band_counts":{str(b):sum(band(t)==b for ts,_ in series for t in ts) for b in BOUNDS},
                "snapshot_band_counts":{str(b):sum(band(ts[0])==b for ts,_ in series) for b in BOUNDS},
                "terminal_band_counts":{str(b):sum(band(ts[-1])==b for ts,_ in series) for b in BOUNDS}},
            "all_within_segment":group(rows),
            "by_transition_kind":{k:group([r for r in rows if r[0]==k]) for k in gaps.KINDS},
            "by_gap_bucket":{str(b):group([r for r in rows if oracle_bucket(r[1])==b]) for b in gaps.BOUNDS},
            "by_transition_kind_and_gap_bucket":{
                k:{str(b):group([r for r in rows if r[0]==k and oracle_bucket(r[1])==b])
                   for b in gaps.BOUNDS} for k in gaps.KINDS},
            "reset_boundaries_excluded":True,**dict.fromkeys(relative.CLAIMS,False)}


def build(series):
    s=relative.Support()
    e=relative.Endpoints()
    for ts,gs in series:
        seg=relative.Inventory()
        for t in ts:
            seg.add(t)
        e.add(seg,len(ts),ts[-1])
    rows=windows(series)
    for row in rows:
        s.add(*row)
    return s,(price_oracle(rows),imbalance_oracle(series),e,len(series),len(rows))


def result(series):
    s,args=build(series)
    return s.report(*args)


def quote(bps,mid=10000,b=1,a=1):
    half=F(bps)*F(mid)/20000
    return top(F(mid)-half,F(mid)+half,b,a)


class BoundaryTests(unittest.TestCase):
    def test_exact_inclusive_basis_point_thresholds(self):
        for x in BOUNDS[1:]:
            eps=F(1,10**28)
            for y in (x-eps,F(x),x+eps):
                self.assertEqual(relative.band(quote(y)),band(quote(y)))
            self.assertEqual(relative.band(quote(x)),x)

    def test_relative_direction_is_scale_invariant(self):
        self.assertEqual(relative.shift(quote(5),quote(5,mid=10**20)),"equal")
        self.assertEqual(relative.shift(quote(5),quote(F(5)+F(1,10**28))),"up")
        self.assertEqual(relative.shift(quote(5),quote(F(5)-F(1,10**28))),"down")

    def test_invalid_locked_crossed_or_nonpositive_quote(self):
        for t in (top(1,1),top(2,1),top(0,2),top(1,2,0,1)):
            with self.subTest(t=t),self.assertRaises(ValueError):
                relative.band(t)

    def test_absolute_spread_and_relative_spread_can_move_oppositely(self):
        a,b=quote(10,mid=100),quote(5,mid=1000)
        self.assertEqual(features(a,b),("up","up","equal","down"))
        self.assertEqual(relative.shift(a,b),"down")

    def test_equal_absolute_spread_does_not_imply_equal_relative(self):
        a,b=top(100,101),top(200,201)
        self.assertEqual(features(a,b),("equal","up","equal","down"))
        self.assertEqual(relative.shift(a,b),"down")

    def test_every_band_pair(self):
        ts=[quote(F(1,2) if x==0 else x) for x in BOUNDS]
        series=[([a,b],[1]) for a,b in product(ts,repeat=2)]
        actual=result(series)
        self.assertEqual(actual,expected(series))
        self.assertEqual(actual["all_within_segment"]["band_transition_counts"],
                         {str(x):{str(y):1 for y in BOUNDS} for x in BOUNDS})


class SupportTests(unittest.TestCase):
    def test_empty_support_distinguishes_zero(self):
        self.assertEqual(result([]),expected([]))
        self.assertIsNone(result([])["all_within_segment"]["observation_gaps"]["minimum_ns"])

    def test_same_band_all_directions(self):
        series=[([quote(2),quote(3),quote(2),quote(2,mid=1000)],[0,1,10])]
        v=result(series)
        self.assertEqual(v,expected(series))
        self.assertEqual(v["all_within_segment"]["within_band_direction_counts"]["1"],dict.fromkeys(DIRS,1))

    def test_all_gap_buckets_and_transition_kinds(self):
        series=[([quote(5),quote(6,mid=1000),quote(2,b=2)],[b,max(0,b-1)]) for b in gaps.BOUNDS]
        self.assertEqual(result(series),expected(series))

    def test_all_joint_directions_against_fractional_oracle(self):
        ts=[quote(r,m,b,a) for r,m,b,a in product((1,10,100),(100,1000),(1,2),(1,2))]
        series=[([ts[i],ts[j]],[i+j]) for i in range(len(ts)) for j in range(len(ts))]
        self.assertEqual(result(series),expected(series))

    def test_exact_large_gap_moments(self):
        series=[([quote(1),quote(5),quote(1)],[gaps.MAX_GAP,0])]
        v=result(series)["all_within_segment"]
        self.assertEqual(v["observation_gaps"],moments([gaps.MAX_GAP,0]))
        self.assertEqual(v["observation_gaps_by_relative_direction"]["up"],moments([gaps.MAX_GAP]))
        self.assertEqual(v["observation_gaps_by_relative_direction"]["down"],moments([0]))

    def test_no_reset_crossing(self):
        series=[([quote(1),quote(2)],[1]),([quote(100),quote(100)],[0])]
        v=result(series)
        self.assertEqual(v,expected(series))
        self.assertEqual(v["all_within_segment"]["band_transition_counts"]["1"]["100"],0)
        self.assertEqual(v["observation_inventory"]["observations"],4)

    def test_order_of_independent_segments_does_not_change_support(self):
        series=[([quote(1),quote(100)],[1]),([quote(100),quote(1)],[0])]
        self.assertEqual(result(series),result(series[::-1]))

    def test_gap_moments_invalid_bounds_rejected(self):
        m=relative.GapMoments()
        for value in (-1,True,F(1),gaps.MAX_GAP+1):
            with self.assertRaises(ValueError):
                m.add(value)
        self.assertEqual(m.report(0),moments([]))

    def test_nonmutating_invalid_input(self):
        s,args=build([])
        for k,g,t in (("reset",0,quote(1)),(FIRST,-1,quote(2)),(NEXT,True,quote(2)),(FIRST,1,top(2,1))):
            with self.subTest(k=k,g=g),self.assertRaises(ValueError):
                s.add(k,g,quote(1),t)
            self.assertEqual(s.report(*args),expected([]))


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.series=[([quote(1),quote(5,b=2),quote(1,mid=1000)],[1,2])]

    def test_independent_conditional_projection_rejects_invented_spread_direction(self):
        s,args=build(self.series)
        ref=args[1]["by_transition_kind_and_gap_bucket"][FIRST]["1"]["price_movements_by_imbalance_direction"]["up"]["spread"]
        ref["direction_counts"]["up"]+=1
        with self.assertRaisesRegex(ValueError,"conditional projection"):
            s.report(*args)

    def test_gap_marginal_rejects_changed_reference(self):
        s,args=build(self.series)
        args[0]["all_within_segment"]["observation_gaps"]["sum_ns"]+=1
        with self.assertRaisesRegex(ValueError,"gap reconciliation"):
            s.report(*args)

    def test_inconsistent_band_direction_refused(self):
        s,args=build(self.series)
        g=s.groups[FIRST,1]
        g.bands[1,5,"up"]-=1
        g.bands[1,5,"down"]+=1
        with self.assertRaisesRegex(ValueError,"band direction"):
            s.report(*args)

    def test_inconsistent_ratio_direction_refused(self):
        s,args=build(self.series)
        g=s.groups[FIRST,1]
        g.joint["up","equal","up","up"]-=1
        g.joint["up","equal","up","down"]+=1
        with self.assertRaisesRegex(ValueError,"ratio direction"):
            s.report(*args)

    def test_independent_endpoint_marginal_refuses_wrong_snapshot(self):
        s,args=build(self.series)
        e=args[2]
        e.first[1]-=1
        e.first[5]+=1
        with self.assertRaisesRegex(ValueError,"observation marginal"):
            s.report(*args)

    def test_segment_terminal_mismatch_rejected(self):
        e=relative.Endpoints()
        seg=relative.Inventory()
        seg.add(quote(1));seg.add(quote(5))
        with self.assertRaisesRegex(ValueError,"endpoint mismatch"):
            e.add(seg,2,quote(10))
        self.assertEqual(e.segments,0)

    def test_missing_repeated_endpoint_rejected(self):
        e=relative.Endpoints()
        seg=relative.Inventory()
        seg.add(quote(1));seg.add(quote(5))
        seg.last=1
        with self.assertRaisesRegex(ValueError,"endpoint mismatch"):
            e.add(seg,2,quote(1))

    def test_gap_square_moments_reconciled_independently(self):
        s,args=build([([quote(1),quote(5),quote(10)],[1,2])])
        g=s.groups[NEXT,1]
        g.gaps["up"].squares+=1
        with self.assertRaises(ValueError):
            s.report(*args)

    def test_reference_bounds_exact(self):
        s,args=build(self.series)
        args[1]["gap_bucket_lower_bounds_ns"]=[0,1]
        with self.assertRaisesRegex(ValueError,"bounds mismatch"):
            s.report(*args)


class BookTests(unittest.TestCase):
    def test_both_market_fixtures_against_oracle(self):
        series=[([top(100,101,2,3),top(99,101,5,3),top(F(201,2),102,6,4)],[1,1]),
                ([top(90,110,1,2),top(90,109,2,1)],[1])]
        for market in ("spot","usd_m_perpetual"):
            _,selection,bundle=populated(market)
            self.assertEqual(book.reconstruct(bundle["events"],selection)[FIELD],expected(series))

    def test_unchanged_increment_at_equal_timestamp(self):
        _,selection,bundle=populated()
        events=bundle["events"]
        events[2]["Depth"]["timestamp"]=events[1]["Depth"]["timestamp"]
        events[2]["Depth"].update(bids=[],asks=[])
        actual=book.reconstruct(events,selection)[FIELD]["by_gap_bucket"]["0"]
        self.assertEqual(actual["direction_counts"],{"down":0,"equal":1,"up":0})
        self.assertEqual(actual["observation_gaps"],moments([0]))

    def test_digest_pinned_inventory_retains_market_separation(self):
        f=fixtures.PairedTests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        f.build(seal)
        result=inventory.verify(f.root,f.selected)
        for market in result["markets"]:
            value=market["book"][FIELD]
            self.assertTrue(value["reset_boundaries_excluded"])
            self.assertTrue(all(value[k] is False for k in relative.CLAIMS))
            self.assertEqual(value["observation_inventory"]["observations"],
                             market["book"]["snapshots"]+market["book"]["increments"])

    def test_late_selected_byte_mutation_refused(self):
        f=fixtures.PairedTests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        f.build(seal)
        original=relative.Support.report
        path=f.root/"spot"/"qualified.json"
        def changed(s,*args):
            result=original(s,*args)
            path.write_bytes(path.read_bytes()+b" ")
            return result
        with patch.object(relative.Support,"report",changed),self.assertRaises(ValueError):
            inventory.verify(f.root,f.selected)


if __name__=="__main__":
    unittest.main()
