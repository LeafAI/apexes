"""Independent rational oracle for fixed-band best-level imbalance observations."""
from copy import deepcopy
from fractions import Fraction as F
from itertools import product
import unittest
from unittest.mock import patch

import depth_quote_imbalance_gap_support as imbalance
import depth_quote_quantity_gap_support as quantity
import depth_quote_gap_support as gaps
import depth_quote_transitions as quotes
import review_depth_book as book
import review_depth_inventory as inventory
import test_review_depth_journal as fixtures
from test_review_depth_book import populated, row
from test_review_depth_payload import seal
from test_depth_quote_transitions import top
from test_depth_quote_gap_support import movements, oracle as price_oracle, oracle_bucket, metric
from test_depth_quote_quantity_gap_support import classify, oracle as quantity_oracle, all_pairs

FIRST,NEXT=gaps.KINDS
BANDS=imbalance.BANDS
DIRECTIONS=quotes.DIRECTIONS
CLASSES=quantity.CLASSES
FIELD="quote_imbalance_gap_support"


def ratio(value):
    b,a=(value[s][1] for s in quotes.SIDES)
    return (b-a)/(b+a)


def name(value):
    r=ratio(value)
    if r<=F(-1,2):
        return "ask_strong"
    if r<=F(-1,4):
        return "ask_moderate"
    if r<0:
        return "ask_light"
    if r==0:
        return "balanced"
    if r<F(1,4):
        return "bid_light"
    if r<F(1,2):
        return "bid_moderate"
    return "bid_strong"


def direction(a,b):
    return "down" if ratio(b)<ratio(a) else "up" if ratio(b)>ratio(a) else "equal"


def count(values,keys):
    return {key:values.count(key) for key in keys}


def group(rows):
    pairs=[(name(a),name(b)) for _,_,a,b in rows]
    dirs=[direction(a,b) for _,_,a,b in rows]
    classes=[tuple(classify(a[s],b[s]) for s in quotes.SIDES) for _,_,a,b in rows]
    return {
        "transitions":len(rows),
        "direction_counts":count(dirs,DIRECTIONS),
        "before_band_counts":count([a for a,b in pairs],BANDS),
        "after_band_counts":count([b for a,b in pairs],BANDS),
        "band_transition_counts":{a:{b:pairs.count((a,b)) for b in BANDS} for a in BANDS},
        "within_band_direction_counts":{a:{d:sum(p==(a,a) and q==d for p,q in zip(pairs,dirs))
                                           for d in DIRECTIONS} for a in BANDS},
        "direction_by_bid_ask_top_class":{a:{b:{d:sum(p==(a,b) and q==d for p,q in zip(classes,dirs))
                                               for d in DIRECTIONS} for b in CLASSES} for a in CLASSES},
        "price_movements_by_imbalance_direction":{
            d:{k:movements([metric(b,k)-metric(a,k) for _,_,a,b in rows if direction(a,b)==d])
               for k in quotes.METRICS} for d in DIRECTIONS},
    }


def windows(series):
    return [(FIRST if i==0 else NEXT,gap,a,b) for tops,gs in series
            for i,(a,b,gap) in enumerate(zip(tops,tops[1:],gs))]


def endpoints(series):
    value=imbalance.Endpoints()
    for tops,gs in series:
        segment=imbalance.Inventory()
        for t in tops:
            segment.add(t)
        value.add(segment,len(tops),tops[-1])
    return value


def expected(series):
    rows=windows(series)
    return {
        "band_order":list(BANDS),
        "absolute_imbalance_strength_thresholds":["1/4","1/2"],
        "strength_thresholds_inclusive":True,
        "gap_bucket_lower_bounds_ns":list(gaps.BOUNDS),
        "observation_inventory":{
            "segments":len(series),"observations":sum(len(t) for t,_ in series),
            "observed_band_counts":count([name(t) for ts,_ in series for t in ts],BANDS),
            "snapshot_band_counts":count([name(t[0]) for t,_ in series],BANDS),
            "terminal_band_counts":count([name(t[-1]) for t,_ in series],BANDS),
        },
        "all_within_segment":group(rows),
        "by_transition_kind":{k:group([r for r in rows if r[0]==k]) for k in gaps.KINDS},
        "by_gap_bucket":{str(b):group([r for r in rows if oracle_bucket(r[1])==b]) for b in gaps.BOUNDS},
        "by_transition_kind_and_gap_bucket":{
            k:{str(b):group([r for r in rows if r[0]==k and oracle_bucket(r[1])==b])
               for b in gaps.BOUNDS} for k in gaps.KINDS},
        "reset_boundaries_excluded":True,
        **dict.fromkeys(imbalance.CLAIMS,False),
    }


def build(series):
    rows=windows(series)
    s=imbalance.Support()
    for r in rows:
        s.add(*r)
    return s,(price_oracle(rows),quantity_oracle(rows),endpoints(series),len(series),len(rows))


def result(series):
    s,args=build(series)
    return s.report(*args)


def quote(b,a,p=10,q=20):
    return top(p,q,b,a)


def representatives():
    return [quote(1,4),quote(3,5),quote(9,10),quote(1,1),
            quote(10,9),quote(5,3),quote(4,1)]


class BandTests(unittest.TestCase):
    def test_exact_symmetric_inclusive_thresholds(self):
        for b,a in ((3,1),(5,3),(1,3),(3,5),(1,1),(9,10),(10,9)):
            t=quote(b,a)
            self.assertEqual(imbalance.top_band(t),name(t))
        self.assertEqual(imbalance.top_band(quote(3,1)),"bid_strong")
        self.assertEqual(imbalance.top_band(quote(5,3)),"bid_moderate")
        self.assertEqual(imbalance.top_band(quote(1,3)),"ask_strong")
        self.assertEqual(imbalance.top_band(quote(3,5)),"ask_moderate")

    def test_fraction_just_inside_and_outside_thresholds(self):
        eps=F(1,10**28)
        for threshold in (F(1,4),F(1,2),F(-1,4),F(-1,2),F(0)):
            for r in (threshold-eps,threshold,threshold+eps):
                t=quote(1+r,1-r)
                self.assertEqual(imbalance.top_band(t),name(t))

    def test_invalid_quantities_and_locked_endpoints_refused(self):
        for a,b in ((F(0),F(1)),(F(-1),F(1)),(1,F(1)),(True,F(1)),(F(1),None)):
            with self.subTest(a=a,b=b),self.assertRaises(ValueError):
                imbalance.band(a,b)
        with self.assertRaises(ValueError):
            imbalance.top_band(top(2,2))

    def test_order_comparison_scale_invariant_without_ratio_rounding(self):
        a,b=quote(F(1,10**28),2**95),quote(F(2,10**28),2**95)
        self.assertEqual(imbalance.shift(a,b),"up")
        self.assertEqual(imbalance.shift(b,a),"down")
        self.assertEqual(imbalance.shift(quote(1,3),quote(10**25,3*10**25)),"equal")
        self.assertEqual(imbalance.shift(quote(1,3),quote(2,3)),"up")


class SupportTests(unittest.TestCase):
    def test_all_49_band_pairs(self):
        series=[([a,b],[1]) for a,b in product(representatives(),repeat=2)]
        actual=result(series)
        self.assertEqual(actual,expected(series))
        self.assertEqual(actual["all_within_segment"]["band_transition_counts"],
                         {a:dict.fromkeys(BANDS,1) for a in BANDS})

    def test_within_band_changes_not_equated_with_unchanged_ratio(self):
        series=[([quote(1,4),quote(1,5),quote(1,4),quote(2,8)],[0,1,2])]
        actual=result(series)
        self.assertEqual(actual,expected(series))
        self.assertEqual(actual["all_within_segment"]["within_band_direction_counts"]["ask_strong"],
                         dict.fromkeys(DIRECTIONS,1))

    def test_all_top_class_pairs_and_independent_price_movements(self):
        series=[([a,b],[g]) for _,g,a,b in all_pairs()]
        self.assertEqual(result(series),expected(series))

    def test_same_price_quantity_moves_in_same_direction_can_shift_either_way(self):
        series=[([quote(1,1),quote(2,3),quote(6,4),quote(9,6)],[1,2,3])]
        group=result(series)["all_within_segment"]
        self.assertEqual(group["direction_by_bid_ask_top_class"]["same_price_quantity_up"]
                         ["same_price_quantity_up"],dict.fromkeys(DIRECTIONS,1))

    def test_price_change_with_same_quantity_ratio(self):
        series=[([quote(1,2,10,20),quote(2,4,11,22)],[1])]
        group=result(series)["all_within_segment"]
        self.assertEqual(group["direction_counts"],{"down":0,"equal":1,"up":0})
        self.assertEqual(group["price_movements_by_imbalance_direction"]["equal"]["spread"],
                         movements([F(1)]))

    def test_empty_inventory_has_no_movement_extrema(self):
        self.assertEqual(result([]),expected([]))

    def test_every_gap_bucket_and_both_transition_kinds(self):
        series=[([quote(1,3),quote(3,1),quote(2,1)],[b,max(0,b-1)]) for b in gaps.BOUNDS]
        self.assertEqual(result(series),expected(series))

    def test_exact_large_values_do_not_accumulate_ratio_denominators(self):
        series=[([quote(i,2**95-i) for i in range(1,30)],[1]*28)]
        self.assertEqual(result(series),expected(series))
        self.assertEqual(result(series)["all_within_segment"]["direction_counts"]["up"],28)

    def test_no_transition_crosses_reset_and_observation_marginals(self):
        series=[([quote(1,4),quote(1,1)],[1]),([quote(4,1),quote(4,1)],[0])]
        actual=result(series)
        self.assertEqual(actual,expected(series))
        self.assertEqual(actual["all_within_segment"]["band_transition_counts"]["balanced"]["bid_strong"],0)
        self.assertEqual(actual["observation_inventory"]["observations"],4)

    def test_invalid_gap_kind_or_endpoint_nonmutating(self):
        s,args=build([])
        for k,g,t in (("reset",0,quote(1,2)),(FIRST,-1,quote(1,2)),
                      (NEXT,True,quote(1,2)),(FIRST,1,top(10,10))):
            with self.subTest(k=k,g=g),self.assertRaises(ValueError):
                s.add(k,g,quote(1,1),t)
            self.assertEqual(s.report(*args),expected([]))


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.series=[([quote(1,1),quote(3,1),quote(1,3,11,22)],[1,2])]

    def test_independent_top_class_pair_mismatch_refused(self):
        s,args=build(self.series)
        args[1]["by_transition_kind_and_gap_bucket"][FIRST]["1"]["bid_ask_top_class_pairs"]["unchanged"]["unchanged"]+=1
        with self.assertRaisesRegex(ValueError,"top-class projection"):
            s.report(*args)

    def test_independent_price_moments_mismatch_refused(self):
        s,args=build(self.series)
        args[0]["all_within_segment"]["price_movements"]["spread"]["net"]={"numerator":"900","denominator":"1"}
        with self.assertRaisesRegex(ValueError,"price reconciliation"):
            s.report(*args)

    def test_inconsistent_band_movement_refused(self):
        s,args=build(self.series)
        g=s.groups[FIRST,1]
        g.bands["balanced","bid_strong","up"]-=1
        g.bands["balanced","bid_strong","down"]+=1
        with self.assertRaisesRegex(ValueError,"band direction"):
            s.report(*args)

    def test_wrong_same_price_ratio_direction_refused(self):
        s,args=build(self.series)
        g=s.groups[FIRST,1]
        g.top_classes["same_price_quantity_up","unchanged","up"]-=1
        g.top_classes["same_price_quantity_up","unchanged","down"]+=1
        with self.assertRaisesRegex(ValueError,"same-price quantity direction"):
            s.report(*args)

    def test_independent_endpoint_inventory_refuses_shifted_start_band(self):
        s,args=build(self.series)
        e=args[2]
        e.first["balanced"]-=1
        e.first["bid_light"]+=1
        with self.assertRaisesRegex(ValueError,"observation marginal"):
            s.report(*args)

    def test_segment_terminal_must_match_independent_top(self):
        e=imbalance.Endpoints()
        a=imbalance.Inventory()
        a.add(quote(1,1));a.add(quote(1,3))
        with self.assertRaisesRegex(ValueError,"segment boundary"):
            e.add(a,2,quote(3,1))
        self.assertEqual(e.segments,0)

    def test_inventory_rejects_missing_repeated_endpoint(self):
        e=imbalance.Endpoints()
        a=imbalance.Inventory()
        a.add(quote(1,1));a.add(quote(1,3))
        a.last="balanced"
        with self.assertRaisesRegex(ValueError,"repeated endpoint"):
            e.add(a,2,quote(1,1))

    def test_order_invariance_of_independent_segments(self):
        series=self.series+[([quote(1,3),quote(1,1)],[0])]
        self.assertEqual(result(series),result(series[::-1]))


class BookTests(unittest.TestCase):
    def test_both_market_fixtures_against_exact_oracle(self):
        series=[([top(100,101,2,3),top(99,101,5,3),top(F(201,2),102,6,4)],[1,1]),
                ([top(90,110,1,2),top(90,109,2,1)],[1])]
        for market in ("spot","usd_m_perpetual"):
            _,selection,bundle=populated(market)
            old=deepcopy(bundle)
            actual=book.reconstruct(bundle["events"],selection)[FIELD]
            self.assertEqual(actual,expected(series))
            self.assertEqual(bundle,old)

    def test_equal_timestamp_and_unchanged_increment(self):
        _,selection,bundle=populated()
        events=bundle["events"]
        events[2]["Depth"]["timestamp"]=events[1]["Depth"]["timestamp"]
        events[2]["Depth"].update(bids=[],asks=[])
        actual=book.reconstruct(events,selection)[FIELD]["by_gap_bucket"]["0"]
        self.assertEqual(actual["direction_counts"],{"down":0,"equal":1,"up":0})

    def test_selected_pair_market_separation_and_pinning(self):
        fixture=fixtures.PairedTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.build(seal)
        value=inventory.verify(fixture.root,fixture.selected)
        self.assertEqual(value,inventory.verify(fixture.root,fixture.selected))
        for market in value["markets"]:
            actual=market["book"][FIELD]
            for claim in imbalance.CLAIMS:
                self.assertIs(actual[claim],False)
            self.assertEqual(actual["observation_inventory"]["observations"],
                             market["book"]["snapshots"]+market["book"]["increments"])
        self.assertFalse(value["deployment_authorized"])

    def test_late_selected_byte_mutation_refused(self):
        fixture=fixtures.PairedTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.build(seal)
        original=imbalance.Support.report
        path=fixture.root/"spot"/"qualified.json"
        def changed(s,*args):
            r=original(s,*args)
            path.write_bytes(path.read_bytes()+b" ")
            return r
        with patch.object(imbalance.Support,"report",changed),self.assertRaises(ValueError):
            inventory.verify(fixture.root,fixture.selected)


if __name__=="__main__":
    unittest.main()
