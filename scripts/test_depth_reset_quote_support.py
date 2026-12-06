"""Independent exact endpoint/timing oracle across paired reset gaps."""
from copy import deepcopy
from fractions import Fraction as F
from itertools import product
import unittest
from unittest.mock import patch

import depth_reset_quote_support as support
import depth_quote_gap_support as gaps
import depth_quote_quantity_gap_support as quantity
import depth_quote_imbalance_gap_support as imbalance
import depth_relative_spread_support as relative
import review_depth_availability as availability
import review_depth_reset_support as reset
import review_depth_book as book
import test_review_depth_journal as fixtures
from test_review_depth_reset_support import diagnose, validated
from test_qualify_paired_depth import instrument
from test_review_depth_book import populated, row
from test_review_depth_payload import seal
from test_depth_quote_transitions import top
from test_depth_quote_gap_support import movements, metric, oracle_bucket
from test_depth_relative_spread_support import moments, ratio, band, direction
from test_depth_quote_imbalance_gap_support import name as imbalance_band, direction as im_direction
from test_depth_quote_quantity_gap_support import classify

FIELD="quote_endpoint_support"
DIRS=support.DIRS
PARTS=support.PARTS


def old_timing(values):
    a=availability.Gaps()
    for v in values:
        a.add(v)
    return a.report()


def parts(record):
    _,_,a,b,c,d,_=record
    return (b-a,c-b,d-c)


def gap(record):
    return record[5]-record[2]


def recovery(record):
    return record[5]-record[3]


def count_class(record):
    return "one" if record[-1]==1 else "multiple"


def ratio_direction(a,b):
    return direction(ratio(a),ratio(b))


def oracle_group(rows):
    time=[parts(r) for r in rows]
    quotes=[r[:2] for r in rows]
    classes=[tuple(classify(a[s],b[s]) for s in support.SIDES) for a,b in quotes]
    dirs=[(ratio_direction(a,b),im_direction(a,b)) for a,b in quotes]
    bands={}
    for key,keys,fn,axis in (
        ("relative_spread",relative.BOUNDS,band,0),
        ("imbalance",imbalance.BANDS,imbalance_band,1)):
        vals=[(fn(a),fn(b),d[axis]) for (a,b),d in zip(quotes,dirs)]
        bands[key]={str(a):{str(b):{d:vals.count((a,b,d)) for d in DIRS}
                            for b in keys} for a in keys}
    return {"paired_resets":len(rows),
            "endpoint_gap_ns":moments([gap(r) for r in rows]),
            "first_invalidation_to_snapshot_ns":moments([recovery(r) for r in rows]),
            "duration_components":{p:moments([t[i] for t in time]) for i,p in enumerate(PARTS)},
            "component_product_sums_ns2":{PARTS[i]+"__"+PARTS[j]:sum(t[i]*t[j] for t in time)
                                          for i,j in ((0,1),(0,2),(1,2))},
            "recorded_invalidations":sum(r[-1] for r in rows),
            "minimum_invalidations_per_pair":min((r[-1] for r in rows),default=None),
            "maximum_invalidations_per_pair":max((r[-1] for r in rows),default=None),
            "price_endpoint_differences":{k:movements([metric(b,k)-metric(a,k) for a,b in quotes])
                                         for k in support.quotes.METRICS},
            "bid_ask_top_class_pairs":{a:{b:classes.count((a,b)) for b in quantity.CLASSES}
                                        for a in quantity.CLASSES},
            "relative_spread_imbalance_direction_pairs":{a:{b:dirs.count((a,b)) for b in DIRS}
                                                         for a in DIRS},
            "band_transitions":bands}


def oracle(rows):
    cells=[]
    for cls,bound in product(support.COUNT_CLASSES,gaps.BOUNDS):
        sub=[r for r in rows if count_class(r)==cls and oracle_bucket(gap(r))==bound]
        if sub:
            cells.append({"invalidation_count_class":cls,"gap_bucket_lower_bound_ns":bound,
                          **oracle_group(sub)})
    return {"gap_bucket_lower_bounds_ns":list(gaps.BOUNDS),
            "invalidation_count_classes":list(support.COUNT_CLASSES),
            "all_paired_resets":oracle_group(rows),"observed_joint_cells":cells,
            "unlisted_joint_cells_are_empty":True,**dict.fromkeys(support.CLAIMS,False)}


def build(rows):
    state=support.Support()
    for r in rows:
        state.add(*r)
    refs=(len(rows),sum(r[-1] for r in rows),old_timing([gap(r) for r in rows]),
          old_timing([recovery(r) for r in rows]))
    return state,refs


def result(rows):
    state,refs=build(rows)
    return state.report(*refs)


def sample(a=(100,102,2,3),b=(101,104,3,2),x=1,y=0,z=2,n=1):
    return (top(*a),top(*b),100,100+x,100+x+y,100+x+y+z,n)


class SupportTests(unittest.TestCase):
    def test_empty_has_no_observed_cells_or_invented_extrema(self):
        self.assertEqual(result([]),oracle([]))

    def test_single_and_multiple_invalidations_with_exact_parts(self):
        rows=[sample(),sample(x=5,y=7,z=11,n=3)]
        v=result(rows)
        self.assertEqual(v,oracle(rows))
        self.assertEqual(v["all_paired_resets"]["recorded_invalidations"],4)
        self.assertEqual(v["all_paired_resets"]["endpoint_gap_ns"],moments([3,23]))

    def test_every_bucket_and_both_count_classes(self):
        rows=[sample(x=g,y=0,z=0,n=n) for n,g in product((1,2),gaps.BOUNDS)]
        v=result(rows)
        self.assertEqual(v,oracle(rows))
        self.assertEqual(len(v["observed_joint_cells"]),2*len(gaps.BOUNDS))

    def test_all_zero_gap_multiple_invalidations_distinct_from_empty(self):
        r=sample(x=0,y=0,z=0,n=5)
        v=result([r])["all_paired_resets"]
        self.assertEqual(v["endpoint_gap_ns"],moments([0]))
        self.assertEqual(v["recorded_invalidations"],5)

    def test_all_nine_ratio_direction_pairs(self):
        a=(100,102,2,2)
        rows=[sample(a,b) for b in [(100,p,q,2) for p,q in product((101,102,103),(1,2,3))]]
        v=result(rows)
        self.assertEqual(v,oracle(rows))
        self.assertEqual(v["all_paired_resets"]["relative_spread_imbalance_direction_pairs"],
                         {d:dict.fromkeys(DIRS,1) for d in DIRS})

    def test_same_price_quantity_changes_are_not_price_movement(self):
        r=sample((100,102,1,2),(100,102,3,1))
        v=result([r])["all_paired_resets"]
        self.assertEqual(v["price_endpoint_differences"]["bid_price"],movements([F(0)]))
        self.assertEqual(v["relative_spread_imbalance_direction_pairs"]["equal"]["up"],1)

    def test_exact_fraction_scale_and_ratio_band_thresholds(self):
        rows=[sample((F(100),F(100001,1000),1,3),(F(200),F(200002,1000),2,6)),
              sample((F(1,10**28),F(2,10**28),3,1),(F(2,10**28),F(3,10**28),1,3))]
        self.assertEqual(result(rows),oracle(rows))

    def test_exact_large_integer_moments(self):
        r=sample(x=gaps.MAX_GAP//3,y=gaps.MAX_GAP//3,z=gaps.MAX_GAP//3,n=2)
        self.assertEqual(result([r]),oracle([r]))

    def test_order_independent_aggregates(self):
        rows=[sample(),sample(x=0,y=2,z=0,n=3)]
        self.assertEqual(result(rows),result(rows[::-1]))

    def test_invalid_inputs_do_not_leave_empty_cell(self):
        for r in (sample(n=0),sample(n=True),sample(y=1,n=1),sample(x=-1),
                  sample(a=(102,100,2,3)),sample(a=(100,102,0,3))):
            s=support.Support()
            with self.subTest(r=r),self.assertRaises(ValueError):
                s.add(*r)
            self.assertEqual(s.groups,{})

    def test_independent_duration_and_count_marginals_refused(self):
        s,refs=build([sample()])
        for i in range(4):
            r=deepcopy(list(refs))
            if i<2:r[i]+=1
            else:r[i]["sum_ns"]+=1
            with self.subTest(i=i),self.assertRaises(ValueError):
                s.report(*r)

    def test_corrupt_duration_products_refused(self):
        s,refs=build([sample(x=1,y=2,z=3,n=2)])
        g=next(iter(s.groups.values()))
        g.timing.cross[0,1]+=1
        with self.assertRaisesRegex(ValueError,"duration partition"):
            s.report(*refs)

    def test_corrupt_band_direction_refused(self):
        r=sample((100,102,2,3),(100,104,2,3))
        s,refs=build([r])
        g=next(iter(s.groups.values()))
        a,b=(relative.band(q) for q in r[:2])
        # Force a direction inconsistent with its independent ratio marginal.
        g.relative_bands[a,b,"up"]-=1
        g.relative_bands[a,b,"down"]+=1
        with self.assertRaises(ValueError):
            s.report(*refs)

    def test_corrupt_top_class_direction_refused(self):
        s,refs=build([sample()])
        g=next(iter(s.groups.values()))
        a,b=next(iter(g.classes))
        g.classes[a,b]-=1
        g.classes["unchanged",b]+=1
        with self.assertRaisesRegex(ValueError,"top-class projection"):
            s.report(*refs)


class IntegrationTests(unittest.TestCase):
    def test_both_markets_reconcile_exact_terminal_to_snapshot_pair(self):
        r=(top(F(201,2),102,6,4),top(90,110,1,2),3,4,5,6,2)
        for market in ("spot","usd_m_perpetual"):
            _,selection,bundle=populated(market)
            self.assertEqual(diagnose(bundle["events"],selection)[FIELD],oracle([r]))

    def test_leading_and_trailing_only_no_paired_quote(self):
        _,selection,bundle=populated()
        self.assertEqual(diagnose(bundle["events"][:4],selection)[FIELD],oracle([]))

    def test_equal_timestamps_preserve_multiple_invalidation_denominator(self):
        _,selection,bundle=populated()
        for e in bundle["events"]:
            e["Depth"]["timestamp"]=fixtures.at(0)
        v=diagnose(bundle["events"],selection)[FIELD]
        self.assertEqual(v["all_paired_resets"]["endpoint_gap_ns"],moments([0]))
        self.assertEqual(v["all_paired_resets"]["recorded_invalidations"],2)

    def test_reset_pairs_not_added_to_within_segment_quote_transitions(self):
        _,selection,bundle=populated()
        r=validated(bundle["events"],selection,instrument("spot"))
        total=diagnose(bundle["events"],selection)[FIELD]["all_paired_resets"]
        self.assertEqual(total["paired_resets"],1)
        self.assertEqual(r["book"]["relative_spread_support"]["all_within_segment"]["transitions"],3)

    def test_independent_terminal_top_tampering_refused(self):
        _,selection,bundle=populated()
        selected=instrument("spot")
        r=validated(bundle["events"],selection,selected)
        r["book"]["segments"][0]["last_top"]["bids"]["price"]["numerator"]="1"
        with self.assertRaisesRegex(ValueError,"terminal endpoint"):
            reset.diagnostics(bundle["events"],selection,selected,r)

    def test_independent_invalidation_inventory_refused(self):
        _,selection,bundle=populated()
        selected=instrument("spot")
        r=validated(bundle["events"],selection,selected)
        r["book"]["invalidations"]+=1
        with self.assertRaisesRegex(ValueError,"invalidation accounting"):
            reset.diagnostics(bundle["events"],selection,selected,r)

    def test_independent_segment_ordinal_refused(self):
        _,selection,bundle=populated()
        selected=instrument("spot")
        r=validated(bundle["events"],selection,selected)
        r["book"]["segments"][0]["end_index_exclusive"]+=1
        with self.assertRaisesRegex(ValueError,"segment ordinal"):
            reset.diagnostics(bundle["events"],selection,selected,r)

    def test_selected_pair_claim_ceiling(self):
        f=fixtures.PairedTests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        f.build(seal)
        result=reset.verify(f.root,f.selected)
        for market in result["markets"]:
            v=market["reset_support"][FIELD]
            self.assertTrue(all(v[k] is False for k in support.CLAIMS))
        self.assertFalse(result["deployment_authorized"])

    def test_source_not_mutated_by_reviewer(self):
        _,selection,bundle=populated()
        original=deepcopy(bundle)
        diagnose(bundle["events"],selection)
        self.assertEqual(bundle,original)


if __name__=="__main__":
    unittest.main()
