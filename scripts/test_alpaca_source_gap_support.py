"""Independent exact oracle for same-symbol source timestamp displacement."""
from collections import defaultdict
from copy import deepcopy
from itertools import product
import json
import unittest
from unittest.mock import patch

import alpaca_campaign_cadence as cadence
import alpaca_source_gap_support as source
import review_alpaca_observation as obs
import test_alpaca_cadence_adjacency as adjacency
import test_alpaca_campaign_cadence as receipts
import test_review_alpaca_collection_campaign as selected
import test_review_alpaca_observation as reports

A,B = source.SYMBOLS
DIRECT,INTERLEAVED = source.INTERLEAVING
FIELD = "source_timestamp_displacements"


def magnitude(values):
    return {
        "count":len(values),"sum_ns":sum(values),"sum_squared_ns2":sum(v*v for v in values),
        "minimum_ns":min(values,default=None),"maximum_ns":max(values,default=None),
        "counts_by_inclusive_lower_bound_ns":{
            str(b):sum(b==max(x for x in source.BOUNDS if x<=v) for v in values)
            for b in source.BOUNDS},
    }


def expected(windows):
    result = {}
    for symbol in source.SYMBOLS:
        cells = defaultdict(list)
        all_values = defaultdict(list)
        count = 0
        net = 0
        for rows in windows:
            same = [(i,t,s) for i,(sym,t,s) in enumerate(rows) if sym==symbol]
            count += len(same)
            if same:
                net += same[-1][2]-same[0][2]
            for (i,t,s),(j,u,v) in zip(same,same[1:]):
                kind = DIRECT if j==i+1 else INTERLEAVED
                delta = v-s
                direction = "regressed" if delta<0 else "advanced" if delta>0 else "equal"
                b = max(x for x in source.BOUNDS if x<=u-t)
                cells[kind,direction,b].append(abs(delta))
                all_values[direction].append(abs(delta))
        result[symbol] = {
            "recorded_rows_including_repeats":count,
            "same_symbol_pairs":sum(map(len,all_values.values())),
            "signed_source_displacement_sum_ns":net,
            "absolute_source_displacement_sum_ns":sum(sum(v) for v in all_values.values()),
            "by_source_direction":{d:magnitude(all_values[d]) for d in source.DIRECTIONS},
            "by_interleaving_and_source_direction":{
                k:{d:{"all_source_magnitudes":magnitude([
                    v for b in source.BOUNDS for v in cells[k,d,b]]),
                    "by_observer_gap_bucket_ns":{str(b):magnitude(cells[k,d,b]) for b in source.BOUNDS}}
                    for d in source.DIRECTIONS} for k in source.INTERLEAVING},
        }
    return result


def scopes(rows):
    result = {}
    for symbol in source.SYMBOLS:
        stamps = [s for sym,_,s in rows if sym==symbol]
        result[symbol] = {"count":len(stamps),
                          "first_source_unix_ns":stamps[0] if stamps else None,
                          "last_source_unix_ns":stamps[-1] if stamps else None}
    return result


def independent(rows):
    whole,by_symbol,pairs = adjacency.independent(rows)
    joint = adjacency.build(rows).report(whole.report(),{s:w.report() for s,w in by_symbol.items()},pairs)
    return whole.report(),{s:w.report() for s,w in by_symbol.items()},joint,scopes(rows)


def build(rows):
    e=source.Epoch()
    for row in rows:
        e.add(*row)
    return e


def inspect(rows):
    return build(rows).report(*independent(rows))


def aggregate(windows):
    whole, by_symbol = [], {s:[] for s in source.SYMBOLS}
    counts = {a:dict.fromkeys(source.SYMBOLS,0) for a in source.SYMBOLS}
    combined = cadence.Adjacency()
    epochs = []
    for rows in windows:
        w,ss,pairs = adjacency.independent(rows)
        whole.append(w)
        combined.merge(adjacency.build(rows))
        epochs.append((build(rows),scopes(rows)))
        for s in source.SYMBOLS:
            by_symbol[s].append(ss[s])
            for t in source.SYMBOLS:
                counts[s][t] += pairs[s][t]
    w = cadence.aggregate(whole)
    ss = {s:cadence.aggregate(v) for s,v in by_symbol.items()}
    return source.aggregate(epochs,w,ss,combined.report(w,ss,counts))


class MagnitudeTests(unittest.TestCase):
    def test_empty_and_real_zero_distinct(self):
        m=source.Magnitudes()
        self.assertEqual(m.report(0,"equal"),magnitude([]))
        m.add(0)
        self.assertEqual(m.report(1,"equal"),magnitude([0]))
        with self.assertRaises(ValueError):
            m.report(1,"advanced")

    def test_every_source_bucket_boundary_and_large_integer(self):
        values=[1,source.MAX_SOURCE]
        for b in source.BOUNDS[1:]:
            values.append(b)
            if b>1:
                values.append(b-1)
        m=source.Magnitudes()
        for v in values:
            m.add(v)
        self.assertEqual(m.report(len(values),"advanced"),magnitude(values))

    def test_invalid_values_refused_nonmutating(self):
        m=source.Magnitudes()
        for bad in (-1,True,0.5,None,source.MAX_SOURCE+1):
            with self.subTest(bad=bad),self.assertRaises(ValueError):
                m.add(bad)
            self.assertEqual(m.report(0,"equal"),magnitude([]))

    def test_merge_exact_and_source_unchanged(self):
        m,n=source.Magnitudes(),source.Magnitudes()
        for v in (1,10):
            m.add(v)
        for v in (5,source.MAX_SOURCE):
            n.add(v)
        m.merge(n)
        m.merge(source.Magnitudes())
        self.assertEqual(m.report(4,"regressed"),magnitude([1,10,5,source.MAX_SOURCE]))
        self.assertEqual(n.report(2,"regressed"),magnitude([5,source.MAX_SOURCE]))

    def test_tampered_moments_and_buckets_refused(self):
        for mutation in (
            lambda m:setattr(m,"count",True),
            lambda m:setattr(m,"total",0),
            lambda m:setattr(m,"squared",0),
            lambda m:setattr(m,"minimum",False),
            lambda m:setattr(m,"maximum",1),
            lambda m:m.buckets.update({-1:0}),
            lambda m:m.buckets.update({1:1}),
        ):
            m=source.Magnitudes()
            m.add(5)
            mutation(m)
            with self.subTest(mutation=mutation),self.assertRaises(ValueError):
                m.report(1,"advanced")


class EpochTests(unittest.TestCase):
    def test_empty_and_single_rows_never_invent_pair(self):
        for rows in ([],[(A,0,100)],[(B,0,200)]):
            self.assertEqual(inspect(rows),expected([rows]))

    def test_same_symbol_signed_and_absolute_displacement(self):
        rows=[(A,0,100),(A,1,90),(A,2,110),(A,2,110)]
        value=inspect(rows)[A]
        self.assertEqual(value["signed_source_displacement_sum_ns"],10)
        self.assertEqual(value["absolute_source_displacement_sum_ns"],30)
        self.assertEqual(value["by_source_direction"]["regressed"],magnitude([10]))
        self.assertEqual(value["by_source_direction"]["advanced"],magnitude([20]))
        self.assertEqual(value["by_source_direction"]["equal"],magnitude([0]))

    def test_cross_symbol_source_timestamps_never_compared(self):
        rows=[(A,1,100),(B,2,source.MAX_SOURCE),(A,3,101),(B,4,source.MAX_SOURCE-1)]
        value=inspect(rows)
        self.assertEqual(value[A]["signed_source_displacement_sum_ns"],1)
        self.assertEqual(value[B]["signed_source_displacement_sum_ns"],-1)
        self.assertEqual(value,expected([rows]))

    def test_interleaved_and_direct_source_gaps(self):
        rows=[(A,0,100),(B,0,200),(A,0,99),(A,1,100),(A,2,100)]
        result=inspect(rows)[A]["by_interleaving_and_source_direction"]
        self.assertEqual(result[INTERLEAVED]["regressed"]["by_observer_gap_bucket_ns"]["0"],magnitude([1]))
        self.assertEqual(result[DIRECT]["advanced"]["by_observer_gap_bucket_ns"]["1"],magnitude([1]))
        self.assertEqual(result[DIRECT]["equal"]["by_observer_gap_bucket_ns"]["1"],magnitude([0]))

    def test_every_observer_gap_bucket_and_preceding_ns(self):
        for b in source.BOUNDS:
            for gap in (b,max(0,b-1)):
                rows=[(A,0,100),(A,gap,99),(B,gap,1),(A,gap,100)]
                self.assertEqual(inspect(rows),expected([rows]))

    def test_maximum_observer_gap_and_source_span_over_u64(self):
        rows=[(A,0,1),(A,obs.MAX_U64,source.MAX_SOURCE)]
        self.assertEqual(inspect(rows),expected([rows]))

    def test_exhaustive_small_interleavings(self):
        for symbols in product(source.SYMBOLS,repeat=5):
            rows=[(s,t,v) for s,t,v in zip(symbols,(0,0,1,2,2),(3,2,2,4,1))]
            self.assertEqual(inspect(rows),expected([rows]))

    def test_invalid_rows_leave_state_unchanged(self):
        rows=[(A,10,100)]
        e=build(rows)
        args=independent(rows)
        for bad in (("OTHER",11,1),(A,9,101),(A,11,True),(A,11,0),(A,True,1)):
            with self.subTest(bad=bad),self.assertRaises(ValueError):
                e.add(*bad)
            self.assertEqual(e.report(*args),expected([rows]))

    def test_independent_source_endpoint_mismatch_refused(self):
        rows=[(A,0,100),(A,1,101)]
        args=list(independent(rows))
        for key in ("first_source_unix_ns","last_source_unix_ns","count"):
            changed=deepcopy(args)
            changed[-1][A][key]+=1
            with self.subTest(key=key),self.assertRaises(ValueError):
                build(rows).report(*changed)

    def test_independently_rebuilt_endpoint_net_refuses_wrong_magnitude(self):
        rows=[(A,0,100),(A,1,101)]
        e=build(rows)
        m=source.Magnitudes()
        m.add(2)
        e.symbols[A].cells[DIRECT,"advanced",1]=m
        with self.assertRaisesRegex(ValueError,"endpoint conservation"):
            e.report(*independent(rows))

    def test_independent_elapsed_gap_cell_refuses_shifted_support(self):
        rows=[(A,0,100),(A,1,101)]
        e=build(rows)
        cells=e.symbols[A].cells
        a,b=(DIRECT,"advanced",1),(DIRECT,"advanced",0)
        cells[a],cells[b]=cells[b],cells[a]
        with self.assertRaisesRegex(ValueError,"inventory"):
            e.report(*independent(rows))

    def test_independent_direction_mismatch_refused(self):
        rows=[(A,0,100),(A,1,101)]
        args=list(independent(rows))
        args[2]["per_symbol"][A]["elapsed_gaps_by_interleaving_and_source_direction"][DIRECT]["advanced"]["count"]+=1
        with self.assertRaises(ValueError):
            build(rows).report(*args)


class AggregateTests(unittest.TestCase):
    def test_multiple_epochs_do_not_reuse_endpoint_or_monotonic_origin(self):
        windows=[[(A,50,1000),(A,80,1010)],[(A,0,1),(B,0,90),(A,0,2)],[],
                 [(B,1,1000),(B,2,999)]]
        r=aggregate(windows)
        self.assertEqual(r,expected(windows))
        self.assertEqual(r[A]["signed_source_displacement_sum_ns"],11)
        self.assertEqual(r[B]["signed_source_displacement_sum_ns"],-1)

    def test_empty_campaign_and_all_empty_epochs(self):
        for windows in ([],[[],[]]):
            self.assertEqual(aggregate(windows),expected(windows))

    def test_reversing_epoch_order_does_not_change_totals(self):
        windows=[[(A,1,10),(A,2,11)],[(A,0,90),(A,0,10)],[(B,0,3)]]
        self.assertEqual(aggregate(windows),aggregate(windows[::-1]))

    def test_cannot_merge_into_active_series_or_append_aggregate(self):
        a,b=build([(A,1,10)]).symbols[A],build([(A,0,100)]).symbols[A]
        with self.assertRaises(ValueError):
            a.merge(b)
        total=source.Series()
        total.merge(a)
        with self.assertRaises(ValueError):
            total.add(1,0,1)

    def test_campaign_selected_receipt_matches_independent_oracle(self):
        fixture=reports.fixture()
        result=receipts.summarize(receipts.record(fixture))
        rows=adjacency.fixture_rows(fixture)
        self.assertEqual(result[FIELD]["per_symbol"],expected([rows]))
        self.assertEqual(result["epochs_by_selection"][0][FIELD]["per_symbol"],expected([rows]))

    def test_selected_collection_reports_no_absolute_source_or_ids(self):
        fixture=selected.CampaignTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        result=fixture.run_campaign()
        c=result["observation_cadence"]
        value=c[FIELD]
        encoded=json.dumps(value)
        for field in ("source_unix","trade_id","V:42","2026-12"):
            self.assertNotIn(field,encoded)
        for k,v in value.items():
            if type(v) is bool:
                self.assertFalse(v,k)
        for symbol in source.SYMBOLS:
            total=value["per_symbol"][symbol]
            parts=[epoch[FIELD]["per_symbol"][symbol] for epoch in c["epochs_by_selection"]]
            for key in ("same_symbol_pairs","signed_source_displacement_sum_ns","absolute_source_displacement_sum_ns"):
                self.assertEqual(total[key],sum(p[key] for p in parts))

    def test_selected_independent_scope_tampering_refused(self):
        fixture=reports.fixture()
        record=receipts.record(fixture)
        record[1]["scopes"][A]["last_source_unix_ns"]+=1
        with self.assertRaisesRegex(ValueError,"endpoint mismatch"):
            receipts.summarize(record)


if __name__=="__main__":
    unittest.main()
