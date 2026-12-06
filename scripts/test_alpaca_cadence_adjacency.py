"""Selected cadence gap partitions and interleaving regression evidence."""
from collections import defaultdict
from copy import deepcopy
import itertools
import json
import unittest
from unittest.mock import patch

import alpaca_campaign_cadence as c
import review_alpaca_collection_campaign as campaign
import review_alpaca_observation as obs
import test_alpaca_campaign_cadence as fixtures
import test_review_alpaca_collection_campaign as selected
import test_review_alpaca_observation as reports

DIRECT,INTERLEAVED=c.INTERLEAVING
A,B=c.SCOPE


def gap_oracle(values):
    return {"count":len(values),"minimum_ns":min(values,default=None),
            "maximum_ns":max(values,default=None),"sum_ns":sum(values),
            "counts_by_inclusive_lower_bound_ns":{
                str(bound):sum(max(b for b in c.GAP_BOUNDS if b<=v)==bound for v in values)
                for bound in c.GAP_BOUNDS}}


def rows_oracle(values):
    return {"count":len(values),"minimum":min(values,default=None),
            "maximum":max(values,default=None),"sum":sum(values),
            "zero":values.count(0),"positive":len(values)-values.count(0)}


def expected(windows):
    pairs=defaultdict(list)
    groups=defaultdict(list)
    counts=defaultdict(list)
    for rows in windows:
        for (s,a,_),(t,b,_) in zip(rows,rows[1:]):
            pairs[s,t].append(b-a)
        for symbol in c.SCOPE:
            chosen=[(i,t,source) for i,(s,t,source) in enumerate(rows) if s==symbol]
            for (i,a,x),(j,b,y) in zip(chosen,chosen[1:]):
                skipped=j-i-1
                direction="advanced" if y>x else "regressed" if y<x else "equal"
                groups[symbol,INTERLEAVED if skipped else DIRECT,direction].append(b-a)
                counts[symbol].append(skipped)
    return {
        "global_elapsed_gaps_by_adjacent_symbol_pair":{
            a:{b:gap_oracle(pairs[a,b]) for b in c.SCOPE} for a in c.SCOPE},
        "per_symbol":{
            s:{"elapsed_gaps_by_interleaving_and_source_direction":{
                k:{d:gap_oracle(groups[s,k,d]) for d in c.DIRECTIONS} for k in c.INTERLEAVING},
               "intervening_other_symbol_rows":rows_oracle(counts[s])}
            for s in c.SCOPE},
        "cross_epoch_pairs_created":False,
        "intervening_rows_prove_source_loss":False}


def independent(rows):
    whole=c.Window(True,max((t for _,t,_ in rows),default=0))
    by_symbol={s:c.Window(True,whole.duration,source_order=True) for s in c.SCOPE}
    pairs={a:dict.fromkeys(c.SCOPE,0) for a in c.SCOPE}
    last=None
    for symbol,t,source in rows:
        whole.add(t)
        by_symbol[symbol].add(t,source)
        if last is not None:
            pairs[last][symbol]+=1
        last=symbol
    return whole,by_symbol,pairs


def build(rows):
    a=c.Adjacency()
    for row in rows:
        a.add(*row)
    return a


def inspect(rows):
    whole,scopes,pairs=independent(rows)
    return build(rows).report(whole.report(),{s:w.report() for s,w in scopes.items()},pairs)


def fixture_rows(report):
    return [(r["trade"]["symbol"],r["observed_elapsed_ns"],obs.timestamp(r["trade"]["timestamp"]))
            for r in report["trades"]]


class InterveningTests(unittest.TestCase):
    def test_exact_count_and_empty(self):
        x=c.InterveningRows()
        self.assertEqual(x.report(0,0),rows_oracle([]))
        for value in (0,1,0,8,obs.MAX_TRADES):
            x.add(value)
        self.assertEqual(x.report(5,2),rows_oracle([0,1,0,8,obs.MAX_TRADES]))

    def test_invalid_count_nonmutating(self):
        x=c.InterveningRows()
        x.add(0)
        for value in (-1,True,0.5,None,obs.MAX_TRADES+1):
            with self.subTest(value=value),self.assertRaises(ValueError):
                x.add(value)
            self.assertEqual(x.report(1,1),rows_oracle([0]))

    def test_merge_preserves_empty_and_positive_extrema(self):
        a,b=c.InterveningRows(),c.InterveningRows()
        for x in (1,4,2):
            a.add(x)
        for x in (0,3):
            b.add(x)
        a.merge(b)
        a.merge(c.InterveningRows())
        self.assertEqual(a.report(5,1),rows_oracle([1,4,2,0,3]))
        self.assertEqual(b.report(2,1),rows_oracle([0,3]))

    def test_tampered_intervening_counts_refused(self):
        for mutate in (
            lambda x:setattr(x,"zero",0),
            lambda x:setattr(x,"count",True),
            lambda x:setattr(x,"total",0),
            lambda x:setattr(x,"maximum",0),
            lambda x:setattr(x,"minimum",1),
        ):
            x=c.InterveningRows()
            x.add(0);x.add(3)
            mutate(x)
            with self.subTest(mutate=mutate),self.assertRaises(ValueError):
                x.report(2,1)

    def test_empty_extrema_not_fabricated(self):
        x=c.InterveningRows()
        x.minimum=0
        with self.assertRaises(ValueError):
            x.report(0,0)


class AdjacencyTests(unittest.TestCase):
    def test_empty_and_single_rows_have_no_pairs(self):
        for rows in ([],[(A,0,10)],[(B,100,20)]):
            self.assertEqual(inspect(rows),expected([rows]))

    def test_all_symbol_pair_classes_and_elapsed_boundaries(self):
        rows=[(A,0,100),(A,0,101),(B,1,99),(B,1_000_001,100),
              (A,11_000_001,100),(B,111_000_001,101)]
        self.assertEqual(inspect(rows),expected([rows]))
        pair=inspect(rows)["global_elapsed_gaps_by_adjacent_symbol_pair"]
        self.assertEqual(pair[A][A],gap_oracle([0]))
        self.assertEqual(pair[B][B],gap_oracle([1_000_000]))
        self.assertEqual(pair[A][B],gap_oracle([1,100_000_000]))
        self.assertEqual(pair[B][A],gap_oracle([10_000_000]))

    def test_interleaved_same_symbol_gaps_not_global_pair_gaps(self):
        rows=[(A,1,10),(B,2,11),(B,3,12),(B,4,13),(A,5,11)]
        r=inspect(rows)
        a=r["per_symbol"][A]
        self.assertEqual(a["intervening_other_symbol_rows"],rows_oracle([3]))
        self.assertEqual(a["elapsed_gaps_by_interleaving_and_source_direction"]
                         [INTERLEAVED]["advanced"],gap_oracle([4]))
        self.assertEqual(r["per_symbol"][B]["intervening_other_symbol_rows"],rows_oracle([0,0]))
        self.assertEqual(r,expected([rows]))

    def test_equal_elapsed_and_source_direction_are_independent(self):
        rows=[(A,7,100),(B,7,200),(A,7,99),(A,7,99),(A,7,101)]
        r=inspect(rows)
        a=r["per_symbol"][A]["elapsed_gaps_by_interleaving_and_source_direction"]
        self.assertEqual(a[INTERLEAVED]["regressed"],gap_oracle([0]))
        self.assertEqual(a[DIRECT]["equal"],gap_oracle([0]))
        self.assertEqual(a[DIRECT]["advanced"],gap_oracle([0]))
        self.assertEqual(r,expected([rows]))

    def test_exhaustive_small_symbol_interleavings_against_oracle(self):
        for symbols in itertools.product(c.SCOPE,repeat=5):
            for steps in ((0,0,0,0,0),(0,1,2,3,4),(0,0,1,1,2)):
                rows=[(s,t,source) for s,t,source in zip(symbols,steps,(3,2,2,4,1))]
                self.assertEqual(inspect(rows),expected([rows]))

    def test_maximum_elapsed_stays_exact(self):
        rows=[(A,0,1),(B,1,2),(A,obs.MAX_U64,1)]
        self.assertEqual(inspect(rows),expected([rows]))

    def test_invalid_row_refusal_does_not_change_series(self):
        rows=[(A,10,100)]
        a=build(rows)
        w,ss,ps=independent(rows)
        args=(w.report(),{s:v.report() for s,v in ss.items()},ps)
        initial=a.report(*args)
        for row in (("OTHER",11,100),(A,9,100),(A,True,100),(A,11,0),(B,11,True)):
            with self.subTest(row=row),self.assertRaises(ValueError):
                a.add(*row)
            self.assertEqual(a.report(*args),initial)

    def test_merge_does_not_reuse_monotonic_or_source_clock(self):
        windows=[[(A,100,100),(B,200,101),(A,300,102)],
                 [(A,1,1),(A,2,1)],[],[(B,0,100)]]
        agg=c.Adjacency()
        all_windows=[]
        symbol_windows={s:[] for s in c.SCOPE}
        counts={a:dict.fromkeys(c.SCOPE,0) for a in c.SCOPE}
        for rows in windows:
            agg.merge(build(rows))
            w,s,p=independent(rows)
            all_windows.append(w)
            for symbol in c.SCOPE:
                symbol_windows[symbol].append(s[symbol])
                for b in c.SCOPE:
                    counts[symbol][b]+=p[symbol][b]
        report=agg.report(c.aggregate(all_windows),
                          {s:c.aggregate(w) for s,w in symbol_windows.items()},counts)
        self.assertEqual(report,expected(windows))
        with self.assertRaises(ValueError):
            agg.add(A,4,10)

    def test_merge_into_active_series_refused(self):
        a=build([(A,1,1)])
        with self.assertRaises(ValueError):
            a.merge(build([(B,1,1)]))

    def test_partition_reconciliation_includes_histograms_and_extrema(self):
        a,b=c.Gaps(),c.Gaps()
        a.add(1);b.add(1_000_000)
        good=gap_oracle([1,1_000_000])
        c.reconcile_gaps(good,[a,b])
        for field in ("count","sum_ns","minimum_ns","maximum_ns"):
            bad=deepcopy(good)
            bad[field]+=1
            with self.subTest(field=field),self.assertRaises(ValueError):
                c.reconcile_gaps(bad,[a,b])
        bad=deepcopy(good)
        bad["counts_by_inclusive_lower_bound_ns"]["1"]-=1
        bad["counts_by_inclusive_lower_bound_ns"]["1000000"]+=1
        with self.assertRaises(ValueError):
            c.reconcile_gaps(bad,[a,b])

    def test_independent_pair_count_and_source_direction_reconciliation(self):
        rows=[(A,0,4),(B,1,3),(A,2,3),(A,2,4)]
        a=build(rows)
        w,ss,ps=independent(rows)
        whole=w.report()
        symbols={s:v.report() for s,v in ss.items()}
        wrong=deepcopy(ps)
        wrong[A][B]+=1
        with self.assertRaisesRegex(ValueError,"pair timing count"):
            a.report(whole,symbols,wrong)
        wrong=deepcopy(symbols)
        wrong[A]["elapsed_and_source_order_counts"]["advanced"]["regressed"]-=1
        wrong[A]["elapsed_and_source_order_counts"]["advanced"]["equal"]+=1
        with self.assertRaisesRegex(ValueError,"source-direction"):
            a.report(whole,wrong,ps)
        wrong=deepcopy(whole)
        wrong["recorded_rows_including_repeats"]+=1
        with self.assertRaisesRegex(ValueError,"adjacency row"):
            a.report(wrong,symbols,ps)

    def test_direct_gaps_reconcile_exact_pair_partition(self):
        rows=[(A,1,4),(A,4,4),(B,5,8),(A,9,4)]
        a=build(rows)
        w,ss,ps=independent(rows)
        direct=a.by_symbol[A][DIRECT,"equal"]
        inter=a.by_symbol[A][INTERLEAVED,"equal"]
        a.by_symbol[A][DIRECT,"equal"],a.by_symbol[A][INTERLEAVED,"equal"]=inter,direct
        # Overall same-symbol marginals still match; diagonal pair differs.
        with self.assertRaisesRegex(ValueError,"gap partition"):
            a.report(w.report(),{s:v.report() for s,v in ss.items()},ps)


class ReceiptTests(unittest.TestCase):
    def test_fixture_repeated_trade_ids_preserved(self):
        report=reports.fixture()
        result=fixtures.summarize(fixtures.record(report))
        self.assertEqual(result["adjacency_timing"],expected([fixture_rows(report)]))
        self.assertEqual(result["epochs_by_selection"][0]["adjacency_timing"],
                         result["adjacency_timing"])

    def test_empty_refused_and_admitted_windows_never_invent_adjacency(self):
        result=fixtures.summarize(fixtures.record(reports.empty_report("admission_failure"),1),
                                  fixtures.record(reports.empty_report("duration_limit"),1))
        self.assertEqual(result["adjacency_timing"],expected([[],[]]))

    def test_separate_epochs_with_identical_first_last_symbol(self):
        report=reports.fixture()
        result=fixtures.summarize(fixtures.record(report),fixtures.record(report))
        self.assertEqual(result["adjacency_timing"],expected([fixture_rows(report)]*2))
        self.assertEqual(result["adjacency_timing"]["global_elapsed_gaps_by_adjacent_symbol_pair"]
                         [A][A]["count"],2)

    def test_empty_campaign_shape(self):
        self.assertEqual(c.Coverage().summarize()["adjacency_timing"],expected([]))


class SelectedCampaignTests(unittest.TestCase):
    def setUp(self):
        self.builder=selected.CampaignTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)

    def test_selected_mixed_campaign_pair_counts_reconcile(self):
        r=self.builder.run_campaign()
        cvr=r["observation_cadence"]
        timing=cvr["adjacency_timing"]
        for a,b in itertools.product(c.SCOPE,repeat=2):
            gap=timing["global_elapsed_gaps_by_adjacent_symbol_pair"][a][b]
            self.assertEqual(gap["count"],cvr["adjacent_recorded_symbol_pairs"][a][b])
            self.assertEqual(gap["sum_ns"],sum(e["adjacency_timing"]
                ["global_elapsed_gaps_by_adjacent_symbol_pair"][a][b]["sum_ns"]
                for e in cvr["epochs_by_selection"]))
        self.assertEqual(sum(v["count"] for row in timing["global_elapsed_gaps_by_adjacent_symbol_pair"].values()
                             for v in row.values()),cvr["all_rows"]["adjacent_elapsed_gaps"]["count"])
        self.assertFalse(timing["cross_epoch_pairs_created"])
        self.assertFalse(timing["intervening_rows_prove_source_loss"])
        encoded=json.dumps(timing)
        for token in ("V:42","2026-12","trade_id","binary_sha256"):
            self.assertNotIn(token,encoded)

    def test_late_selected_file_mutation_refused(self):
        digest=self.builder.write_selection()
        path=self.builder.directory(1)/"observation.json"
        original=c.Adjacency.report
        def mutate(a,*args):
            value=original(a,*args)
            path.write_bytes(path.read_bytes()+b" ")
            return value
        with patch.object(c.Adjacency,"report",mutate),self.assertRaises(ValueError):
            campaign.selected(self.builder.root,digest)


if __name__=="__main__":
    unittest.main()
