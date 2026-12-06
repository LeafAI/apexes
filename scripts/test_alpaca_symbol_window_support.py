"""Independent discrete interval oracle for selected symbol endpoint hulls."""
from copy import deepcopy
from itertools import product
import unittest
from unittest.mock import patch

import alpaca_symbol_window_support as windows
import alpaca_campaign_budget as budget
import review_alpaca_collection_campaign as campaign
import review_alpaca_observation as obs
import test_review_alpaca_collection_campaign as selected
import test_review_alpaca_observation as fixtures
import test_review_alpaca_reconnect as retry
from test_alpaca_campaign_budget import prepared,stats

A,B=windows.A,windows.B
FIELD="symbol_window_support"
NS=obs.NS


def observation(entries,duration=100,reason="unexpected_eof",maximum=4):
    value=fixtures.fixture()
    if len(entries)==maximum and reason=="unexpected_eof":
        reason="count_limit"
    trades=[]
    for i,(s,t) in enumerate(entries,1):
        row=fixtures.trade(i,s,fixtures.T1,ident=i)
        row["observed_elapsed_ns"]=t
        trades.append(row)
    value.update(trades=trades,count=len(trades),requested_max_trades=maximum,
                 observation_elapsed_ns=duration,stop={"reason":reason},
                 observed_all_symbols=all(any(s==x for x,t in entries) for s in (A,B)),
                 scope={s:fixtures.scope(v,[r["trade"]["timestamp"] for r in trades
                         if r["trade"]["symbol"]==s])
                        for s,v in ((A,"Nasdaq"),(B,"Nyse"))})
    if reason=="admission_failure":
        value.update(observation_started_at=None)
        value["stop"]["failure"]="limit"
    return value


def from_hulls(a,b,duration=100):
    entries=sorted([(s,t) for s,h in ((A,a),(B,b)) if h is not None
                    for t in (h if h[0]!=h[1] else h[:1])],key=lambda x:x[1])
    return observation(entries,duration)


def relation(a,b):
    if a is None:
        return "no_rows" if b is None else "b_only"
    if b is None:
        return "a_only"
    if a==b:
        return "identical"
    if a[1]<b[0]:
        return "a_before_b"
    if b[1]<a[0]:
        return "b_before_a"
    if max(a[0],b[0])==min(a[1],b[1]):
        return "zero_length_intersection"
    return "overlapping"


def discrete(a,b,duration):
    # Each integer nanosecond cell is counted exactly once; only small oracle
    # examples use this enumeration. Singletons contain no duration cells.
    x=set(range(*a)) if a is not None else set()
    y=set(range(*b)) if b is not None else set()
    return dict(a_only_ns=len(x-y),b_only_ns=len(y-x),both_ns=len(x&y),
                neither_ns=duration-len(x|y))


def classify(a,b):
    return "not_recorded" if None in (a,b) else "a_before_b" if a<b else "b_before_a" if a>b else "equal"


def oracle_row(report,c=1,e=1,mode="single"):
    admitted=report["observation_started_at"] is not None
    t={s:[r["observed_elapsed_ns"] for r in report["trades"]
          if r["trade"]["symbol"]==s] for s in (A,B)}
    h={s:(min(v),max(v)) if v else None for s,v in t.items()}
    a,b=h[A],h[B]
    duration=report["observation_elapsed_ns"]
    # Interval sweep oracle works even for MAX_U64 without allocating times.
    boundaries=sorted({0,duration,*[k for v in h.values() if v for k in v]})
    parts=dict.fromkeys(windows.PARTS,0)
    for x,y in zip(boundaries,boundaries[1:]):
        active=[v is not None and v[0]<=x< v[1] for v in (a,b)]
        key={(True,True):"both_ns",(False,False):"neither_ns",
             (True,False):"a_only_ns",(False,True):"b_only_ns"}[tuple(active)]
        parts[key]+=y-x
    return {"collection":c,"epoch":e,"mode":mode,"admitted":admitted,"stop":report["stop"],
            "duration_ns":duration,"recorded_symbol_counts":{s:len(v) for s,v in t.items()},
            "symbol_hulls":{s:None if v is None else dict(first_elapsed_ns=v[0],last_elapsed_ns=v[1],
                             endpoint_span_ns=v[1]-v[0]) for s,v in h.items()},
            "first_elapsed_ns":min((k for v in t.values() for k in v),default=None),
            "last_elapsed_ns":max((k for v in t.values() for k in v),default=None),
            "relation":relation(a,b) if admitted else "not_admitted",
            "partition_ns":parts if admitted else None,
            "between_hulls_gap_ns":(max(0,b[0]-a[1],a[0]-b[1]) if a and b else None),
            "first_order":classify(a[0] if a else None,b[0] if b else None),
            "last_order":classify(a[1] if a else None,b[1] if b else None),
            "first_endpoint_distance_ns":abs(a[0]-b[0]) if a and b else None,
            "last_endpoint_distance_ns":abs(a[1]-b[1]) if a and b else None}


def oracle_support(rows):
    admitted=[r for r in rows if r["admitted"]]
    return {"recorded_epochs":len(rows),"admitted_epochs":len(admitted),
            "both_symbol_epochs":sum(all(r["symbol_hulls"].values()) for r in rows),
            "observation_duration_ns":stats([r["duration_ns"] for r in admitted]),
            "relation_counts":{k:sum(r["relation"]==k for r in rows) for k in windows.RELATIONS},
            "joint_endpoint_order_counts":{a:{b:sum((r["first_order"],r["last_order"])==(a,b) for r in rows)
                                           for b in windows.ORDERS} for a in windows.ORDERS},
            "partition_ns":{k:stats([r["partition_ns"][k] for r in admitted]) for k in windows.PARTS},
            "symbol_endpoint_span_ns":{s:stats([r["symbol_hulls"][s]["endpoint_span_ns"] for r in rows
                                           if r["symbol_hulls"][s] is not None]) for s in (A,B)},
            "recorded_symbol_counts":{s:sum(r["recorded_symbol_counts"][s] for r in rows) for s in (A,B)},
            **{k:stats([r[k] for r in rows if r[k] is not None]) for k in
               ("between_hulls_gap_ns","first_endpoint_distance_ns","last_endpoint_distance_ns")}}


def oracle(records):
    rows=[]
    for c,(mode,r,_,_) in enumerate(records,1):
        reports=[r] if mode=="single" else [v["observation"] for v in r["epochs"]]
        rows.extend(oracle_row(v,c,e,mode) for e,v in enumerate(reports,1))
    return {"symbol_order":[A,B],"epochs_by_selection":rows,"all_selected_epochs":oracle_support(rows),
            "by_mode":{m:oracle_support([r for r in rows if r["mode"]==m]) for m in budget.MODES},
            "by_stop_reason":{k:oracle_support([r for r in rows if r["stop"]["reason"]==k]) for k in budget.STOPS},
            "by_hull_relation":{k:oracle_support([r for r in rows if r["relation"]==k]) for k in windows.RELATIONS},
            "by_collection":[{"collection":c,**oracle_support([r for r in rows if r["collection"]==c])}
                             for c in range(1,len(records)+1)],
            **dict.fromkeys(windows.CLAIMS,False)}


class GeometryTests(unittest.TestCase):
    def test_all_small_interval_pairs_against_discrete_oracle(self):
        hulls=[None]+[(a,b) for a in range(5) for b in range(a,5)]
        for a,b in product(hulls,repeat=2):
            with self.subTest(a=a,b=b):
                kind,parts,gap=windows.partition(True,4,a,b)
                self.assertEqual(parts,discrete(a,b,4))
                self.assertEqual(kind,relation(a,b))
                self.assertEqual(gap,max(0,b[0]-a[1],a[0]-b[1]) if a and b else None)

    def test_refusal_has_no_partition(self):
        self.assertEqual(windows.partition(False,0,None,None),("not_admitted",None,None))
        self.assertEqual(windows.partition(True,0,None,None),
                         ("no_rows",dict.fromkeys(windows.PARTS,0),None))

    def test_singletons_equal_distinct_and_inside_other_hull(self):
        self.assertEqual(windows.partition(True,10,(2,2),(2,2))[0],"identical")
        self.assertEqual(windows.partition(True,10,(2,2),(3,3))[0],"a_before_b")
        self.assertEqual(windows.partition(True,10,(2,2),(1,4))[0],"zero_length_intersection")

    def test_positive_overlap_including_containment(self):
        kind,parts,gap=windows.partition(True,10,(1,9),(2,5))
        self.assertEqual(kind,"overlapping")
        self.assertEqual(parts,dict(a_only_ns=5,b_only_ns=0,both_ns=3,neither_ns=2))
        self.assertEqual(gap,0)

    def test_touching_endpoint_is_not_positive_overlap(self):
        self.assertEqual(windows.partition(True,10,(1,4),(4,7)),
                         ("zero_length_intersection",dict(a_only_ns=3,b_only_ns=3,both_ns=0,neither_ns=4),0))

    def test_strict_bounds_and_invalid_refusal_rejected(self):
        for args in ((True,-1,None,None),(1,0,None,None),(False,1,None,None),
                     (False,0,(0,0),None),(True,1,(1,0),None),
                     (True,1,(-1,0),None),(True,1,(0,2),None),
                     (True,1,(False,1),None),(True,1,[0,1],None)):
            with self.subTest(args=args),self.assertRaises(ValueError):
                windows.partition(*args)

    def test_maximum_duration_exact(self):
        end=obs.MAX_U64
        kind,parts,gap=windows.partition(True,end,(0,end),(1,end-1))
        self.assertEqual(kind,"overlapping")
        self.assertEqual(parts,dict(a_only_ns=2,b_only_ns=0,both_ns=end-2,neither_ns=0))
        self.assertEqual(gap,0)


class ReceiptTests(unittest.TestCase):
    def test_receipt_oracle_for_every_hull_relation(self):
        hulls=[None,(1,1),(1,3),(2,6),(3,6),(7,8)]
        for a,b in product(hulls,repeat=2):
            r=from_hulls(a,b)
            self.assertEqual(windows.normalized(1,1,"single",*prepared(r)),oracle_row(r))

    def test_repeat_rows_and_equal_times_preserved(self):
        r=observation([(A,0),(B,0),(A,0),(B,0)],duration=0)
        value=windows.normalized(1,1,"single",*prepared(r))
        self.assertEqual(value,oracle_row(r))
        self.assertEqual(value["recorded_symbol_counts"],{A:2,B:2})
        self.assertEqual(value["partition_ns"],dict.fromkeys(windows.PARTS,0))

    def test_aggregate_exact_moments_and_empty_support(self):
        rs=[from_hulls((0,10),(5,15)),from_hulls(None,(7,7)),from_hulls(None,None),
            observation([],0,"admission_failure")]
        rows=[windows.normalized(1,i,"single",*prepared(r)) for i,r in enumerate(rs,1)]
        self.assertEqual(windows.support(rows),oracle_support(rows))
        self.assertEqual(windows.support([]),oracle_support([]))
        self.assertEqual(windows.support(rows)["between_hulls_gap_ns"],stats([0]))

    def test_maximum_duration_moments_preserve_integer_precision(self):
        r=from_hulls((0,obs.MAX_U64),(1,obs.MAX_U64-1),obs.MAX_U64)
        row=windows.normalized(1,1,"single",*prepared(r))
        value=windows.support([row])
        self.assertEqual(value["partition_ns"]["both_ns"],stats([obs.MAX_U64-2]))

    def test_independent_endpoint_count_tampering_refused(self):
        for field in ("count","first_observed_elapsed_ns","last_observed_elapsed_ns"):
            rec=deepcopy(prepared(fixtures.fixture()))
            rec[1]["scopes"][A][field]+=1
            with self.subTest(field=field),self.assertRaisesRegex(ValueError,"independent endpoint"):
                windows.normalized(1,1,"single",*rec)

    def test_bad_ordinal_elapsed_and_admission_refused(self):
        for f in (lambda r:r[0]["trades"][0].update(ordinal=2),
                  lambda r:r[0]["trades"][1].update(observed_elapsed_ns=1),
                  lambda r:r[2].update(admitted=False),
                  lambda r:r[1].update(count=5),
                  lambda r:r[0]["trades"][0]["trade"].update(symbol="OTHER")):
            rec=deepcopy(prepared(fixtures.fixture()))
            f(rec)
            with self.assertRaises(ValueError):
                windows.normalized(1,1,"single",*rec)

    def test_collection_rejection_nonmutating(self):
        s=windows.Coverage()
        r=prepared(fixtures.fixture())
        for args in ((True,"single",[r]),(2,"single",[r]),(1,"single",[]),
                     (1,"single",[r,r]),(1,"unknown",[r])):
            with self.subTest(args=args),self.assertRaises(ValueError):
                s.add_collection(*args)
            self.assertEqual(s.rows,[])
        s.add_collection(1,"single",[r])
        self.assertEqual(len(s.rows),1)


class CampaignTests(unittest.TestCase):
    def setUp(self):
        self.f=selected.CampaignTests()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)

    def test_mixed_selection_matches_raw_oracle(self):
        self.assertEqual(self.f.run_campaign()[FIELD],oracle(self.f.records))

    def test_refused_empty_and_single_symbol_are_distinct(self):
        self.f.records=[selected.refusal(),selected.single(observation([],2*NS,"duration_limit"),status=1),
                        selected.single(observation([(A,0)],2*NS,"duration_limit"),status=1)]
        value=self.f.run_campaign()[FIELD]
        self.assertEqual(value,oracle(self.f.records))
        counts=value["all_selected_epochs"]["relation_counts"]
        self.assertEqual([counts[k] for k in ("not_admitted","no_rows","a_only")],[1,1,1])

    def test_unstarted_epoch_slots_do_not_create_hulls(self):
        row=retry.epoch(reason="admission_failure",failure="limit")
        self.f.records=[("reconnect",retry.campaign([row],"admission_refused",maximum=4),None,1),
                        selected.single()]
        value=self.f.run_campaign()[FIELD]
        self.assertEqual(value,oracle(self.f.records))
        self.assertEqual(value["by_mode"]["reconnect"]["recorded_epochs"],1)

    def test_epoch_reordering_does_not_bridge_endpoint_hulls(self):
        self.f.records=[selected.single(),selected.single(observation([(A,0),(A,10)],2*NS,
                          "duration_limit"),status=1)]
        value=self.f.run_campaign()[FIELD]
        self.assertEqual(value,oracle(self.f.records))
        self.assertEqual(value["all_selected_epochs"]["symbol_endpoint_span_ns"][A],stats([300,10]))

    def test_independent_cadence_projection_refuses_tampering(self):
        original=campaign.cadence.Coverage.summarize
        def alter(state):
            ref=original(state)
            ref["epochs_by_selection"][0]["per_symbol"][A]["first_elapsed_ns"]+=1
            return ref
        with patch.object(campaign.cadence.Coverage,"summarize",alter),self.assertRaisesRegex(ValueError,"cadence endpoint"):
            self.f.run_campaign()

    def test_independent_budget_projection_refuses_tampering(self):
        original=budget.Coverage.report
        def alter(state,*args):
            ref=original(state,*args)
            ref["epochs_by_selection"][0]["recorded_symbol_counts"][A]+=1
            return ref
        with patch.object(budget.Coverage,"report",alter),self.assertRaisesRegex(ValueError,"cadence endpoint"):
            self.f.run_campaign()

    def test_independent_budget_moments_reconciled(self):
        original=budget.Coverage.report
        def alter(state,*args):
            ref=original(state,*args)
            ref["all_selected_collections"]["recorded_epoch_support"]["recorded_observation_ns"]["sum_squared"]+=1
            return ref
        with patch.object(budget.Coverage,"report",alter),self.assertRaisesRegex(ValueError,"duration reconciliation"):
            self.f.run_campaign()

    def test_claims_explicitly_false(self):
        value=self.f.run_campaign()[FIELD]
        self.assertTrue(all(value[k] is False for k in windows.CLAIMS))


if __name__=="__main__":
    unittest.main()
