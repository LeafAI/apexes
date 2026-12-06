"""Independent budget accounting oracle for selected single and reconnect receipts."""
from collections import Counter
from copy import deepcopy
from itertools import product
import unittest
from unittest.mock import patch

import alpaca_campaign_budget as budget
import qualify_alpaca_collection as collection
import review_alpaca_collection_campaign as campaign
import review_alpaca_observation as obs
import review_alpaca_reconnect as reconnect
import test_review_alpaca_collection_campaign as selected
import test_review_alpaca_observation as fixtures
import test_review_alpaca_reconnect as retry

NS = obs.NS
FIELD = "observation_budget_support"


def stats(values):
    return dict(count=len(values), sum=sum(values), sum_squared=sum(x*x for x in values),
                minimum=min(values, default=None), maximum=max(values, default=None))


def observation(reason, elapsed, count, maximum=4, seconds=2):
    report = fixtures.fixture()
    report.update(requested_seconds=seconds, requested_max_trades=maximum,
                  observation_elapsed_ns=elapsed, count=count, trades=report["trades"][:count],
                  stop={"reason":reason})
    if reason == "admission_failure":
        report.update(observation_started_at=None)
        report["stop"]["failure"]="limit"
    elif reason == "stream_failure":
        report["stop"]["failure"]="disconnected"
    report["scope"] = {symbol: fixtures.scope(venue,[r["trade"]["timestamp"] for r in report["trades"]
                    if r["trade"]["symbol"]==symbol]) for symbol,venue in collection.SCOPE.items()}
    report["observed_all_symbols"] = all(x["count"] for x in report["scope"].values())
    return report


def prepared(report, mode="single"):
    positive = report["observed_all_symbols"] and report["stop"]["reason"] in ("duration_limit","count_limit")
    summary=obs.review(report,0 if positive else 1)
    if mode == "reconnect":
        summary["normal_limit_and_all_symbols"]=summary.pop("recorded_normal_limit_and_all_symbols")
    return report,summary,{"admitted":report["observation_started_at"] is not None}


def oracle_rows(records):
    rows=[]
    for ordinal,(mode,report,trace,status) in enumerate(records,1):
        source = [report] if mode=="single" else [r["observation"] for r in report["epochs"]]
        for epoch,r in enumerate(source,1):
            admitted=r["observation_started_at"] is not None
            target=r["requested_seconds"]*NS
            elapsed=r["observation_elapsed_ns"]
            maximum=r["requested_max_trades"]
            n=len(r["trades"])
            counts={s:sum(x["trade"]["symbol"]==s for x in r["trades"]) for s in collection.SCOPE}
            support=("not_admitted" if not admitted else "no_rows" if not n else
                     "all_symbols" if all(counts.values()) else "partial_scope")
            rows.append(dict(collection=ordinal,epoch=epoch,mode=mode,admitted=admitted,
                stop=r["stop"],symbol_support=support,
                positive_observation=support=="all_symbols" and r["stop"]["reason"] in ("duration_limit","count_limit"),
                requested_observation_ns=target,requested_rows=maximum,
                recorded_rows_including_repeats=n,recorded_observation_ns=elapsed,
                recorded_within_nominal_budget_ns=min(elapsed,target) if admitted else None,
                unused_admitted_nominal_budget_ns=max(target-elapsed,0) if admitted else None,
                recorded_over_nominal_budget_ns=max(elapsed-target,0) if admitted else None,
                unused_admitted_row_capacity=maximum-n if admitted else None,
                elapsed_class="not_admitted" if not admitted else
                    ("below" if elapsed<target else "at" if elapsed==target else "above"),
                row_capacity_class="not_admitted" if not admitted else "at" if n==maximum else "below",
                recorded_symbol_counts=counts))
    return rows


METRICS=("recorded_observation_ns","recorded_within_nominal_budget_ns",
         "unused_admitted_nominal_budget_ns","recorded_over_nominal_budget_ns",
         "recorded_rows_including_repeats","unused_admitted_row_capacity")


def oracle_support(rows):
    admitted=[r for r in rows if r["admitted"]]
    refused=[r for r in rows if not r["admitted"]]
    return {
        "recorded_epochs":len(rows),"recorded_admitted_epochs":len(admitted),
        "recorded_refused_epochs":len(refused),
        "positive_observations":sum(r["positive_observation"] for r in rows),
        "requested_observation_ns":sum(r["requested_observation_ns"] for r in rows),
        "requested_rows":sum(r["requested_rows"] for r in rows),
        **{k:stats([r[k] for r in admitted]) for k in METRICS},
        "refused_nominal_budget_ns":sum(r["requested_observation_ns"] for r in refused),
        "refused_row_capacity":sum(r["requested_rows"] for r in refused),
        "elapsed_class_counts":{k:sum(r["elapsed_class"]==k for r in rows) for k in budget.TIME_CLASSES},
        "row_capacity_class_counts":{k:sum(r["row_capacity_class"]==k for r in rows)
                                     for k in budget.CAPACITY_CLASSES},
        "joint_budget_classes":{a:{b:sum(r["elapsed_class"]==a and r["row_capacity_class"]==b for r in rows)
                                  for b in budget.CAPACITY_CLASSES} for a in budget.TIME_CLASSES},
        "recorded_symbol_counts":{s:sum(r["recorded_symbol_counts"][s] for r in rows)
                                   for s in collection.SCOPE},
    }


def oracle_reserved(records,rows,ordinals):
    slots=missing=seconds=unstarted=capacity=unstarted_rows=0
    for ordinal in ordinals:
        mode,report,_,_=records[ordinal-1]
        if mode=="single":
            maximum=1
            started=1
            first=report
        else:
            maximum=report["max_epochs"]
            started=len(report["epochs"])
            first=report["epochs"][0]["observation"]
        duration=first["requested_seconds"]*NS
        count=first["requested_max_trades"]
        slots+=maximum
        missing+=maximum-started
        seconds+=maximum*duration
        unstarted+=(maximum-started)*duration
        capacity+=maximum*count
        unstarted_rows+=(maximum-started)*count
    return dict(reserved_epochs=slots,unstarted_epochs=missing,reserved_nominal_budget_ns=seconds,
                unstarted_nominal_budget_ns=unstarted,reserved_row_capacity=capacity,
                unstarted_row_capacity=unstarted_rows,
                recorded_epoch_support=oracle_support([r for r in rows if r["collection"] in ordinals]))


def oracle(records):
    rows=oracle_rows(records)
    ordinals=list(range(1,len(records)+1))
    return {
        "all_selected_collections":oracle_reserved(records,rows,ordinals),
        "collections_by_selection":[{"collection":i,"mode":records[i-1][0],**oracle_reserved(records,rows,[i])}
                                     for i in ordinals],
        "epochs_by_selection":rows,
        "by_mode":{mode:oracle_reserved(records,rows,[i for i in ordinals if records[i-1][0]==mode])
                   for mode in budget.MODES},
        "by_stop_reason":{k:oracle_support([r for r in rows if r["stop"]["reason"]==k]) for k in budget.STOPS},
        "by_symbol_support":{k:oracle_support([r for r in rows if r["symbol_support"]==k])
                             for k in ("not_admitted","no_rows","partial_scope","all_symbols")},
        **dict.fromkeys(budget.CLAIMS,False),
    }


class BudgetTests(unittest.TestCase):
    def test_every_admitted_joint_class_and_refusal(self):
        rows=[]
        for elapsed,n in product((2*NS-1,2*NS,2*NS+1),(1,4)):
            reason="count_limit" if n==4 else "stream_failure"
            report=observation(reason,elapsed,n)
            rows.append(budget.normalized(1,len(rows)+1,"single",(2,4),*prepared(report)))
        rows.append(budget.normalized(1,7,"single",(2,4),
                                     *prepared(observation("admission_failure",0,0))))
        actual=budget.epoch_support(rows)
        self.assertEqual(actual,oracle_support(rows))
        self.assertEqual(actual["joint_budget_classes"],{
            "not_admitted":{"not_admitted":1,"below":0,"at":0},
            **{k:{"not_admitted":0,"below":1,"at":1} for k in ("below","at","above")}})

    def test_zero_observed_time_not_same_as_refusal(self):
        report=observation("stream_failure",0,0)
        refused=observation("admission_failure",0,0)
        rows=[budget.normalized(1,i,"single",(2,4),*prepared(r))
              for i,r in enumerate((report,refused),1)]
        self.assertEqual(rows[0]["recorded_within_nominal_budget_ns"],0)
        self.assertIsNone(rows[1]["recorded_within_nominal_budget_ns"])
        result=budget.epoch_support(rows)
        self.assertEqual(result["recorded_observation_ns"],stats([0]))
        self.assertEqual(result["unused_admitted_nominal_budget_ns"],stats([2*NS]))
        self.assertEqual(result["refused_nominal_budget_ns"],2*NS)

    def test_maximum_elapsed_retained_exactly(self):
        r=observation("duration_limit",obs.MAX_U64,0)
        row=budget.normalized(1,1,"single",(2,4),*prepared(r))
        support=budget.epoch_support([row])
        self.assertEqual(support["recorded_observation_ns"],stats([obs.MAX_U64]))
        self.assertEqual(support["recorded_over_nominal_budget_ns"],stats([obs.MAX_U64-2*NS]))

    def test_no_imputation_after_early_count_limit(self):
        row=budget.normalized(1,1,"single",(2,4),*prepared(fixtures.fixture()))
        support=budget.epoch_support([row])
        self.assertEqual(support["recorded_rows_including_repeats"],stats([4]))
        self.assertEqual(support["unused_admitted_row_capacity"],stats([0]))
        self.assertEqual(support["unused_admitted_nominal_budget_ns"],stats([2*NS-500]))

    def test_empty_group_has_null_extrema(self):
        actual=budget.epoch_support([])
        self.assertEqual(actual,oracle_support([]))
        for name in METRICS:
            self.assertEqual(actual[name],stats([]))

    def test_bad_independent_budget_and_observation_data_refused(self):
        record=prepared(fixtures.fixture())
        for key in ("requested_seconds","requested_max_trades","count","observation_elapsed_ns"):
            for index in (0,1):
                changed=deepcopy(record)
                changed[index][key]+=1
                with self.subTest(key=key,index=index),self.assertRaises(ValueError):
                    budget.normalized(1,1,"single",(2,4),*changed)

    def test_wrong_admission_stop_or_positive_refused(self):
        for index,key,value in ((2,"admitted",False),(1,"stop",{"reason":"duration_limit"}),
                                 (1,"recorded_normal_limit_and_all_symbols",False),
                                 (0,"observed_all_symbols",False)):
            changed=deepcopy(prepared(fixtures.fixture()))
            changed[index][key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):
                budget.normalized(1,1,"single",(2,4),*changed)

    def test_independent_symbol_counts_refused(self):
        changed=deepcopy(prepared(fixtures.fixture()))
        changed[1]["scopes"]["IBM"]["count"]=2
        with self.assertRaisesRegex(ValueError,"symbol inventory"):
            budget.normalized(1,1,"single",(2,4),*changed)

    def test_collection_add_failure_is_nonmutating(self):
        state=budget.Coverage()
        marker=collection.config("single",2,4,None)
        record=prepared(fixtures.fixture())
        for ordinal,reports in ((2,[record]),(1,[]),(1,[record,record])):
            with self.subTest(ordinal=ordinal),self.assertRaises(ValueError):
                state.add_collection(ordinal,marker,reports)
            self.assertEqual(state.rows,[])
            self.assertEqual(state.collections,[])
        state.add_collection(1,marker,[record])
        self.assertEqual(len(state.rows),1)

    def test_reserved_inventory_cannot_omit_unstarted_budget(self):
        r=budget.normalized(1,1,"single",(2,4),*prepared(fixtures.fixture()))
        slot={"reserved_epochs":2,"unstarted_epochs":1,"reserved_nominal_budget_ns":4*NS,
              "unstarted_nominal_budget_ns":0,"reserved_row_capacity":8,"unstarted_row_capacity":4}
        with self.assertRaisesRegex(ValueError,"reserved budget partition"):
            budget.reserved([r],[slot])


class SelectedTests(unittest.TestCase):
    def setUp(self):
        self.fixture=selected.CampaignTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)

    def test_mixed_selection_matches_full_independent_oracle(self):
        value=self.fixture.run_campaign()[FIELD]
        self.assertEqual(value,oracle(self.fixture.records))
        self.assertEqual(value["all_selected_collections"]["unstarted_epochs"],1)
        self.assertEqual(value["all_selected_collections"]["unstarted_row_capacity"],4)
        self.assertEqual(len(value["epochs_by_selection"]),3)

    def test_refusal_and_admitted_empty_distinct(self):
        self.fixture.records=[selected.refusal(),selected.single(observation("duration_limit",2*NS,0),status=1)]
        value=self.fixture.run_campaign()[FIELD]
        self.assertEqual(value,oracle(self.fixture.records))
        result=value["all_selected_collections"]["recorded_epoch_support"]
        self.assertEqual(result["recorded_rows_including_repeats"],stats([0]))
        self.assertEqual(result["refused_row_capacity"],4)

    def test_unstarted_reconnect_slots_never_invent_observations(self):
        row=retry.epoch(reason="admission_failure",failure="limit")
        reconnect_value=retry.campaign([row],"admission_refused",maximum=4)
        self.fixture.records=[("reconnect",reconnect_value,None,1),selected.single()]
        value=self.fixture.run_campaign()[FIELD]
        self.assertEqual(value,oracle(self.fixture.records))
        self.assertEqual(value["by_mode"]["reconnect"]["unstarted_epochs"],3)
        self.assertEqual(value["by_mode"]["reconnect"]["recorded_epoch_support"]["recorded_observation_ns"],stats([]))

    def test_all_stop_and_support_partitions(self):
        self.fixture.records=[selected.refusal(),
            selected.single(observation("unexpected_eof",1000,1),status=1),
            selected.single(observation("duration_limit",2*NS+1,2)),
            selected.recovered()]
        value=self.fixture.run_campaign()[FIELD]
        self.assertEqual(value,oracle(self.fixture.records))
        for reason in budget.STOPS:
            self.assertGreater(value["by_stop_reason"][reason]["recorded_epochs"],0)

    def test_exact_partition_moments_extrema_and_reservation(self):
        result=self.fixture.run_campaign()[FIELD]
        total=result["all_selected_collections"]
        actual=total["recorded_epoch_support"]
        for group in ("by_stop_reason","by_symbol_support"):
            parts=list(result[group].values())
            for name in METRICS:
                p=[x[name] for x in parts]
                for key in ("count","sum","sum_squared"):
                    self.assertEqual(actual[name][key],sum(x[key] for x in p))
                for key,fn in (("minimum",min),("maximum",max)):
                    self.assertEqual(actual[name][key],fn(x[key] for x in p if x["count"]))
        for key in ("reserved_epochs","unstarted_epochs","reserved_nominal_budget_ns",
                    "unstarted_nominal_budget_ns","reserved_row_capacity","unstarted_row_capacity"):
            self.assertEqual(total[key],sum(x[key] for x in result["by_mode"].values()))

    def test_independent_references_tampered_fail_closed(self):
        original=budget.Coverage.report
        mutations=(
            lambda a,c,refs,s,n,st:a["epochs_by_selection"][0].update(epoch=99),
            lambda a,c,refs,s,n,st:a["epochs_by_selection"][0].update(symbol_support="no_rows"),
            lambda a,c,refs,s,n,st:c["all_rows"].update(sum_observation_duration_ns=1),
            lambda a,c,refs,s,n,st:c["epochs_by_selection"][0].update(observation_elapsed_ns=1),
            lambda a,c,refs,s,n,st:refs[0].update(recorded_epoch_count=2),
            lambda a,c,refs,s,n,st:st.update(unexpected_eof=99),
        )
        for mutate in mutations:
            def corrupt(state,*args):
                args=deepcopy(args)
                mutate(*args)
                return original(state,*args)
            with self.subTest(mutate=mutate),patch.object(budget.Coverage,"report",corrupt):
                with self.assertRaises(ValueError):
                    self.fixture.run_campaign()

    def test_reserved_reference_mismatch(self):
        original=budget.Coverage.report
        def corrupt(state,a,c,refs,seconds,rows,stops):
            return original(state,a,c,refs,seconds,rows+1,stops)
        with patch.object(budget.Coverage,"report",corrupt),self.assertRaisesRegex(ValueError,"reserved capacity"):
            self.fixture.run_campaign()

    def test_late_pinned_receipt_mutation_refused(self):
        expected=self.fixture.write_selection()
        original=budget.Coverage.report
        def change(state,*args):
            result=original(state,*args)
            p=self.fixture.directory(1)/"observation.json"
            p.write_bytes(p.read_bytes()+b" ")
            return result
        with patch.object(budget.Coverage,"report",change),self.assertRaisesRegex(ValueError,"changed"):
            campaign.selected(self.fixture.root,expected)


if __name__=="__main__":
    unittest.main()
