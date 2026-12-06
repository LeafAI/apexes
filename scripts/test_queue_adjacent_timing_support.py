"""Exact retained/excluded timing support and newly matched decomposition."""
from copy import deepcopy
import itertools
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import queue_adjacent_timing_support as transitions
import queue_landmark_error_support as errors
import review_queue_source_landmarks as review
import review_queue_source_crossing as crossing
import review_queue_source_closure as closure
import test_review_queue_source_closure as fixtures
from test_qualify_queue_calibration import FIXTURE, fixture_report
from test_queue_landmark_error_support import build, dist, times

A, B = review.LANDMARKS[:2]
THRESHOLD = "first_positive"
FIELD = "timing_transition_support"
EARLY = "earlier_retained_timing_support"
LOST = "earlier_excluded_timing_support"
NEW = "later_newly_matched_by_earlier_outcome"


def at(cohort, index=0, threshold=THRESHOLD):
    return cohort.report()["adjacent_horizon_support"][index]["thresholds"][threshold][FIELD]


def matched_oracle(pairs):
    signed = [b-a for a,b in pairs]
    return {
        "matched_crossings":len(pairs),
        "matched_observed_crossing_sum_ns":sum(a for a,b in pairs),
        "matched_predicted_crossing_sum_ns":sum(b for a,b in pairs),
        "matched_predicted_minus_observed_sum_ns":sum(signed),
        "matched_absolute_error_sum_ns":sum(map(abs,signed)),
        "matched_squared_error_sum_ns2":sum(d*d for d in signed),
        "matched_error_magnitude_by_direction":{
            "observed_earlier":dist([d for d in signed if d>0]),
            "predicted_earlier":dist([-d for d in signed if d<0]),
            "same_timestamp":dist([0 for d in signed if not d]),
        },
    }


def early_outcome(a,b,h):
    return {(True,True):"both",(True,False):"observed_only",
            (False,True):"predicted_only",(False,False):"neither"}[
                a is not None and a<=h,b is not None and b<=h]


def earlier_oracle(pairs,h):
    matched=[]
    observed=[]
    predicted=[]
    neither=0
    for a,b in pairs:
        kind=early_outcome(a,b,h)
        if kind=="both":
            matched.append((a,b))
        elif kind=="observed_only":
            observed.append(h-a)
        elif kind=="predicted_only":
            predicted.append(h-b)
        else:
            neither+=1
    return {**matched_oracle(matched),
            "one_sided_censored_lower_bound_magnitude":{
                "observed_only":dist(observed),"predicted_only":dist(predicted)},
            "neither_crossed":neither}


def oracle(records, earlier, later, threshold):
    retained=[]
    excluded=[]
    newly={key:[] for key in transitions.NEW_MATCHED}
    for observed,predicted,duration in records:
        if duration<earlier:
            continue
        a,b=observed[threshold],predicted[threshold]
        if duration<later:
            excluded.append((a,b))
            continue
        retained.append((a,b))
        kind=early_outcome(a,b,earlier)
        if kind!="both" and early_outcome(a,b,later)=="both":
            newly[kind].append((a,b))
    return {EARLY:earlier_oracle(retained,earlier),
            LOST:earlier_oracle(excluded,earlier),
            NEW:{key:matched_oracle(pairs) for key,pairs in newly.items()},
            "already_matched_error_is_unchanged":True}


class TransitionTests(unittest.TestCase):
    def test_empty_cohort_has_no_fabricated_errors(self):
        result=at(build())
        self.assertEqual(result,oracle([],A,B,THRESHOLD))
        self.assertEqual(result[EARLY]["matched_crossings"],0)
        for group in result[NEW].values():
            self.assertIsNone(group["matched_error_magnitude_by_direction"]["same_timestamp"]["maximum_ns"])

    def test_existing_matched_error_is_retained_not_recounted_as_new(self):
        records=[(times(1),times(A),B)]
        result=at(build(*records))
        self.assertEqual(result[EARLY]["matched_predicted_minus_observed_sum_ns"],A-1)
        self.assertEqual(result[EARLY]["matched_squared_error_sum_ns2"],(A-1)**2)
        self.assertEqual(sum(group["matched_crossings"] for group in result[NEW].values()),0)
        self.assertEqual(result,oracle(records,A,B,THRESHOLD))

    def test_matched_attrition_can_change_mean_without_model_change(self):
        records=[(times(1),times(A),A),
                 (times(A),times(A),B),
                 (times(A-1),times(A),B)]
        cohort=build(*records)
        result=at(cohort)
        self.assertEqual(result[LOST]["matched_absolute_error_sum_ns"],A-1)
        self.assertEqual(result[EARLY]["matched_absolute_error_sum_ns"],1)
        self.assertEqual(result[EARLY]["matched_crossings"],2)
        later=cohort.report()["landmarks"][1]["thresholds"][THRESHOLD]["timing_error_support"]
        self.assertEqual(later["matched_absolute_error_sum_ns"],1)
        self.assertEqual(result,oracle(records,A,B,THRESHOLD))

    def test_newly_matched_observed_only_has_positive_signed_error(self):
        records=[(times(A),times(A+1),B),(times(1),times(B),B)]
        result=at(build(*records))
        self.assertEqual(result[NEW]["observed_only"],matched_oracle([(A,A+1),(1,B)]))
        self.assertEqual(result[EARLY]["one_sided_censored_lower_bound_magnitude"]["observed_only"],
                         dist([0,A-1]))

    def test_newly_matched_predicted_only_has_negative_signed_error(self):
        records=[(times(A+1),times(A),B),(times(B),times(1),B)]
        result=at(build(*records))
        self.assertEqual(result[NEW]["predicted_only"],matched_oracle([(A+1,A),(B,1)]))
        self.assertEqual(result[EARLY]["one_sided_censored_lower_bound_magnitude"]["predicted_only"],
                         dist([0,A-1]))

    def test_newly_matched_neither_all_three_signs(self):
        pairs=[(A+1,A+2),(A+2,A+1),(B,B)]
        records=[(times(a),times(b),B) for a,b in pairs]
        result=at(build(*records))
        self.assertEqual(result[EARLY]["neither_crossed"],3)
        self.assertEqual(result[NEW]["neither"],matched_oracle(pairs))

    def test_short_window_after_earlier_horizon_never_produces_later_error(self):
        records=[(times(A+1),times(A+2),B-1),
                 (times(1),times(A+1),B-1)]
        result=at(build(*records))
        self.assertEqual(result[LOST]["neither_crossed"],1)
        self.assertEqual(result[LOST]["one_sided_censored_lower_bound_magnitude"]["observed_only"],
                         dist([A-1]))
        self.assertEqual(sum(group["matched_crossings"] for group in result[NEW].values()),0)

    def test_excluded_before_earlier_even_when_crossed(self):
        records=[(times(1),times(1),A-1)]
        self.assertEqual(at(build(*records)),at(build()))

    def test_one_sided_persists_without_imputed_matched_error(self):
        records=[(times(1),times(),B),
                 (times(),times(A),B),
                 (times(B),times(B+1),B+1)]
        result=at(build(*records))
        self.assertEqual(sum(group["matched_crossings"] for group in result[NEW].values()),0)
        self.assertEqual(result,oracle(records,A,B,THRESHOLD))

    def test_crossing_after_later_horizon_not_used(self):
        a=at(build((times(A),times(B+1),B+1)))
        b=at(build((times(A),times(),B+1)))
        self.assertEqual(a,b)

    def test_exact_later_boundary_included(self):
        result=at(build((times(A),times(B),B)))
        self.assertEqual(result[NEW]["observed_only"]["matched_crossings"],1)
        self.assertEqual(result[NEW]["observed_only"]["matched_predicted_minus_observed_sum_ns"],B-A)

    def test_every_threshold_separate_support(self):
        records=[(times(1,A,A+1),times(1,A+1,B),B)]
        cohort=build(*records)
        self.assertEqual(at(cohort)[EARLY]["matched_crossings"],1)
        self.assertEqual(at(cohort,threshold="half_order")[NEW]["observed_only"]["matched_crossings"],1)
        self.assertEqual(at(cohort,threshold="full_order")[NEW]["neither"]["matched_crossings"],1)
        for threshold in crossing.THRESHOLDS:
            self.assertEqual(at(cohort,threshold=threshold),oracle(records,A,B,threshold))

    def test_all_horizon_and_duration_boundaries_against_independent_oracle(self):
        records=[]
        for h in review.LANDMARKS:
            for duration in (h-1,h,h+1):
                for a,b in itertools.product((None,1,duration),repeat=2):
                    records.append((times(a,a,a),times(b,b,b),duration))
        result=build(*records).report()
        for i,(a,b) in enumerate(zip(review.LANDMARKS,review.LANDMARKS[1:])):
            for threshold in crossing.THRESHOLDS:
                actual=result["adjacent_horizon_support"][i]["thresholds"][threshold][FIELD]
                self.assertEqual(actual,oracle(records,a,b,threshold))

    def test_invalid_horizon_types_refused(self):
        for a,b in ((0,1),(1,1),(2,1),(True,2),(1,2.0)):
            with self.subTest(a=a,b=b),self.assertRaises(ValueError):
                transitions.TimingTransition(a,b)

    def test_invalid_classification_nonmutating(self):
        s=transitions.TimingTransition(A,B)
        for a,b,retained,before,after in [
            (1,2,True,"neither","both"),
            (1,2,True,"both","observed_only"),
            (1,2,False,"both","both"),
            (1,2,True,"both",None),
            (1,2,1,"both","both"),
            (True,2,True,"both","both"),
            (1,0,True,"both","both"),
            (1,2,False,"invalid",None),
        ]:
            with self.subTest(before=before,after=after),self.assertRaises(ValueError):
                s.add(a,b,retained,before,after)
            self.assertEqual(sum(s.retained.counts.values()),0)
            self.assertEqual(sum(s.excluded.counts.values()),0)
            self.assertEqual(sum(sum(g.counts.values()) for g in s.newly.values()),0)


class ReconciliationTests(unittest.TestCase):
    def sample(self):
        return [(times(1),times(2),B),
                (times(A),times(A+1),B),
                (times(A+1),times(A),B),
                (times(A+1),times(B),B),
                (times(1),times(4),A),
                (times(1),times(),A),
                (times(),times(2),B),
                (times(),times(),B)]

    def test_partition_reconciliation_exact_for_every_group(self):
        records=self.sample()
        total=build(*records).report()
        groups=[build(*records[::2]).report(),build(*records[1::2]).report()]
        review.reconcile(total,groups)
        for field in (EARLY,LOST):
            for key in (*errors.MATCHED_FIELDS,"neither_crossed"):
                bad=deepcopy(total)
                bad["adjacent_horizon_support"][0]["thresholds"][THRESHOLD][FIELD][field][key]+=1
                with self.subTest(field=field,key=key),self.assertRaisesRegex(ValueError,"timing partition"):
                    review.reconcile(bad,groups)

    def test_partition_reconciles_newly_matched_moments_and_extrema(self):
        records=self.sample()
        total=build(*records).report()
        groups=[build(*records[:4]).report(),build(*records[4:]).report()]
        for before,direction in (("observed_only","observed_earlier"),
                                  ("predicted_only","predicted_earlier"),
                                  ("neither","observed_earlier")):
            for key in errors.FIELDS:
                bad=deepcopy(total)
                value=bad["adjacent_horizon_support"][0]["thresholds"][THRESHOLD][FIELD][NEW][before]
                value["matched_error_magnitude_by_direction"][direction][key]+=1
                with self.subTest(before=before,key=key),self.assertRaisesRegex(ValueError,"timing partition"):
                    review.reconcile(bad,groups)

    def test_partition_reconciles_excluded_censored_extrema(self):
        records=self.sample()
        total=build(*records).report()
        groups=[build(*records[:4]).report(),build(*records[4:]).report()]
        for key in errors.FIELDS:
            bad=deepcopy(total)
            value=bad["adjacent_horizon_support"][0]["thresholds"][THRESHOLD][FIELD][LOST]
            value["one_sided_censored_lower_bound_magnitude"]["observed_only"][key]+=1
            with self.subTest(key=key),self.assertRaisesRegex(ValueError,"timing partition"):
                review.reconcile(bad,groups)

    def test_independently_accumulated_earlier_and_later_landmark_stats_checked(self):
        c=build(*self.sample())
        earlier,later=[p.report(c.samples) for p in c.landmarks[:2]]
        for target in (earlier,later):
            bad=deepcopy(target)
            bad["thresholds"][THRESHOLD]["timing_error_support"]["matched_absolute_error_sum_ns"]+=1
            with self.assertRaisesRegex(ValueError,"timing partition"):
                c.adjacent[0].report(bad if target is earlier else earlier,
                                     bad if target is later else later)

    def test_wrong_newly_matched_direction_refused(self):
        c=build((times(A),times(A+1),B))
        s=c.adjacent[0].timing[THRESHOLD]
        wrong=errors.Support(B)
        wrong.add(A+1,A)
        s.newly["observed_only"]=wrong
        with self.assertRaisesRegex(ValueError,"newly matched timing direction"):
            c.report()

    def test_one_sided_new_crossing_must_be_after_earlier(self):
        c=build((times(A),times(A+1),B))
        s=c.adjacent[0].timing[THRESHOLD]
        wrong=errors.Support(B)
        wrong.add(A-1,A)
        s.newly["observed_only"]=wrong
        with self.assertRaisesRegex(ValueError,"one-sided crossing boundary"):
            c.report()

    def test_neither_new_crossings_must_both_be_after_earlier(self):
        c=build((times(A+1),times(B),B))
        s=c.adjacent[0].timing[THRESHOLD]
        wrong=errors.Support(B)
        wrong.add(A,B)
        s.newly["neither"]=wrong
        with self.assertRaisesRegex(ValueError,"neither crossing boundary"):
            c.report()

    def test_newly_matched_count_reconciles_transition_cell(self):
        c=build((times(A),times(A+1),B))
        s=c.adjacent[0].timing[THRESHOLD]
        s.newly["observed_only"]=errors.Support(B)
        with self.assertRaisesRegex(ValueError,"timing support outcome"):
            c.report()

    def test_retained_error_assertion_exact_boolean(self):
        records=self.sample()
        total=build(*records).report()
        total["adjacent_horizon_support"][0]["thresholds"][THRESHOLD][FIELD][
            "already_matched_error_is_unchanged"]=1
        with self.assertRaisesRegex(ValueError,"retained matched timing"):
            review.reconcile(total,[build(*records).report()])


class SourceTests(unittest.TestCase):
    def setUp(self):
        self.inputs=json.loads(FIXTURE.read_bytes())
        self.report=fixture_report(self.inputs)
        self.market,self.orders=fixtures.receipts(self.inputs)

    def test_frozen_factor_and_no_additional_scan(self):
        closure.reconcile(self.inputs,self.report,self.market,self.orders)
        with patch.object(crossing,"crossing_times",wraps=crossing.crossing_times) as spy:
            r=review.diagnostics(self.inputs,self.report,self.market,self.orders)
        self.assertEqual(spy.call_count,len(self.inputs["observations"]))
        self.assertFalse(r["changing_cohort_error_difference_is_model_improvement"])
        self.assertFalse(r["censored_lower_bounds_are_exact_errors"])
        self.assertEqual(len({call.args[-1] for call in spy.call_args_list}),1)
        for partition in r["partitions"].values():
            review.reconcile(partition["overall"],list(partition["passive_side"].values()))
        encoded=json.dumps(r)
        for row in self.inputs["observations"]:
            self.assertNotIn(json.dumps(row["order_id"]),encoded)
            self.assertNotIn(row["accepted_at"],encoded)


class SelectedTests(unittest.TestCase):
    def setUp(self):
        fixtures.SelectionTests.setUp(self)

    def write_marker(self):
        return fixtures.SelectionTests.write_marker(self)

    def test_selected_cli_reproducible_and_claim_ceiling(self):
        result=review.review(self.root,self.digest)
        self.assertEqual(result,review.review(self.root,self.digest))
        self.assertTrue(result["selected_bytes_verified"])
        self.assertFalse(result["changing_cohort_error_difference_is_model_improvement"])
        cli=subprocess.run([sys.executable,"-B",str(Path(review.__file__)),str(self.root),
                            "--sha256",self.digest],capture_output=True,check=True,timeout=15)
        self.assertEqual(json.loads(cli.stdout),result)

    def test_selected_mutation_during_transition_reconciliation_refused(self):
        original=transitions.reconcile
        path=self.root/"orders.json"
        raw=path.read_bytes()
        def mutate(*args):
            original(*args)
            path.write_bytes(raw+b" ")
        with patch.object(transitions,"reconcile",mutate),self.assertRaises(ValueError):
            review.review(self.root,self.digest)


if __name__=="__main__":
    unittest.main()
