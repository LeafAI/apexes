"""Selected fixed-horizon matched errors and censored timing bounds."""
from copy import deepcopy
import itertools
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import queue_landmark_error_support as errors
import review_queue_source_landmarks as review
import review_queue_source_crossing as crossing
import review_queue_source_closure as closure
import test_review_queue_source_closure as fixtures
from test_qualify_queue_calibration import FIXTURE, fixture_report

A,B=review.LANDMARKS[:2]
THRESHOLDS=crossing.THRESHOLDS


def times(first=None,half=None,full=None):
    return dict(zip(THRESHOLDS,(first,half,full)))


def build(*records):
    cohort=review.Cohort()
    for row in records:
        cohort.add(*row)
    return cohort


def report_at(cohort,index=0,threshold="first_positive"):
    return cohort.report()["landmarks"][index]["thresholds"][threshold]["timing_error_support"]


def dist(values):
    """Independent exact oracle, including empty extrema."""
    return {"count":len(values),"sum_ns":sum(values),
            "sum_squared_ns2":sum(x*x for x in values),
            "minimum_ns":min(values,default=None),"maximum_ns":max(values,default=None)}


class MagnitudeTests(unittest.TestCase):
    def test_exact_moments_large_integer_values(self):
        values=[0,1,10**20,10**20+1]
        m=errors.Magnitudes()
        for v in values:
            m.add(v)
        self.assertEqual(m.report(4,10**20+1),dist(values))

    def test_empty_and_observed_zero_are_distinct(self):
        m=errors.Magnitudes()
        self.assertEqual(m.report(0,0),dist([]))
        m.add(0)
        self.assertEqual(m.report(1,0),dist([0]))

    def test_invalid_magnitude_is_nonmutating(self):
        m=errors.Magnitudes()
        m.add(3)
        before=m.report(1,3)
        for value in (-1,True,0.5,"1",None):
            with self.subTest(value=value),self.assertRaises(ValueError):
                m.add(value)
            self.assertEqual(m.report(1,3),before)

    def test_moment_bounds_and_inventory_refused(self):
        for mutate in (
            lambda m:setattr(m,"count",True),
            lambda m:setattr(m,"count",2),
            lambda m:setattr(m,"total",-1),
            lambda m:setattr(m,"squares",0),
            lambda m:setattr(m,"squares",10**10),
            lambda m:setattr(m,"minimum",5),
            lambda m:setattr(m,"maximum",None),
            lambda m:setattr(m,"total",1),
        ):
            m=errors.Magnitudes()
            m.add(3)
            with self.subTest(mutate=mutate),self.assertRaises(ValueError):
                mutate(m)
                m.report(1,3)

    def test_invented_empty_extrema_refused(self):
        m=errors.Magnitudes()
        m.minimum=0
        with self.assertRaises(ValueError):
            m.report(0,3)

    def test_distribution_partition_extrema_and_moments(self):
        parts=[dist([0,4]),dist([]),dist([1,2,8])]
        total=dist([0,4,1,2,8])
        errors.reconcile_distribution(total,parts)
        for key in total:
            wrong=dict(total)
            wrong[key]+=1
            with self.subTest(key=key),self.assertRaises(ValueError):
                errors.reconcile_distribution(wrong,parts)


class SupportTests(unittest.TestCase):
    def test_invalid_horizon(self):
        for horizon in (True,0,-1,1.5):
            with self.assertRaises(ValueError):
                errors.Support(horizon)

    def test_invalid_pair_is_nonmutating(self):
        s=errors.Support(10)
        empty=dict.fromkeys(review.OUTCOMES,0)
        initial=s.report(empty)
        for bad in (-1,0,True,2.5,"1"):
            for pair in ((bad,1),(1,bad)):
                with self.assertRaises(ValueError):
                    s.add(*pair)
                self.assertEqual(s.report(empty),initial)

    def test_matched_sign_convention_and_exact_moments(self):
        records=[(times(1),times(4),A),(times(5),times(2),A),
                 (times(6),times(6),A),(times(1),times(9),A)]
        v=report_at(build(*records))
        self.assertEqual(v["matched_crossings"],4)
        self.assertEqual(v["matched_observed_crossing_sum_ns"],13)
        self.assertEqual(v["matched_predicted_crossing_sum_ns"],21)
        self.assertEqual(v["matched_predicted_minus_observed_sum_ns"],8)
        self.assertEqual(v["matched_absolute_error_sum_ns"],14)
        self.assertEqual(v["matched_squared_error_sum_ns2"],82)
        self.assertEqual(v["matched_error_magnitude_by_direction"],
                         {"observed_earlier":dist([3,8]),"predicted_earlier":dist([3]),
                          "same_timestamp":dist([0])})

    def test_both_at_exact_horizon_are_matched_not_censored(self):
        v=report_at(build((times(A),times(A),A)))
        self.assertEqual(v["matched_crossings"],1)
        self.assertEqual(v["matched_error_magnitude_by_direction"]["same_timestamp"],dist([0]))
        self.assertEqual(v["one_sided_censored_lower_bound_magnitude"],
                         dict.fromkeys(errors.ONE_SIDED,dist([])))

    def test_one_sided_at_exact_horizon_has_zero_bound_not_zero_error(self):
        v=report_at(build((times(A),times(),A),(times(),times(A),A)))
        self.assertEqual(v["matched_crossings"],0)
        self.assertEqual(v["one_sided_censored_lower_bound_magnitude"],
                         dict.fromkeys(errors.ONE_SIDED,dist([0])))
        self.assertEqual(v["matched_error_magnitude_by_direction"],
                         dict.fromkeys(errors.DIRECTIONS,dist([])))

    def test_later_crossing_and_unreached_are_identical_at_earlier_horizon(self):
        a=build((times(2),times(A+1),B))
        b=build((times(2),times(),B))
        self.assertEqual(report_at(a),report_at(b))
        self.assertNotEqual(report_at(a,1),report_at(b,1))
        self.assertEqual(report_at(a)["one_sided_censored_lower_bound_magnitude"]["observed_only"],
                         dist([A-2]))
        self.assertEqual(report_at(a,1)["matched_crossings"],1)

    def test_one_sided_bound_increases_with_horizon_without_imputed_error(self):
        s=build((times(1),times(),B))
        for i,h in enumerate((A,B)):
            value=report_at(s,i)
            self.assertEqual(value["one_sided_censored_lower_bound_magnitude"]["observed_only"],
                             dist([h-1]))
            self.assertEqual(value["matched_crossings"],0)

    def test_short_window_excluded_even_if_both_crossed(self):
        short=build((times(1,1,1),times(1,1,1),A-1))
        self.assertEqual(report_at(short),report_at(build()))
        self.assertEqual(short.report()["landmarks"][0]["excluded_short_windows"],1)

    def test_neither_has_no_error_or_bound(self):
        v=report_at(build((times(),times(),A)))
        self.assertEqual(v["neither_crossed"],1)
        self.assertEqual(v["matched_crossings"],0)
        self.assertEqual(v["one_sided_censored_lower_bound_magnitude"],
                         dict.fromkeys(errors.ONE_SIDED,dist([])))

    def test_different_thresholds_have_different_timing_support(self):
        s=build((times(1,A,A+1),times(2,A+1,B),B))
        self.assertEqual(report_at(s)["matched_crossings"],1)
        half=report_at(s,threshold="half_order")
        self.assertEqual(half["one_sided_censored_lower_bound_magnitude"]["observed_only"],dist([0]))
        self.assertEqual(report_at(s,threshold="full_order")["neither_crossed"],1)
        self.assertEqual(report_at(s,1,"full_order")["matched_crossings"],1)

    def test_all_horizons_against_independent_oracle(self):
        records=[]
        for h in review.LANDMARKS:
            for duration in (h-1,h,h+1):
                for a,b in itertools.product((None,1,duration),repeat=2):
                    records.append((times(a,a,a),times(b,b,b),duration))
        c=build(*records)
        for index,h in enumerate(review.LANDMARKS):
            for threshold in THRESHOLDS:
                matched=[]
                bounds={k:[] for k in errors.ONE_SIDED}
                neither=0
                for observed,predicted,duration in records:
                    if duration<h:
                        continue
                    a,b=observed[threshold],predicted[threshold]
                    x=a is not None and a<=h
                    y=b is not None and b<=h
                    if x and y:
                        matched.append((a,b))
                    elif x:
                        bounds["observed_only"].append(h-a)
                    elif y:
                        bounds["predicted_only"].append(h-b)
                    else:
                        neither+=1
                v=report_at(c,index,threshold)
                ds=[b-a for a,b in matched]
                self.assertEqual(v["matched_crossings"],len(matched))
                self.assertEqual(v["matched_predicted_minus_observed_sum_ns"],sum(ds))
                self.assertEqual(v["matched_absolute_error_sum_ns"],sum(map(abs,ds)))
                self.assertEqual(v["matched_squared_error_sum_ns2"],sum(d*d for d in ds))
                self.assertEqual(v["matched_error_magnitude_by_direction"],
                                 {"observed_earlier":dist([d for d in ds if d>0]),
                                  "predicted_earlier":dist([-d for d in ds if d<0]),
                                  "same_timestamp":dist([d for d in ds if d==0])})
                self.assertEqual(v["one_sided_censored_lower_bound_magnitude"],
                                 {k:dist(x) for k,x in bounds.items()})
                self.assertEqual(v["neither_crossed"],neither)

    def test_mismatched_outcomes_and_crossing_sum_refused(self):
        s=errors.Support(10)
        s.add(1,3)
        expected={"both":1,"observed_only":0,"predicted_only":0,"neither":0}
        for wrong in (dict(expected,both=0),dict(expected,neither=1)):
            with self.assertRaises(ValueError):
                s.report(wrong)
        s.predicted_matched_sum+=1
        with self.assertRaisesRegex(ValueError,"crossing sum"):
            s.report(expected)

    def test_directional_zero_and_simultaneous_nonzero_refused(self):
        for direction,value in (("same_timestamp",1),("observed_earlier",0)):
            s=errors.Support(10)
            s.counts["both"]=1
            s.observed_matched_sum=s.predicted_matched_sum=1
            s.matched[direction].add(value)
            with self.assertRaises(ValueError):
                s.report({"both":1,"observed_only":0,"predicted_only":0,"neither":0})


class ReconciliationTests(unittest.TestCase):
    def test_partition_counts_moments_and_extrema(self):
        records=[(times(1),times(2),B),(times(4),times(),B),
                 (times(3),times(2),B),(times(),times(5),B),
                 (times(A),times(A),A),(times(),times(),B)]
        total=build(*records).report()
        groups=[build(*records[:3]).report(),build(*records[3:]).report()]
        review.reconcile(total,groups)
        field="timing_error_support"
        for key in ("matched_crossings","matched_observed_crossing_sum_ns",
                    "matched_predicted_crossing_sum_ns","matched_predicted_minus_observed_sum_ns",
                    "matched_absolute_error_sum_ns","matched_squared_error_sum_ns2","neither_crossed"):
            wrong=deepcopy(total)
            wrong["landmarks"][0]["thresholds"]["first_positive"][field][key]+=1
            with self.subTest(key=key),self.assertRaisesRegex(ValueError,"timing partition"):
                review.reconcile(wrong,groups)

    def test_partition_detects_directional_and_censored_tamper(self):
        a=build((times(1),times(2),B),(times(4),times(),B))
        b=build((times(3),times(2),B),(times(),times(5),B))
        total=build((times(1),times(2),B),(times(4),times(),B),
                    (times(3),times(2),B),(times(),times(5),B)).report()
        for field,key in (("matched_error_magnitude_by_direction","observed_earlier"),
                          ("one_sided_censored_lower_bound_magnitude","observed_only")):
            for metric in errors.FIELDS:
                wrong=deepcopy(total)
                wrong["landmarks"][0]["thresholds"]["first_positive"]["timing_error_support"][field][key][metric]+=1
                with self.subTest(field=field,metric=metric),self.assertRaisesRegex(ValueError,"timing partition"):
                    review.reconcile(wrong,[a.report(),b.report()])


class SourceTests(unittest.TestCase):
    def setUp(self):
        self.inputs=json.loads(FIXTURE.read_bytes())
        self.report=fixture_report(self.inputs)
        self.market,self.orders=fixtures.receipts(self.inputs)

    def test_selected_source_no_extra_crossing_scan(self):
        closure.reconcile(self.inputs,self.report,self.market,self.orders)
        with patch.object(crossing,"crossing_times",wraps=crossing.crossing_times) as spy:
            result=review.diagnostics(self.inputs,self.report,self.market,self.orders)
        self.assertEqual(spy.call_count,len(self.inputs["observations"]))
        self.assertFalse(result["matched_timing_errors_represent_all_samples"])
        self.assertFalse(result["censored_lower_bounds_are_exact_errors"])
        for partition in result["partitions"].values():
            review.reconcile(partition["overall"],list(partition["passive_side"].values()))
        encoded=json.dumps(result)
        for row in self.inputs["observations"]:
            self.assertNotIn(json.dumps(row["order_id"]),encoded)
            self.assertNotIn(row["accepted_at"],encoded)


class SelectedTests(unittest.TestCase):
    def setUp(self):
        fixtures.SelectionTests.setUp(self)

    def write_marker(self):
        return fixtures.SelectionTests.write_marker(self)

    def test_selected_cli_exact_deterministic_output(self):
        result=review.review(self.root,self.digest)
        self.assertEqual(result,review.review(self.root,self.digest))
        self.assertTrue(result["selected_bytes_verified"])
        self.assertFalse(result["censored_lower_bounds_are_exact_errors"])
        cli=subprocess.run([sys.executable,"-B",str(Path(review.__file__)),str(self.root),
                            "--sha256",self.digest],capture_output=True,check=True,timeout=10)
        self.assertEqual(json.loads(cli.stdout),result)

    def test_late_selected_source_mutation_refused(self):
        original=errors.reconcile
        path=self.root/"orders.json"
        raw=path.read_bytes()
        def mutate(*args):
            original(*args)
            path.write_bytes(raw+b" ")
        with patch.object(errors,"reconcile",mutate),self.assertRaises(ValueError):
            review.review(self.root,self.digest)


if __name__=="__main__":
    unittest.main()
