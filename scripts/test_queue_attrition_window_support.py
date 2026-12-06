"""Independent oracle for actual observed ends of attrited queue windows."""
from copy import deepcopy
from itertools import product
import unittest

import queue_attrition_window_support as attrition
import queue_landmark_error_support as errors
import review_queue_source_crossing as crossing
import review_queue_source_landmarks as review
from test_queue_landmark_error_support import build, dist, times

A,B=review.LANDMARKS[:2]
D=B-A
FIELD="attrition_observed_window_support"
THRESHOLD="first_positive"
OUTCOMES=attrition.OUTCOMES
SIDES=attrition.SIDES


def outcome(a,b,h):
    return {(True,True):"both",(True,False):"observed_only",
            (False,True):"predicted_only",(False,False):"neither"}[
                a is not None and a<=h,b is not None and b<=h]


def timing(rows):
    pairs=[]
    bounds={key:[] for key in errors.ONE_SIDED}
    neither=0
    for a,b,h in rows:
        key=outcome(a,b,h)
        if key=="both":
            pairs.append((a,b))
        elif key=="observed_only":
            bounds[key].append(h-a)
        elif key=="predicted_only":
            bounds[key].append(h-b)
        else:
            neither+=1
    differences=[b-a for a,b in pairs]
    return {
        "matched_crossings":len(pairs),
        "matched_observed_crossing_sum_ns":sum(a for a,b in pairs),
        "matched_predicted_crossing_sum_ns":sum(b for a,b in pairs),
        "matched_predicted_minus_observed_sum_ns":sum(differences),
        "matched_absolute_error_sum_ns":sum(map(abs,differences)),
        "matched_squared_error_sum_ns2":sum(x*x for x in differences),
        "matched_error_magnitude_by_direction":{
            "observed_earlier":dist([d for d in differences if d>0]),
            "predicted_earlier":dist([-d for d in differences if d<0]),
            "same_timestamp":dist([d for d in differences if d==0]),
        },
        "one_sided_censored_lower_bound_magnitude":{k:dist(v) for k,v in bounds.items()},
        "neither_crossed":neither,
    }


def cell(rows,earlier):
    new={}
    for i,side in enumerate(SIDES):
        crossed=[(row[i]-earlier,row[2]-row[i]) for row in rows
                 if row[i] is not None and row[i]>earlier]
        new[side]={
            "offset_after_earlier_horizon":dist([x for x,y in crossed]),
            "remaining_observed_window_after_crossing":dist([y for x,y in crossed]),
            "window_extension_for_crossing":dist([x+y for x,y in crossed]),
            "offset_times_remaining_sum_ns2":sum(x*y for x,y in crossed),
        }
    return {"selected_count":len(rows),
            "window_extension_ns":dist([d-earlier for a,b,d in rows]),
            "earlier_timing_support":timing([(a,b,earlier) for a,b,d in rows]),
            "observed_end_timing_support":timing(rows),
            "new_crossings":new}


def oracle(records,earlier=A,later=B,threshold=THRESHOLD):
    rows=[(a[threshold],b[threshold],d) for a,b,d in records if earlier<=d<later]
    return {"excluded_samples":len(rows),
            "window_extension_ns":dist([d-earlier for a,b,d in rows]),
            "observed_end_outcomes":{k:sum(outcome(a,b,d)==k for a,b,d in rows) for k in OUTCOMES},
            "observed_end_timing_support":timing(rows),
            "by_earlier_and_observed_end_outcome":{
                x:{y:cell([r for r in rows if outcome(r[0],r[1],earlier)==x and outcome(*r)==y],earlier)
                   for y in OUTCOMES if (x,y) in attrition.CELLS} for x in OUTCOMES},
            "later_landmark_outcome_inferred":False,
            "observed_end_is_fixed_later_landmark":False}


def pair(a,b,d=B-1):
    return times(a),times(b),d


def at(c,index=0,threshold=THRESHOLD):
    return c.report()["adjacent_horizon_support"][index]["thresholds"][threshold][FIELD]


class WindowTests(unittest.TestCase):
    def test_empty_support_has_no_fabricated_extrema(self):
        self.assertEqual(at(build()),oracle([]))
        self.assertIsNone(at(build())["window_extension_ns"]["minimum_ns"])

    def test_exact_earlier_end_is_real_zero_extension(self):
        rows=[pair(A,None,A),pair(None,None,A)]
        result=at(build(*rows))
        self.assertEqual(result,oracle(rows))
        self.assertEqual(result["window_extension_ns"],dist([0,0]))
        self.assertEqual(result["observed_end_timing_support"]["one_sided_censored_lower_bound_magnitude"]["observed_only"],dist([0]))

    def test_later_boundary_is_not_attrition(self):
        rows=[pair(A,B,B),pair(A,B,B+1),pair(A-1,None,A-1)]
        self.assertEqual(at(build(*rows)),oracle([]))

    def test_all_monotone_cells_against_oracle(self):
        rows=[pair(a,b) for a,b in product((None,1,A,A+1,B-1),repeat=2)]
        result=at(build(*rows))
        self.assertEqual(result,oracle(rows))
        for a,b in attrition.CELLS:
            self.assertGreater(result["by_earlier_and_observed_end_outcome"][a][b]["selected_count"],0)

    def test_earlier_matched_error_does_not_change_at_variable_end(self):
        rows=[pair(1,A,A),pair(A,1,B-1),pair(A,A,A+7)]
        result=at(build(*rows))["by_earlier_and_observed_end_outcome"]["both"]["both"]
        self.assertEqual(result["earlier_timing_support"],result["observed_end_timing_support"])

    def test_newly_matched_from_one_sided_preserves_direction(self):
        rows=[pair(A,A+1,A+1),pair(1,B-1,B-1),pair(A+1,A,A+1)]
        result=at(build(*rows))
        self.assertEqual(result,oracle(rows))
        cell=result["by_earlier_and_observed_end_outcome"]["observed_only"]["both"]
        self.assertEqual(cell["observed_end_timing_support"]["matched_error_magnitude_by_direction"]["observed_earlier"],dist([1,B-2]))
        self.assertEqual(cell["new_crossings"]["predicted"]["remaining_observed_window_after_crossing"],dist([0,0]))

    def test_neither_to_both_includes_equal_and_both_directions(self):
        rows=[pair(A+1,A+1,A+1),pair(A+1,A+2,A+5),pair(A+2,A+1,A+2)]
        result=at(build(*rows))
        self.assertEqual(result,oracle(rows))
        cell=result["by_earlier_and_observed_end_outcome"]["neither"]["both"]
        self.assertEqual(cell["observed_end_timing_support"]["matched_error_magnitude_by_direction"],
                         {"observed_earlier":dist([1]),"predicted_earlier":dist([1]),"same_timestamp":dist([0])})

    def test_persisting_one_sided_bound_uses_actual_end_not_later_horizon(self):
        rows=[pair(1,None,A),pair(A,None,A+1),pair(None,A,B-1)]
        result=at(build(*rows))
        self.assertEqual(result,oracle(rows))
        self.assertEqual(result["observed_end_timing_support"]["one_sided_censored_lower_bound_magnitude"],
                         {"observed_only":dist([A-1,1]),"predicted_only":dist([D-1])})

    def test_new_one_sided_crossing_at_end_has_zero_bound(self):
        rows=[pair(A+1,None,A+1),pair(None,B-1,B-1)]
        result=at(build(*rows))
        self.assertEqual(result,oracle(rows))
        for side in errors.ONE_SIDED:
            self.assertEqual(result["observed_end_timing_support"]["one_sided_censored_lower_bound_magnitude"][side],dist([0]))

    def test_exact_product_and_moment_reconciliation(self):
        rows=[pair(A+2,None,A+5),pair(A+3,None,A+10)]
        result=at(build(*rows))["by_earlier_and_observed_end_outcome"]["neither"]["observed_only"]["new_crossings"]["observed"]
        self.assertEqual(result["offset_times_remaining_sum_ns2"],27)
        self.assertEqual(result["offset_after_earlier_horizon"],dist([2,3]))
        self.assertEqual(result["remaining_observed_window_after_crossing"],dist([3,7]))
        self.assertEqual(result["window_extension_for_crossing"],dist([5,10]))

    def test_every_adjacent_horizon_and_threshold_against_oracle(self):
        rows=[]
        for h in review.LANDMARKS:
            for d in (h-1,h,h+1):
                for a,b in product((None,1,d),repeat=2):
                    rows.append((times(a,a,a),times(b,b,b),d))
        report=build(*rows).report()
        for i,(a,b) in enumerate(zip(review.LANDMARKS,review.LANDMARKS[1:])):
            for threshold in crossing.THRESHOLDS:
                with self.subTest(i=i,threshold=threshold):
                    self.assertEqual(report["adjacent_horizon_support"][i]["thresholds"][threshold][FIELD],oracle(rows,a,b,threshold))

    def test_thresholds_separate_and_no_inference_at_later_horizon(self):
        rows=[(times(1,A,A+2),times(A+1,None,None),A+3),
              (times(A+1,A+2,None),times(1,A,A+3),A+3)]
        report=build(*rows).report()
        for threshold in crossing.THRESHOLDS:
            early=report["adjacent_horizon_support"][0]["thresholds"][threshold]
            self.assertEqual(early[FIELD],oracle(rows,A,B,threshold))
            self.assertEqual(sum(early["retained_later_outcomes"].values()),0)
            self.assertFalse(early[FIELD]["later_landmark_outcome_inferred"])

    def test_sample_order_invariance(self):
        rows=[pair(A,A+1,A+2),pair(None,A,B-1),pair(A+3,A+2,A+3)]
        self.assertEqual(at(build(*rows)),at(build(*rows[::-1])))

    def test_minimal_adjacent_width_and_empty_new_crossings(self):
        a=attrition.Support(1,2)
        a.add(1,None,1,"observed_only")
        result=a.report({"both":0,"observed_only":1,"predicted_only":0,"neither":0},timing([(1,None,1)]),dist([0]))
        self.assertEqual(result["window_extension_ns"],dist([0]))


class ReconciliationTests(unittest.TestCase):
    def test_independent_duration_mismatch_refused(self):
        c=build(pair(A,None,A+3))
        c.adjacent[0].attrition_extension.total+=1
        with self.assertRaises(ValueError):
            c.report()

    def test_independent_earlier_timing_mismatch_refused(self):
        a=attrition.Support(A,B)
        a.add(1,None,A+3,"observed_only")
        with self.assertRaisesRegex(ValueError,"partition"):
            a.report({"both":0,"observed_only":1,"predicted_only":0,"neither":0},
                     timing([(2,None,A)]),dist([3]))

    def test_independent_observed_end_timing_mismatch_refused(self):
        c=build(pair(A+1,None,A+3))
        s=c.adjacent[0].attrition_windows[THRESHOLD]
        s.end.bounds["observed_only"]=errors.Magnitudes()
        s.end.bounds["observed_only"].add(1)
        with self.assertRaisesRegex(ValueError,"partition"):
            c.report()

    def test_rebuilt_wrong_new_crossing_product_refused(self):
        c=build(pair(A+1,None,A+3))
        cell=c.adjacent[0].attrition_windows[THRESHOLD].cells["neither","observed_only"]
        cell.new_product["observed"]=1
        with self.assertRaisesRegex(ValueError,"extension mismatch"):
            c.report()

    def test_invalid_duration_crossing_and_earlier_class_nonmutating(self):
        s=attrition.Support(A,B)
        for args in ((1,None,A-1,"observed_only"),(1,None,B,"observed_only"),
                     (A+1,None,A,"neither"),(True,None,A,"observed_only"),
                     (1,None,A,"neither"),(None,None,True,"neither")):
            with self.subTest(args=args),self.assertRaises(ValueError):
                s.add(*args)
            self.assertEqual(s.report(dict.fromkeys(OUTCOMES,0),timing([]),dist([])),oracle([]))

    def test_variable_boundary_does_not_use_future_crossings(self):
        s=errors.Support(B)
        s.add_at(A,A+2,A+1)
        self.assertEqual(s.report({"both":0,"observed_only":1,"predicted_only":0,"neither":0}),
                         timing([(A,A+2,A+1)]))
        for h in (0,B+1,True,None):
            with self.subTest(h=h),self.assertRaises(ValueError):
                s.add_at(A,None,h)

    def test_side_partition_moments_and_extrema(self):
        rows=[pair(A+1,None,A+5),pair(A+2,None,A+6),pair(None,A+3,A+4),
              pair(A,A+1,A+1),pair(1,1,A),pair(None,None,A+2)]
        total=build(*rows).report()
        groups=[build(*rows[::2]).report(),build(*rows[1::2]).report()]
        review.reconcile(total,groups)
        for field in errors.FIELDS:
            bad=deepcopy(total)
            cell=bad["adjacent_horizon_support"][0]["thresholds"][THRESHOLD][FIELD]["by_earlier_and_observed_end_outcome"]["neither"]["observed_only"]
            cell["new_crossings"]["observed"]["offset_after_earlier_horizon"][field]+=1
            with self.subTest(field=field),self.assertRaisesRegex(ValueError,"partition"):
                review.reconcile(bad,groups)

    def test_side_partition_cross_product_and_claims(self):
        rows=[pair(A+1,None,A+5),pair(A+2,None,A+6)]
        total=build(*rows).report()
        groups=[build(*rows[:1]).report(),build(*rows[1:]).report()]
        for key in ("later_landmark_outcome_inferred","observed_end_is_fixed_later_landmark"):
            bad=deepcopy(total)
            bad["adjacent_horizon_support"][0]["thresholds"][THRESHOLD][FIELD][key]=True
            with self.subTest(key=key),self.assertRaisesRegex(ValueError,"claim"):
                review.reconcile(bad,groups)
        bad=deepcopy(total)
        bad["adjacent_horizon_support"][0]["thresholds"][THRESHOLD][FIELD]["by_earlier_and_observed_end_outcome"]["neither"]["observed_only"]["new_crossings"]["observed"]["offset_times_remaining_sum_ns2"]+=1
        with self.assertRaisesRegex(ValueError,"partition product"):
            review.reconcile(bad,groups)


if __name__=="__main__":
    unittest.main()
