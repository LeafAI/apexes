"""Independent oracle for fixed-window nested threshold progression."""
from copy import deepcopy
from itertools import product
import unittest

import queue_threshold_progression_support as progression
import queue_landmark_error_support as errors
import review_queue_source_landmarks as review
from test_queue_landmark_error_support import build, dist, times
from test_queue_attrition_window_support import timing

FIELD = "threshold_progression_support"
A,B = review.LANDMARKS[:2]
STAGES = progression.STAGES
SIDES = progression.SIDES


def interval(rows):
    return {
        "lower_crossing_ns":dist([a for a,b in rows]),
        "upper_crossing_ns":dist([b for a,b in rows]),
        "interval_ns":dist([b-a for a,b in rows]),
        "lower_times_interval_sum_ns2":sum(a*(b-a) for a,b in rows),
    }


def pair(rows,lower,upper,h):
    def selected(t):
        return (t[lower],t[upper]) if t[upper] is not None and t[upper]<=h else None
    pairs=[(selected(a),selected(b)) for a,b,d in rows if d>=h]
    both=[(a,b) for a,b in pairs if a is not None and b is not None]
    diffs=[(b[1]-b[0])-(a[1]-a[0]) for a,b in both]
    return {
        "completed_interval_by_side":{
            s:interval([r[i] for r in pairs if r[i] is not None]) for i,s in enumerate(SIDES)},
        "unilateral_completed_interval_by_side":{
            s:interval([r[i] for r in pairs if r[i] is not None and r[1-i] is None]) for i,s in enumerate(SIDES)},
        "paired_completed_interval_by_side":{
            s:interval([r[i] for r in both]) for i,s in enumerate(SIDES)},
        "paired_lower_timing":errors.matched_projection(timing([(a[0],b[0],h) for a,b in both])),
        "paired_upper_timing":errors.matched_projection(timing([(a[1],b[1],h) for a,b in both])),
        "paired_interval_difference_by_direction":{
            "predicted_shorter":dist([-d for d in diffs if d<0]),
            "equal":dist([d for d in diffs if d==0]),
            "observed_shorter":dist([d for d in diffs if d>0]),
        },
        "paired_predicted_minus_observed_interval_sum_ns":sum(diffs),
        "paired_interval_product_sum_ns2":sum((a[1]-a[0])*(b[1]-b[0]) for a,b in both),
    }


def stage(value,h):
    reached=[k for k in progression.THRESHOLDS if value[k] is not None and value[k]<=h]
    return reached[-1] if reached else "none"


def oracle(rows,h):
    keys=[(stage(a,h),stage(b,h)) for a,b,d in rows if d>=h]
    return {
        "stage_order":list(STAGES),
        "stage_pair_counts":{a:{b:keys.count((a,b)) for b in STAGES} for a in STAGES},
        "adjacent_threshold_intervals":{lo+"_to_"+hi:pair(rows,lo,hi,h) for lo,hi in progression.PAIRS},
        "unobserved_crossings_imputed":False,
        "paired_intervals_represent_all_samples":False,
    }


def at(rows,index=0):
    return build(*rows).report()["landmarks"][index][FIELD]


def record(a,b,d=B):
    return times(*a),times(*b),d


class ProgressionTests(unittest.TestCase):
    def test_all_sixteen_stage_pairs(self):
        levels=[(None,None,None),(1,None,None),(1,2,None),(1,2,3)]
        rows=[record(a,b) for a,b in product(levels,repeat=2)]
        self.assertEqual(at(rows),oracle(rows,A))
        self.assertEqual(at(rows)["stage_pair_counts"],
                         {s:dict.fromkeys(STAGES,1) for s in STAGES})

    def test_empty_group_has_null_extrema(self):
        value=at([])
        self.assertEqual(value,oracle([],A))
        for pair in value["adjacent_threshold_intervals"].values():
            for side in SIDES:
                self.assertEqual(pair["completed_interval_by_side"][side]["interval_ns"],dist([]))

    def test_single_event_crosses_multiple_thresholds(self):
        rows=[record((1,1,1),(2,2,2))]
        value=at(rows)
        self.assertEqual(value,oracle(rows,A))
        for p in value["adjacent_threshold_intervals"].values():
            self.assertEqual(p["paired_interval_difference_by_direction"]["equal"],dist([0]))
            self.assertEqual(p["paired_completed_interval_by_side"]["observed"]["interval_ns"],dist([0]))

    def test_unilateral_intervals_not_matched_by_lower_crossings(self):
        rows=[record((1,4,None),(1,None,None)),record((2,None,None),(2,5,None))]
        p=at(rows)["adjacent_threshold_intervals"]["first_positive_to_half_order"]
        self.assertEqual(p["paired_upper_timing"]["matched_crossings"],0)
        for side in SIDES:
            self.assertEqual(p["unilateral_completed_interval_by_side"][side]["interval_ns"],dist([3]))
            self.assertEqual(p["paired_completed_interval_by_side"][side]["interval_ns"],dist([]))

    def test_paired_duration_difference_not_upper_timestamp_difference(self):
        rows=[record((1,5,None),(3,6,None)),record((1,3,None),(2,7,None))]
        p=at(rows)["adjacent_threshold_intervals"]["first_positive_to_half_order"]
        self.assertEqual(p["paired_interval_difference_by_direction"]["predicted_shorter"],dist([1]))
        self.assertEqual(p["paired_interval_difference_by_direction"]["observed_shorter"],dist([3]))
        self.assertEqual(p["paired_predicted_minus_observed_interval_sum_ns"],2)
        self.assertEqual(p["paired_upper_timing"]["matched_predicted_minus_observed_sum_ns"],5)
        self.assertEqual(p["paired_lower_timing"]["matched_predicted_minus_observed_sum_ns"],3)
        self.assertEqual(p["paired_interval_product_sum_ns2"],22)

    def test_future_crossings_excluded_at_earlier_landmark(self):
        rows=[record((1,A+1,B),(1,A,B))]
        early=at(rows)
        late=at(rows,1)
        self.assertEqual(early,oracle(rows,A))
        self.assertEqual(late,oracle(rows,B))
        self.assertEqual(early["stage_pair_counts"]["first_positive"]["half_order"],1)
        self.assertEqual(late["stage_pair_counts"]["full_order"]["full_order"],1)

    def test_short_windows_excluded_even_if_all_thresholds_crossed(self):
        rows=[record((1,1,1),(1,1,1),A-1),record((1,1,1),(1,1,1),A)]
        self.assertEqual(at(rows),oracle(rows,A))
        self.assertEqual(at(rows)["stage_pair_counts"]["full_order"]["full_order"],1)
        self.assertEqual(at(rows,1),oracle(rows,B))

    def test_exact_later_boundary_inclusive(self):
        rows=[record((1,A,A),(A,A,A),A)]
        self.assertEqual(at(rows),oracle(rows,A))
        p=at(rows)["adjacent_threshold_intervals"]["first_positive_to_half_order"]
        self.assertEqual(p["paired_completed_interval_by_side"]["observed"]["interval_ns"],dist([A-1]))

    def test_every_landmark_against_oracle(self):
        rows=[]
        for h in review.LANDMARKS:
            for d in (h-1,h,h+1):
                rows.extend([record((1,d,d),(1,d,None),d),
                             record((1,None,None),(1,d,d),d)])
        result=build(*rows).report()
        for r,h in zip(result["landmarks"],review.LANDMARKS):
            self.assertEqual(r[FIELD],oracle(rows,h))

    def test_order_invariance(self):
        rows=[record((1,3,5),(2,3,6)),record((1,1,None),(2,4,None)),
              record((1,None,None),(None,None,None))]
        self.assertEqual(at(rows),at(rows[::-1]))

    def test_unilateral_upper_extrema_at_exact_boundary(self):
        rows=[record((1,A,None),(1,None,None)),record((2,3,None),(None,None,None))]
        p=at(rows)["adjacent_threshold_intervals"]["first_positive_to_half_order"]
        self.assertEqual(p["unilateral_completed_interval_by_side"]["observed"]["upper_crossing_ns"],dist([A,3]))

    def test_large_integer_product_exact(self):
        h=review.LANDMARKS[-1]
        rows=[record((1,h,h),(2,h,h),h)]
        p=at(rows,-1)["adjacent_threshold_intervals"]["first_positive_to_half_order"]
        self.assertEqual(p["paired_interval_product_sum_ns2"],(h-1)*(h-2))

    def test_invalid_crossings_do_not_change_support(self):
        s=progression.Support(A)
        for bad in (times(None,1,None),times(2,1,None),times(True,None,None),times(-1,None,None)):
            with self.subTest(bad=bad),self.assertRaises(ValueError):
                s.add(bad,times())
            self.assertEqual(s.stages,{})
        with self.assertRaises(ValueError):
            s.add(times(1,2,None),times(None,1,None))
        self.assertEqual(s.stages,{})


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.rows=[record((1,3,4),(2,5,6)),record((1,4,None),(1,None,None)),
                   record((1,None,None),(2,4,5))]
        self.cohort=build(*self.rows)

    def test_independent_stage_projection_refuses_tampering(self):
        support=self.cohort.landmarks[0].progression
        support.stages[3,3]-=1
        support.stages[2,3]+=1
        with self.assertRaisesRegex(ValueError,"stage projection"):
            self.cohort.report()

    def test_paired_product_mismatch_refused(self):
        support=self.cohort.landmarks[0].progression.pairs["first_positive","half_order"]
        support.product-=1
        with self.assertRaisesRegex(ValueError,"squared error"):
            self.cohort.report()

    def test_independent_upper_timing_mismatch(self):
        support=self.cohort.landmarks[0].progression
        landmark=self.cohort.landmarks[0].report(len(self.rows))
        ref=deepcopy(landmark["thresholds"])
        ref["half_order"]["timing_error_support"]["matched_squared_error_sum_ns2"]+=1
        with self.assertRaisesRegex(ValueError,"independent upper timing"):
            support.report(len(self.rows),ref)

    def test_independent_unilateral_bounds_mismatch(self):
        support=self.cohort.landmarks[0].progression
        ref=deepcopy(self.cohort.landmarks[0].report(len(self.rows))["thresholds"])
        ref["half_order"]["timing_error_support"]["one_sided_censored_lower_bound_magnitude"]["observed_only"]["sum_ns"]+=1
        with self.assertRaisesRegex(ValueError,"unilateral upper endpoint"):
            support.report(len(self.rows),ref)

    def test_interval_internal_product_mismatch(self):
        s=progression.Interval()
        s.add(1,4)
        s.product=0
        with self.assertRaisesRegex(ValueError,"endpoint moment"):
            s.report(1,A)

    def test_interval_invalid_inputs_nonmutating(self):
        s=progression.Interval()
        for a,b in ((0,1),(2,1),(True,2),(1,None)):
            with self.subTest(a=a,b=b),self.assertRaises(ValueError):
                s.add(a,b)
            self.assertEqual(s.report(0,A),interval([]))

    def test_side_partition_exact_moments_and_products(self):
        total=self.cohort.report()
        parts=[build(*self.rows[:1]).report(),build(*self.rows[1:]).report()]
        review.reconcile(total,parts)
        for f in ("paired_interval_product_sum_ns2","paired_predicted_minus_observed_interval_sum_ns"):
            bad=deepcopy(total)
            bad["landmarks"][0][FIELD]["adjacent_threshold_intervals"]["first_positive_to_half_order"][f]+=1
            with self.subTest(field=f),self.assertRaisesRegex(ValueError,"partition paired sum"):
                review.reconcile(bad,parts)

    def test_side_partition_extrema_and_nested_products(self):
        total=self.cohort.report()
        parts=[build(*self.rows[:1]).report(),build(*self.rows[1:]).report()]
        for key in ("count","sum_ns","sum_squared_ns2","minimum_ns","maximum_ns"):
            bad=deepcopy(total)
            v=bad["landmarks"][0][FIELD]["adjacent_threshold_intervals"]["first_positive_to_half_order"]
            v["completed_interval_by_side"]["observed"]["interval_ns"][key]+=1
            with self.subTest(key=key),self.assertRaisesRegex(ValueError,"partition"):
                review.reconcile(bad,parts)
        bad=deepcopy(total)
        bad["landmarks"][0][FIELD]["adjacent_threshold_intervals"]["first_positive_to_half_order"]["completed_interval_by_side"]["observed"]["lower_times_interval_sum_ns2"]+=1
        with self.assertRaisesRegex(ValueError,"partition endpoint product"):
            review.reconcile(bad,parts)

    def test_side_partition_stage_and_claims(self):
        total=self.cohort.report()
        parts=[build(*self.rows[:1]).report(),build(*self.rows[1:]).report()]
        for name in ("unobserved_crossings_imputed","paired_intervals_represent_all_samples"):
            bad=deepcopy(total)
            bad["landmarks"][0][FIELD][name]=True
            with self.subTest(name=name),self.assertRaisesRegex(ValueError,"claim"):
                review.reconcile(bad,parts)
        bad=deepcopy(total)
        bad["landmarks"][0][FIELD]["stage_pair_counts"]["none"]["none"]+=1
        with self.assertRaisesRegex(ValueError,"partition stage cell"):
            review.reconcile(bad,parts)


if __name__=="__main__":
    unittest.main()
