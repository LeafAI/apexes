"""Independent same-sample signed error oracle for nested queue landmarks."""
from copy import deepcopy
from itertools import product
import unittest

import queue_joint_threshold_error_support as joint
import queue_landmark_error_support as errors
import review_queue_source_landmarks as review
from test_queue_landmark_error_support import build, dist
from test_queue_threshold_progression_support import record, stage
from test_queue_attrition_window_support import timing

A,B=review.LANDMARKS[:2]
FIELD="joint_threshold_error_support"
THRESHOLDS=joint.THRESHOLDS
STAGES=joint.STAGES
DIRS=joint.DIRECTIONS


def direction(x):
    return "predicted_earlier" if x<0 else "observed_earlier" if x>0 else "same_timestamp"


def pairs(rows,lo,hi,h):
    matched=[(a[lo],b[lo],a[hi],b[hi]) for a,b,d in rows
             if d>=h and a[hi] is not None and b[hi] is not None
             and a[hi]<=h and b[hi]<=h]
    xy=[(b-a,d-c) for a,b,c,d in matched]
    diffs=[y-x for x,y in xy]
    return {"matched_samples":len(matched),
            "lower_timing":errors.matched_projection(timing([(a,b,h) for a,b,c,d in matched])),
            "upper_timing":errors.matched_projection(timing([(c,d,h) for a,b,c,d in matched])),
            "direction_pair_counts":{a:{b:sum((direction(x),direction(y))==(a,b)
                                               for x,y in xy) for b in DIRS} for a in DIRS},
            "signed_error_product_sum_ns2":sum(x*y for x,y in xy),
            "upper_minus_lower_error_sum_ns":sum(diffs),
            "error_difference_by_direction":{d:dist([abs(x) for x in diffs if direction(x)==d])
                                               for d in DIRS}}


def oracle(rows,h):
    selected=[r for r in rows if r[2]>=h]
    cells={}
    for a,b in product(STAGES,repeat=2):
        sub=[r for r in selected if (stage(r[0],h),stage(r[1],h))==(a,b)]
        if not sub:
            continue
        cells[a+":"+b]={"samples":len(sub),
            "threshold_timing":{k:timing([(x[k],y[k],h) for x,y,d in sub]) for k in THRESHOLDS},
            "joint_matched_errors":{lo+"_to_"+hi:pairs(sub,lo,hi,h) for lo,hi in joint.PAIRS}}
    return {"stage_order":list(STAGES),"observed_stage_cells":cells,
            "joint_matched_errors":{lo+"_to_"+hi:pairs(selected,lo,hi,h) for lo,hi in joint.PAIRS},
            "unlisted_stage_cells_are_empty":True,**dict.fromkeys(joint.CLAIMS,False)}


def at(rows,i=0):
    return build(*rows).report()["landmarks"][i][FIELD]


def references(rows):
    state=build(*rows)
    point=state.landmarks[0]
    report=point.report(state.samples)
    return point.joint_errors,report["eligible_samples"],report["thresholds"],report["threshold_progression_support"]


class OracleTests(unittest.TestCase):
    def test_all_sixteen_stage_pairs_against_oracle(self):
        levels=[(None,None,None),(1,None,None),(1,2,None),(1,2,3)]
        rows=[record(a,b) for a,b in product(levels,repeat=2)]
        value=at(rows)
        self.assertEqual(value,oracle(rows,A))
        self.assertEqual(len(value["observed_stage_cells"]),16)
        self.assertTrue(all(c["samples"]==1 for c in value["observed_stage_cells"].values()))

    def test_empty_no_joint_extrema(self):
        value=at([])
        self.assertEqual(value,oracle([],A))
        self.assertEqual(value["observed_stage_cells"],{})
        for p in value["joint_matched_errors"].values():
            self.assertEqual(p["matched_samples"],0)
            self.assertEqual(p["error_difference_by_direction"]["same_timestamp"],dist([]))

    def test_all_nine_direction_pairs(self):
        rows=[record((10,20,30),(10+x,20+y,30)) for x,y in product((-1,0,1),repeat=2)]
        value=at(rows)
        self.assertEqual(value,oracle(rows,A))
        self.assertEqual(value["joint_matched_errors"]["first_positive_to_half_order"]["direction_pair_counts"],
                         {d:dict.fromkeys(DIRS,1) for d in DIRS})

    def test_negative_product_when_error_sign_reverses(self):
        rows=[record((2,10,20),(1,12,20))]
        pair=at(rows)["joint_matched_errors"]["first_positive_to_half_order"]
        self.assertEqual(pair["signed_error_product_sum_ns2"],-2)
        self.assertEqual(pair["upper_minus_lower_error_sum_ns"],3)
        self.assertEqual(pair["error_difference_by_direction"]["observed_earlier"],dist([3]))

    def test_positive_product_with_equal_signed_errors(self):
        rows=[record((1,3,5),(2,4,6))]
        pair=at(rows)["joint_matched_errors"]["first_positive_to_full_order"]
        self.assertEqual(pair["signed_error_product_sum_ns2"],1)
        self.assertEqual(pair["error_difference_by_direction"]["same_timestamp"],dist([0]))

    def test_unilateral_upper_does_not_supply_joint_error(self):
        rows=[record((1,4,8),(2,5,None))]
        value=at(rows)
        self.assertEqual(value,oracle(rows,A))
        self.assertEqual(value["joint_matched_errors"]["first_positive_to_half_order"]["matched_samples"],1)
        self.assertEqual(value["joint_matched_errors"]["first_positive_to_full_order"]["matched_samples"],0)

    def test_short_window_excluded_even_when_all_crossed(self):
        rows=[record((1,1,1),(1,1,1),A-1),record((1,1,1),(2,2,2),A)]
        self.assertEqual(at(rows),oracle(rows,A))
        self.assertEqual(at(rows)["observed_stage_cells"]["full_order:full_order"]["samples"],1)

    def test_future_crossings_excluded_until_fixed_landmark(self):
        rows=[record((1,A+1,B),(1,A,B))]
        self.assertEqual(at(rows),oracle(rows,A))
        self.assertEqual(at(rows,1),oracle(rows,B))
        self.assertEqual(at(rows)["joint_matched_errors"]["first_positive_to_half_order"]["matched_samples"],0)
        self.assertEqual(at(rows,1)["joint_matched_errors"]["first_positive_to_half_order"]["matched_samples"],1)

    def test_exact_boundary_censored_zero_is_not_matched(self):
        rows=[record((A,A,A),(None,None,None),A)]
        cell=at(rows)["observed_stage_cells"]["full_order:none"]
        for t in THRESHOLDS:
            self.assertEqual(cell["threshold_timing"][t]["one_sided_censored_lower_bound_magnitude"]["observed_only"],dist([0]))
            self.assertEqual(cell["threshold_timing"][t]["matched_crossings"],0)

    def test_same_event_crosses_all_thresholds(self):
        rows=[record((1,1,1),(2,2,2))]
        self.assertEqual(at(rows),oracle(rows,A))
        for pair in at(rows)["joint_matched_errors"].values():
            self.assertEqual(pair["error_difference_by_direction"]["same_timestamp"],dist([0]))

    def test_full_order_matched_subset_of_lower_threshold(self):
        rows=[record((1,2,None),(2,4,None)),record((1,3,4),(2,4,6))]
        p=at(rows)["joint_matched_errors"]
        self.assertEqual(p["first_positive_to_half_order"]["matched_samples"],2)
        self.assertEqual(p["first_positive_to_full_order"]["matched_samples"],1)
        self.assertEqual(p["first_positive_to_full_order"]["lower_timing"]["matched_crossings"],1)

    def test_large_exact_products_no_float(self):
        h=review.LANDMARKS[-1]
        rows=[record((1,1,h),(h,h,h),h),record((1,h,h),(1,1,h),h)]
        self.assertEqual(at(rows,6),oracle(rows,h))
        self.assertEqual(at(rows,6)["joint_matched_errors"]["first_positive_to_half_order"]["signed_error_product_sum_ns2"],(h-1)**2)

    def test_every_fixed_horizon_against_oracle(self):
        rows=[record((1,h,h),(1,h,None),h) for h in review.LANDMARKS]
        value=build(*rows).report()
        for h,r in zip(review.LANDMARKS,value["landmarks"]):
            self.assertEqual(r[FIELD],oracle(rows,h))

    def test_selection_order_does_not_change_result(self):
        rows=[record((1,3,5),(1,4,7)),record((1,None,None),(None,None,None))]
        self.assertEqual(at(rows),at(rows[::-1]))


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.rows=[record((1,4,8),(2,3,10)),record((1,2,None),(1,None,None))]
        self.state,self.n,self.thresholds,self.progress=references(self.rows)

    def test_independent_stage_inventory_refused(self):
        p=deepcopy(self.progress)
        p["stage_pair_counts"]["full_order"]["full_order"]+=1
        with self.assertRaisesRegex(ValueError,"stage support"):
            self.state.report(self.n,self.thresholds,p)

    def test_independent_threshold_timing_refused(self):
        t=deepcopy(self.thresholds)
        t["first_positive"]["timing_error_support"]["matched_squared_error_sum_ns2"]+=1
        with self.assertRaises(ValueError):
            self.state.report(self.n,t,self.progress)

    def test_independent_progression_pair_moments_refused(self):
        p=deepcopy(self.progress)
        p["adjacent_threshold_intervals"]["first_positive_to_half_order"]["paired_predicted_minus_observed_interval_sum_ns"]+=1
        with self.assertRaisesRegex(ValueError,"progression timing"):
            self.state.report(self.n,self.thresholds,p)

    def test_invented_joint_product_refused(self):
        cell=self.state.cells[3,3]
        cell.joints["first_positive","half_order"].product+=1
        with self.assertRaisesRegex(ValueError,"product reconciliation"):
            self.state.report(self.n,self.thresholds,self.progress)

    def test_direction_pair_marginal_refused(self):
        c=self.state.cells[3,3].joints["first_positive","half_order"]
        c.directions["observed_earlier","predicted_earlier"]-=1
        c.directions["same_timestamp","predicted_earlier"]+=1
        with self.assertRaisesRegex(ValueError,"direction projection"):
            self.state.report(self.n,self.thresholds,self.progress)

    def test_invalid_order_is_nonmutating(self):
        s=joint.Support(A)
        a,b,_=record((1,None,2),(1,2,3))
        with self.assertRaises(ValueError):
            s.add(a,b)
        self.assertEqual(s.cells,{})

    def test_independent_denominator_refused(self):
        with self.assertRaisesRegex(ValueError,"denominator"):
            self.state.report(self.n+1,self.thresholds,self.progress)

    def test_side_partition_reconciles_exactly(self):
        total=at(self.rows)
        parts=[at([r]) for r in self.rows]
        joint.reconcile(total,parts)
        joint.reconcile(total,parts+[at([])])
        combined=deepcopy(total)
        combined["joint_matched_errors"]["first_positive_to_full_order"]["signed_error_product_sum_ns2"]+=1
        with self.assertRaisesRegex(ValueError,"aggregate mismatch"):
            joint.reconcile(combined,parts)

    def test_side_partition_refuses_cell_tampering(self):
        total=at(self.rows)
        parts=[at([r]) for r in self.rows]
        parts[0]["observed_stage_cells"]["full_order:full_order"]["samples"]+=1
        with self.assertRaisesRegex(ValueError,"denominator"):
            joint.reconcile(total,parts)

    def test_side_partition_refuses_censored_support_tampering(self):
        total=at(self.rows)
        parts=[at([r]) for r in self.rows]
        t=parts[1]["observed_stage_cells"]["half_order:first_positive"]["threshold_timing"]["half_order"]
        t["one_sided_censored_lower_bound_magnitude"]["observed_only"]["sum_ns"]+=1
        with self.assertRaises(ValueError):
            joint.reconcile(total,parts)

    def test_false_claims_required_on_all_partitions(self):
        total=at(self.rows)
        parts=[at([r]) for r in self.rows]
        for claim in joint.CLAIMS:
            changed=deepcopy(total)
            changed[claim]=True
            with self.assertRaisesRegex(ValueError,"claim"):
                joint.reconcile(changed,parts)


if __name__=="__main__":
    unittest.main()
