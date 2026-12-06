"""Same-window progression between nested fill thresholds, without imputation.

Intervals are differences between two recorded crossings on one side. A
paired interval needs both endpoints on both sides, all before the landmark.
A zero interval is valid when one event crosses both thresholds.
"""
from collections import Counter
import queue_landmark_error_support as errors

require = errors.require
THRESHOLDS = ("first_positive","half_order","full_order")
STAGES = ("none",*THRESHOLDS)
PAIRS = tuple(zip(THRESHOLDS,THRESHOLDS[1:]))
SIDES = ("observed","predicted")
DIRECTIONS = ("predicted_shorter","equal","observed_shorter")


def direction(value):
    return "predicted_shorter" if value < 0 else "observed_shorter" if value > 0 else "equal"


def reached(times,horizon):
    require(type(times) is dict and set(times) == set(THRESHOLDS),"invalid progression inventory")
    last = 0
    missing = False
    selected = []
    for key in THRESHOLDS:
        at = times[key]
        if at is None:
            missing = True
        else:
            require(not missing and type(at) is int and 0 < at and last <= at,
                    "invalid progression crossing order")
            last = at
            if at <= horizon:
                selected.append(at)
    return selected


def moment_sum(value):
    return value["sum_ns"]


class Interval:
    def __init__(self):
        self.lower = errors.Magnitudes()
        self.upper = errors.Magnitudes()
        self.elapsed = errors.Magnitudes()
        self.product = 0

    def add(self,lower,upper):
        require(type(lower) is int and type(upper) is int and 0 < lower <= upper,
                "invalid progression interval")
        self.lower.add(lower)
        self.upper.add(upper)
        self.elapsed.add(upper-lower)
        self.product += lower*(upper-lower)

    def report(self,n,horizon):
        lower = self.lower.report(n,horizon)
        upper = self.upper.report(n,horizon)
        elapsed = self.elapsed.report(n,horizon-1)
        require(type(self.product) is int and self.product >= 0
                and self.product**2 <= lower["sum_squared_ns2"]*elapsed["sum_squared_ns2"]
                and upper["sum_ns"] == lower["sum_ns"]+elapsed["sum_ns"]
                and upper["sum_squared_ns2"] == lower["sum_squared_ns2"]+elapsed["sum_squared_ns2"]+2*self.product,
                "progression endpoint moment mismatch")
        if n:
            require(lower["minimum_ns"] >= 1
                    and lower["minimum_ns"]+elapsed["minimum_ns"] <= upper["minimum_ns"]
                    <= min(lower["minimum_ns"]+elapsed["maximum_ns"],lower["maximum_ns"]+elapsed["minimum_ns"])
                    and max(lower["maximum_ns"]+elapsed["minimum_ns"],lower["minimum_ns"]+elapsed["maximum_ns"])
                    <= upper["maximum_ns"] <= lower["maximum_ns"]+elapsed["maximum_ns"],
                    "progression endpoint extrema mismatch")
        return {"lower_crossing_ns":lower,"upper_crossing_ns":upper,"interval_ns":elapsed,
                "lower_times_interval_sum_ns2":self.product}


def reconcile_interval(total,parts):
    for key in ("lower_crossing_ns","upper_crossing_ns","interval_ns"):
        errors.reconcile_distribution(total[key],[p[key] for p in parts])
    require(total["lower_times_interval_sum_ns2"] ==
            sum(p["lower_times_interval_sum_ns2"] for p in parts),"progression partition endpoint product mismatch")


class Pair:
    def __init__(self,horizon):
        self.horizon = horizon
        self.all = {s:Interval() for s in SIDES}
        self.both = {s:Interval() for s in SIDES}
        self.only = {s:Interval() for s in SIDES}
        self.delta = {d:errors.Magnitudes() for d in DIRECTIONS}
        self.lower = errors.Support(horizon)
        self.upper = errors.Support(horizon)
        self.product = 0

    def add(self,observed,predicted):
        a,b = observed,predicted
        for s,v in zip(SIDES,(a,b)):
            if v is not None:
                self.all[s].add(*v)
                (self.both if a is not None and b is not None else self.only)[s].add(*v)
        if a is not None and b is not None:
            x,y = a[1]-a[0],b[1]-b[0]
            self.delta[direction(y-x)].add(abs(y-x))
            self.product += x*y
            self.lower.add(a[0],b[0])
            self.upper.add(a[1],b[1])

    def report(self,upper_reference):
        outcomes=upper_reference["paired_outcomes"]
        matched=outcomes["both"]
        expected=upper_reference["timing_error_support"]
        all_sides, paired, one_sided = {},{},{}
        for s in SIDES:
            n=outcomes[s+"_only"]
            all_sides[s]=self.all[s].report(matched+n,self.horizon)
            paired[s]=self.both[s].report(matched,self.horizon)
            one_sided[s]=self.only[s].report(n,self.horizon)
            reconcile_interval(all_sides[s],[paired[s],one_sided[s]])
            require(paired[s]["upper_crossing_ns"]["sum_ns"] == expected["matched_"+s+"_crossing_sum_ns"],
                    "progression paired upper endpoint mismatch")
            bound=expected["one_sided_censored_lower_bound_magnitude"][s+"_only"]
            require(one_sided[s]["upper_crossing_ns"]["sum_ns"] == n*self.horizon-bound["sum_ns"]
                    and one_sided[s]["upper_crossing_ns"]["sum_squared_ns2"]
                        == n*self.horizon**2-2*self.horizon*bound["sum_ns"]+bound["sum_squared_ns2"],
                    "progression unilateral upper endpoint mismatch")
            if n:
                require(one_sided[s]["upper_crossing_ns"]["minimum_ns"] == self.horizon-bound["maximum_ns"]
                        and one_sided[s]["upper_crossing_ns"]["maximum_ns"] == self.horizon-bound["minimum_ns"],
                        "progression unilateral upper extrema mismatch")
        lower = errors.matched_projection(self.lower.report(dict(both=matched,observed_only=0,predicted_only=0,neither=0)))
        upper = errors.matched_projection(self.upper.report(dict(both=matched,observed_only=0,predicted_only=0,neither=0)))
        require(upper==errors.matched_projection(expected),"progression independent upper timing mismatch")
        for s in SIDES:
            require(lower["matched_"+s+"_crossing_sum_ns"] == paired[s]["lower_crossing_ns"]["sum_ns"],
                    "progression paired lower endpoint mismatch")
        delta={d:m.report(m.count,self.horizon-1) for d,m in self.delta.items()}
        require(sum(v["count"] for v in delta.values())==matched
                and delta["equal"]["sum_ns"]==delta["equal"]["sum_squared_ns2"]==0
                and all(not delta[d]["count"] or delta[d]["minimum_ns"]>0 for d in DIRECTIONS if d!="equal"),
                "progression interval direction mismatch")
        net=delta["observed_shorter"]["sum_ns"]-delta["predicted_shorter"]["sum_ns"]
        x,y=(paired[s]["interval_ns"] for s in SIDES)
        require(net == y["sum_ns"]-x["sum_ns"] ==
                upper["matched_predicted_minus_observed_sum_ns"]-lower["matched_predicted_minus_observed_sum_ns"],
                "progression paired signed error mismatch")
        require(type(self.product) is int and self.product>=0
                and self.product**2<=x["sum_squared_ns2"]*y["sum_squared_ns2"]
                and sum(v["sum_squared_ns2"] for v in delta.values()) ==
                    x["sum_squared_ns2"]+y["sum_squared_ns2"]-2*self.product,
                "progression paired squared error mismatch")
        return {"completed_interval_by_side":all_sides,"unilateral_completed_interval_by_side":one_sided,
                "paired_completed_interval_by_side":paired,"paired_lower_timing":lower,"paired_upper_timing":upper,
                "paired_interval_difference_by_direction":delta,"paired_predicted_minus_observed_interval_sum_ns":net,
                "paired_interval_product_sum_ns2":self.product}


class Support:
    def __init__(self,horizon):
        require(type(horizon) is int and horizon>0,"invalid progression horizon")
        self.horizon=horizon
        self.stages=Counter()
        self.pairs={p:Pair(horizon) for p in PAIRS}

    def add(self,observed,predicted):
        a,b=(reached(t,self.horizon) for t in (observed,predicted))
        self.stages[len(a),len(b)]+=1
        for i,pair in enumerate(PAIRS):
            self.pairs[pair].add(tuple(a[i:i+2]) if len(a)>i+1 else None,
                                 tuple(b[i:i+2]) if len(b)>i+1 else None)

    def report(self,eligible,thresholds):
        require(set(self.stages)<= {(a,b) for a in range(4) for b in range(4)}
                and all(type(n) is int and n>=0 for n in self.stages.values())
                and sum(self.stages.values())==eligible,"progression stage inventory mismatch")
        for i,t in enumerate(THRESHOLDS,1):
            counts=Counter()
            for (a,b),n in self.stages.items():
                key=("both" if b>=i else "observed_only") if a>=i else ("predicted_only" if b>=i else "neither")
                counts[key]+=n
            require({k:counts[k] for k in ("both","observed_only","predicted_only","neither")}
                    ==thresholds[t]["paired_outcomes"],"progression stage projection mismatch")
        return {"stage_order":list(STAGES),
                "stage_pair_counts":{a:{b:self.stages[i,j] for j,b in enumerate(STAGES)}
                                     for i,a in enumerate(STAGES)},
                "adjacent_threshold_intervals":{lo+"_to_"+hi:self.pairs[lo,hi].report(thresholds[hi])
                                                for lo,hi in PAIRS},
                "unobserved_crossings_imputed":False,"paired_intervals_represent_all_samples":False}


def reconcile(total,parts):
    require(total["stage_order"]==list(STAGES) and all(p["stage_order"]==list(STAGES) for p in parts),
            "progression partition stages mismatch")
    for a in STAGES:
        for b in STAGES:
            require(total["stage_pair_counts"][a][b]==sum(p["stage_pair_counts"][a][b] for p in parts),
                    "progression partition stage cell mismatch")
    field="adjacent_threshold_intervals"
    for lo,hi in PAIRS:
        key=lo+"_to_"+hi
        a=total[field][key]
        subs=[p[field][key] for p in parts]
        for f in ("completed_interval_by_side","unilateral_completed_interval_by_side","paired_completed_interval_by_side"):
            for s in SIDES:
                reconcile_interval(a[f][s],[p[f][s] for p in subs])
        for f in ("paired_lower_timing","paired_upper_timing"):
            errors.reconcile_matched(a[f],[p[f] for p in subs])
        for d in DIRECTIONS:
            f="paired_interval_difference_by_direction"
            errors.reconcile_distribution(a[f][d],[p[f][d] for p in subs])
        for f in ("paired_predicted_minus_observed_interval_sum_ns","paired_interval_product_sum_ns2"):
            require(a[f]==sum(p[f] for p in subs),"progression partition paired sum mismatch")
    for f in ("unobserved_crossings_imputed","paired_intervals_represent_all_samples"):
        require(total[f] is False and all(p[f] is False for p in parts),"invalid progression claim")
