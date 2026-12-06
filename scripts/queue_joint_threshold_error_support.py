"""Joint error diagnostics on fixed, fully observed landmark windows.

Each stage-pair cell has its own timing and censoring denominator. Products
of signed errors require both thresholds to be matched on the same sample.
"""
from collections import Counter
from itertools import product, combinations

import queue_landmark_error_support as errors
import queue_threshold_progression_support as progression

require=errors.require
THRESHOLDS=progression.THRESHOLDS
STAGES=progression.STAGES
DIRECTIONS=errors.DIRECTIONS
PAIRS=tuple(combinations(THRESHOLDS,2))
OUTCOMES=("both","observed_only","predicted_only","neither")
CLAIMS=("joint_errors_represent_all_samples","unobserved_crossings_imputed",
        "censored_bounds_are_exact_errors","error_association_is_causation")


def direction(v):
    return "predicted_earlier" if v<0 else "observed_earlier" if v>0 else "same_timestamp"


def outcome(a,b):
    return "both" if a and b else "observed_only" if a else "predicted_only" if b else "neither"


def signed(ref):
    return ref["matched_predicted_minus_observed_sum_ns"]


class Joint:
    def __init__(self,horizon):
        self.horizon=horizon
        self.lower=errors.Support(horizon)
        self.upper=errors.Support(horizon)
        self.directions=Counter()
        self.product=0
        self.differences={d:errors.Magnitudes() for d in DIRECTIONS}

    def add(self,a,b):
        # a and b are complete matched lower/upper crossing pairs.
        x=b[0]-a[0]
        y=b[1]-a[1]
        self.lower.add(a[0],b[0])
        self.upper.add(a[1],b[1])
        self.directions[direction(x),direction(y)]+=1
        self.product+=x*y
        self.differences[direction(y-x)].add(abs(y-x))

    def report(self,n):
        outcomes=dict(both=n,observed_only=0,predicted_only=0,neither=0)
        lo=errors.matched_projection(self.lower.report(outcomes))
        hi=errors.matched_projection(self.upper.report(outcomes))
        require(set(self.directions)<=set(product(DIRECTIONS,repeat=2))
                and all(type(v) is int and v>=0 for v in self.directions.values())
                and sum(self.directions.values())==n,"joint error direction inventory mismatch")
        for d in DIRECTIONS:
            require(sum(self.directions[d,k] for k in DIRECTIONS)==lo["matched_error_magnitude_by_direction"][d]["count"]
                    and sum(self.directions[k,d] for k in DIRECTIONS)==hi["matched_error_magnitude_by_direction"][d]["count"],
                    "joint error direction projection mismatch")
        delta={d:v.report(v.count,2*(self.horizon-1)) for d,v in self.differences.items()}
        require(sum(v["count"] for v in delta.values())==n
                and delta["same_timestamp"]["sum_ns"]==0
                and all(not delta[d]["count"] or delta[d]["minimum_ns"]>0
                        for d in DIRECTIONS if d!="same_timestamp"),
                "joint error difference inventory mismatch")
        net=delta["observed_earlier"]["sum_ns"]-delta["predicted_earlier"]["sum_ns"]
        require(net==signed(hi)-signed(lo),"joint error difference sum mismatch")
        x,y=lo["matched_squared_error_sum_ns2"],hi["matched_squared_error_sum_ns2"]
        require(type(self.product) is int and self.product**2<=x*y
                and sum(v["sum_squared_ns2"] for v in delta.values())==x+y-2*self.product,
                "joint error product reconciliation mismatch")
        # Opposite strict signs imply a strict difference direction. This
        # bound is independent of the marginal signed-moment identities.
        for d, pairs in (
            ("observed_earlier",(("predicted_earlier","same_timestamp"),
                                  ("predicted_earlier","observed_earlier"),
                                  ("same_timestamp","observed_earlier"))),
            ("predicted_earlier",(("observed_earlier","same_timestamp"),
                                  ("observed_earlier","predicted_earlier"),
                                  ("same_timestamp","predicted_earlier"))),
            ("same_timestamp",(("same_timestamp","same_timestamp"),))):
            require(delta[d]["count"]>=sum(self.directions[p] for p in pairs),
                    "joint error difference direction constraint mismatch")
        return {"matched_samples":n,"lower_timing":lo,"upper_timing":hi,
                "direction_pair_counts":{a:{b:self.directions[a,b] for b in DIRECTIONS}
                                         for a in DIRECTIONS},
                "signed_error_product_sum_ns2":self.product,
                "upper_minus_lower_error_sum_ns":net,
                "error_difference_by_direction":delta}


class Cell:
    def __init__(self,horizon):
        self.horizon=horizon
        self.n=0
        self.errors={k:errors.Support(horizon) for k in THRESHOLDS}
        self.joints={p:Joint(horizon) for p in PAIRS}

    def add(self,a,b):
        self.n+=1
        for i,k in enumerate(THRESHOLDS):
            self.errors[k].add(a[i] if i<len(a) else None,b[i] if i<len(b) else None)
        for i,j in combinations(range(len(THRESHOLDS)),2):
            if len(a)>j and len(b)>j:
                self.joints[THRESHOLDS[i],THRESHOLDS[j]].add((a[i],a[j]),(b[i],b[j]))

    def report(self,a,b):
        timing={}
        for i,k in enumerate(THRESHOLDS,1):
            selected=outcome(a>=i,b>=i)
            timing[k]=self.errors[k].report({o:self.n if o==selected else 0 for o in OUTCOMES})
        joints={}
        for lo,hi in PAIRS:
            j=THRESHOLDS.index(hi)+1
            n=self.n if min(a,b)>=j else 0
            v=self.joints[lo,hi].report(n)
            if n:
                require(v["lower_timing"]==errors.matched_projection(timing[lo])
                        and v["upper_timing"]==errors.matched_projection(timing[hi]),
                        "joint error cell timing projection mismatch")
            joints[lo+"_to_"+hi]=v
        return {"samples":self.n,"threshold_timing":timing,"joint_matched_errors":joints}


def combine_distribution(parts):
    nonempty=[p for p in parts if p["count"]]
    return {"count":sum(p["count"] for p in parts),
            "sum_ns":sum(p["sum_ns"] for p in parts),
            "sum_squared_ns2":sum(p["sum_squared_ns2"] for p in parts),
            "minimum_ns":min((p["minimum_ns"] for p in nonempty),default=None),
            "maximum_ns":max((p["maximum_ns"] for p in nonempty),default=None)}


def combine_matched(parts):
    return {**{k:sum(p[k] for p in parts) for k in errors.MATCHED_FIELDS},
            "matched_error_magnitude_by_direction":{
                d:combine_distribution([p["matched_error_magnitude_by_direction"][d] for p in parts])
                for d in DIRECTIONS}}


def combine_joint(parts):
    return {"matched_samples":sum(p["matched_samples"] for p in parts),
            "lower_timing":combine_matched([p["lower_timing"] for p in parts]),
            "upper_timing":combine_matched([p["upper_timing"] for p in parts]),
            "direction_pair_counts":{a:{b:sum(p["direction_pair_counts"][a][b] for p in parts)
                                         for b in DIRECTIONS} for a in DIRECTIONS},
            **{k:sum(p[k] for p in parts) for k in
               ("signed_error_product_sum_ns2","upper_minus_lower_error_sum_ns")},
            "error_difference_by_direction":{
                d:combine_distribution([p["error_difference_by_direction"][d] for p in parts])
                for d in DIRECTIONS}}


class Support:
    def __init__(self,horizon):
        require(type(horizon) is int and horizon>0,"invalid joint error horizon")
        self.horizon=horizon
        # Allocate only observed cells. At most sixteen can be retained.
        self.cells={}

    def add(self,observed,predicted):
        a,b=(progression.reached(t,self.horizon) for t in (observed,predicted))
        key=(len(a),len(b))
        if key not in self.cells:
            self.cells[key]=Cell(self.horizon)
        self.cells[key].add(a,b)

    def report(self,eligible,thresholds,progress):
        require(set(self.cells)<=set(product(range(4),repeat=2)),"invalid joint error cell inventory")
        cells={}
        for (a,b),cell in sorted(self.cells.items()):
            require(cell.n>0,"empty joint error cell retained")
            cells[STAGES[a]+":"+STAGES[b]]=cell.report(a,b)
        for a,b in product(range(4),repeat=2):
            key=STAGES[a]+":"+STAGES[b]
            require((cells[key]["samples"] if key in cells else 0)
                    ==progress["stage_pair_counts"][STAGES[a]][STAGES[b]],
                    "joint error stage support mismatch")
        require(sum(c["samples"] for c in cells.values())==eligible,"joint error denominator mismatch")
        for k in THRESHOLDS:
            errors.reconcile(thresholds[k]["timing_error_support"],
                             [c["threshold_timing"][k] for c in cells.values()])
        combined={}
        for lo,hi in PAIRS:
            key=lo+"_to_"+hi
            value=combine_joint([c["joint_matched_errors"][key] for c in cells.values()])
            require(value["matched_samples"]==thresholds[hi]["paired_outcomes"]["both"]
                    and value["upper_timing"]==errors.matched_projection(thresholds[hi]["timing_error_support"]),
                    "joint error independent upper timing mismatch")
            if (lo,hi) in progression.PAIRS:
                ref=progress["adjacent_threshold_intervals"][key]
                require(value["lower_timing"]==ref["paired_lower_timing"]
                        and value["upper_timing"]==ref["paired_upper_timing"]
                        and value["upper_minus_lower_error_sum_ns"]==ref["paired_predicted_minus_observed_interval_sum_ns"],
                        "joint error progression timing mismatch")
                for d,k in zip(DIRECTIONS,progression.DIRECTIONS):
                    require(value["error_difference_by_direction"][d]==ref["paired_interval_difference_by_direction"][k],
                            "joint error progression difference mismatch")
            combined[key]=value
        return {"stage_order":list(STAGES),"observed_stage_cells":cells,
                "joint_matched_errors":combined,"unlisted_stage_cells_are_empty":True,
                **dict.fromkeys(CLAIMS,False)}


def reconcile(total,parts):
    require(total["stage_order"]==list(STAGES) and all(p["stage_order"]==list(STAGES) for p in parts),
            "joint error partition stage mismatch")
    cells=total["observed_stage_cells"]
    require(set(cells)==set().union(*(set(p["observed_stage_cells"]) for p in parts)),
            "joint error partition cell inventory mismatch")
    for key,cell in cells.items():
        subs=[p["observed_stage_cells"][key] for p in parts if key in p["observed_stage_cells"]]
        require(cell["samples"]==sum(p["samples"] for p in subs),"joint error partition denominator mismatch")
        for k in THRESHOLDS:
            errors.reconcile(cell["threshold_timing"][k],[p["threshold_timing"][k] for p in subs])
        for k,v in cell["joint_matched_errors"].items():
            require(v==combine_joint([p["joint_matched_errors"][k] for p in subs]),
                    "joint error partition cell mismatch")
    for k,v in total["joint_matched_errors"].items():
        require(v==combine_joint([p["joint_matched_errors"][k] for p in parts]),
                "joint error partition aggregate mismatch")
    for k in CLAIMS:
        require(total[k] is False and all(p[k] is False for p in parts),"invalid joint error claim")
    require(total["unlisted_stage_cells_are_empty"] is True
            and all(p["unlisted_stage_cells_are_empty"] is True for p in parts),"invalid joint error empty cell claim")
