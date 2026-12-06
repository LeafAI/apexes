"""Retained observations at the actual end of an attrited window.

A window that ends between two landmarks cannot support the later landmark.
This diagnostic uses only recorded crossings up to its actual end, and keeps
them separate from the later fixed-horizon eligible cohort.
"""
import queue_landmark_error_support as errors

require = errors.require
OUTCOMES = ("both", "observed_only", "predicted_only", "neither")
SIDES = ("observed", "predicted")
BITS = {"both": (True, True), "observed_only": (True, False),
        "predicted_only": (False, True), "neither": (False, False)}
CELLS = tuple((a,b) for a in OUTCOMES for b in OUTCOMES
              if all(x <= y for x,y in zip(BITS[a],BITS[b])))


def classify(a,b,h):
    bits = (a is not None and a<=h,b is not None and b<=h)
    return next(k for k,v in BITS.items() if v==bits)


def one(key,count):
    return {name: count if name==key else 0 for name in OUTCOMES}


class Cell:
    def __init__(self, earlier, later):
        self.earlier, self.later = earlier,later
        self.count = 0
        self.prior = errors.Support(earlier)
        self.end = errors.Support(later-1)
        self.extension = errors.Magnitudes()
        self.new_offsets = {side:errors.Magnitudes() for side in SIDES}
        self.new_remaining = {side:errors.Magnitudes() for side in SIDES}
        self.new_product = dict.fromkeys(SIDES,0)
        self.new_durations = {side:errors.Magnitudes() for side in SIDES}

    def add(self,a,b,duration):
        self.count += 1
        self.prior.add(a,b)
        self.end.add_at(a,b,duration)
        extension = duration-self.earlier
        self.extension.add(extension)
        for side,at in zip(SIDES,(a,b)):
            if at is not None and self.earlier<at<=duration:
                offset = at-self.earlier
                remaining = duration-at
                self.new_offsets[side].add(offset)
                self.new_remaining[side].add(remaining)
                self.new_product[side] += offset*remaining
                self.new_durations[side].add(extension)

    def report(self,before,after):
        require(type(self.count) is int and self.count>=0,"invalid attrition cell count")
        old = self.prior.report(one(before,self.count))
        end = self.end.report(one(after,self.count))
        limit = self.later-self.earlier-1
        duration = self.extension.report(self.count,limit)
        crossings = {}
        for i,side in enumerate(SIDES):
            n = self.count if not BITS[before][i] and BITS[after][i] else 0
            offsets = self.new_offsets[side].report(n,limit)
            remaining = self.new_remaining[side].report(n,max(0,limit-1))
            total = self.new_durations[side].report(n,limit)
            product = self.new_product[side]
            require(type(product) is int and 0<=product
                    and product**2<=offsets["sum_squared_ns2"]*remaining["sum_squared_ns2"]
                    and total["sum_ns"]==offsets["sum_ns"]+remaining["sum_ns"]
                    and total["sum_squared_ns2"]==offsets["sum_squared_ns2"]
                        +remaining["sum_squared_ns2"]+2*product,
                    "attrition new crossing extension mismatch")
            if n:
                require(offsets["minimum_ns"]>=1 and total==duration,
                        "attrition new crossing window mismatch")
                require(offsets["minimum_ns"]+remaining["minimum_ns"]<=total["minimum_ns"]
                        <= min(offsets["maximum_ns"]+remaining["minimum_ns"],
                               offsets["minimum_ns"]+remaining["maximum_ns"])
                        and max(offsets["maximum_ns"]+remaining["minimum_ns"],
                                offsets["minimum_ns"]+remaining["maximum_ns"])
                        <=total["maximum_ns"]<=offsets["maximum_ns"]+remaining["maximum_ns"],
                        "attrition new crossing extrema mismatch")
                if after=="both":
                    key="matched_"+side+"_crossing_sum_ns"
                    require(end[key]==n*self.earlier+offsets["sum_ns"],
                            "attrition new matched crossing sum mismatch")
                else:
                    require(end["one_sided_censored_lower_bound_magnitude"][after]==remaining,
                            "attrition new one-sided bound mismatch")
            crossings[side] = {"offset_after_earlier_horizon":offsets,
                               "remaining_observed_window_after_crossing":remaining,
                               "window_extension_for_crossing":total,
                               "offset_times_remaining_sum_ns2":product}
        if before=="both":
            require(errors.matched_projection(old)==errors.matched_projection(end),
                    "attrition already matched timing changed")
        elif before in errors.ONE_SIDED:
            if after=="both":
                prior_side = "observed" if before=="observed_only" else "predicted"
                expected = self.count*self.earlier-old["one_sided_censored_lower_bound_magnitude"][before]["sum_ns"]
                require(end["matched_"+prior_side+"_crossing_sum_ns"]==expected
                        and end["matched_error_magnitude_by_direction"][prior_side+"_earlier"]["count"]==self.count,
                        "attrition resolved earlier crossing mismatch")
            elif before==after:
                a = old["one_sided_censored_lower_bound_magnitude"][before]
                b = end["one_sided_censored_lower_bound_magnitude"][after]
                require(b["sum_ns"]==a["sum_ns"]+duration["sum_ns"],
                        "attrition persisting lower bound mismatch")
        return {"selected_count":self.count,"window_extension_ns":duration,
                "earlier_timing_support":old,"observed_end_timing_support":end,
                "new_crossings":crossings}


class Support:
    def __init__(self,earlier,later):
        require(type(earlier) is int and type(later) is int and 0<earlier<later,
                "invalid attrition horizons")
        self.earlier,self.later = earlier,later
        self.cells = {key:Cell(earlier,later) for key in CELLS}
        self.extension = errors.Magnitudes()
        self.end = errors.Support(later-1)

    def add(self,a,b,duration,before):
        require(type(duration) is int and self.earlier<=duration<self.later,
                "invalid attrition window duration")
        for value in (a,b):
            require(value is None or type(value) is int and 0<value<=duration,
                    "invalid observed attrition crossing")
        require(before==classify(a,b,self.earlier),"attrition earlier outcome mismatch")
        after = classify(a,b,duration)
        self.cells[before,after].add(a,b,duration)
        self.extension.add(duration-self.earlier)
        self.end.add_at(a,b,duration)

    def report(self,lost,earlier_reference,window_reference):
        require(set(lost)==set(OUTCOMES)
                and all(type(v) is int and v>=0 for v in lost.values()),
                "invalid attrition lost inventory")
        n = sum(lost.values())
        rows = {a:{b:self.cells[a,b].report(a,b) for b in OUTCOMES if (a,b) in CELLS}
                for a in OUTCOMES}
        cells = [cell for row in rows.values() for cell in row.values()]
        for a in OUTCOMES:
            require(sum(cell["selected_count"] for cell in rows[a].values())==lost[a],
                    "attrition earlier count mismatch")
        current = {b:sum(row[b]["selected_count"] for row in rows.values() if b in row)
                   for b in OUTCOMES}
        require(sum(current.values())==n,"attrition observed-end count mismatch")
        extension = self.extension.report(n,self.later-self.earlier-1)
        require(extension==window_reference,"attrition independent duration mismatch")
        errors.reconcile_distribution(extension,[p["window_extension_ns"] for p in cells])
        errors.reconcile(earlier_reference,[p["earlier_timing_support"] for p in cells])
        end = self.end.report(current)
        errors.reconcile(end,[p["observed_end_timing_support"] for p in cells])
        return {"excluded_samples":n,"window_extension_ns":extension,
                "observed_end_outcomes":current,"observed_end_timing_support":end,
                "by_earlier_and_observed_end_outcome":rows,
                "later_landmark_outcome_inferred":False,
                "observed_end_is_fixed_later_landmark":False}


def reconcile(total,parts):
    require(total["excluded_samples"]==sum(p["excluded_samples"] for p in parts),
            "attrition partition count mismatch")
    errors.reconcile_distribution(total["window_extension_ns"],[p["window_extension_ns"] for p in parts])
    errors.reconcile(total["observed_end_timing_support"],[p["observed_end_timing_support"] for p in parts])
    for outcome in OUTCOMES:
        require(total["observed_end_outcomes"][outcome]==sum(p["observed_end_outcomes"][outcome] for p in parts),
                "attrition partition outcome mismatch")
    field = "by_earlier_and_observed_end_outcome"
    for a,b in CELLS:
        cell = total[field][a][b]
        subs = [p[field][a][b] for p in parts]
        require(cell["selected_count"]==sum(p["selected_count"] for p in subs),
                "attrition partition cell mismatch")
        errors.reconcile_distribution(cell["window_extension_ns"],[p["window_extension_ns"] for p in subs])
        for key in ("earlier_timing_support","observed_end_timing_support"):
            errors.reconcile(cell[key],[p[key] for p in subs])
        for side in SIDES:
            x = cell["new_crossings"][side]
            ys = [p["new_crossings"][side] for p in subs]
            for key in ("offset_after_earlier_horizon","remaining_observed_window_after_crossing",
                        "window_extension_for_crossing"):
                errors.reconcile_distribution(x[key],[p[key] for p in ys])
            key = "offset_times_remaining_sum_ns2"
            require(x[key]==sum(y[key] for y in ys),"attrition partition product mismatch")
    for key in ("later_landmark_outcome_inferred","observed_end_is_fixed_later_landmark"):
        require(total[key] is False and all(p[key] is False for p in parts),"invalid attrition claim")
