"""Exact timing support at a fixed fully observed landmark.

Matched errors use predicted minus observed crossing time. One-sided
crossings instead contribute the observed lower bound to a censored
difference; no later event is assumed and no error is imputed.
"""
from collections import Counter

DIRECTIONS = ("predicted_earlier", "same_timestamp", "observed_earlier")
ONE_SIDED = ("observed_only", "predicted_only")
FIELDS = ("count", "sum_ns", "sum_squared_ns2", "minimum_ns", "maximum_ns")


def require(ok, message):
    if not ok:
        raise ValueError(message)


class Magnitudes:
    """Fixed-size exact integer statistics, including a zero boundary."""
    def __init__(self):
        self.count = self.total = self.squares = 0
        self.minimum = self.maximum = None

    def add(self, value):
        require(type(value) is int and value >= 0, "invalid timing magnitude")
        self.count += 1
        self.total += value
        self.squares += value*value
        self.minimum = value if self.minimum is None else min(self.minimum,value)
        self.maximum = value if self.maximum is None else max(self.maximum,value)

    def report(self, expected, maximum):
        require(type(self.count) is int and self.count == expected
                and type(self.total) is int and type(self.squares) is int
                and self.total >= 0 and self.squares >= 0,
                "timing magnitude inventory mismatch")
        if self.count:
            require(type(self.minimum) is int and type(self.maximum) is int
                    and 0 <= self.minimum <= self.maximum <= maximum
                    and self.count*self.minimum <= self.total <= self.count*self.maximum
                    and self.count*self.minimum**2 <= self.squares <= self.count*self.maximum**2
                    and self.total**2 <= self.count*self.squares
                    and self.squares <= self.maximum*self.total,
                    "timing magnitude moment mismatch")
        else:
            require(self.minimum is None and self.maximum is None
                    and self.total == self.squares == 0, "invented empty timing magnitude")
        return dict(zip(FIELDS,(self.count,self.total,self.squares,self.minimum,self.maximum)))


class Support:
    def __init__(self, horizon):
        require(type(horizon) is int and horizon > 0, "invalid timing horizon")
        self.horizon = horizon
        self.counts = Counter()
        self.matched = {key:Magnitudes() for key in DIRECTIONS}
        self.bounds = {key:Magnitudes() for key in ONE_SIDED}
        self.observed_matched_sum = self.predicted_matched_sum = 0

    def add(self, observed, predicted):
        self.add_at(observed, predicted, self.horizon)

    def add_at(self, observed, predicted, horizon):
        """Accumulate at an observed boundary no later than the report bound."""
        require(type(horizon) is int and 0 < horizon <= self.horizon,
                "invalid timing observation boundary")
        # Caller has already validated the complete ordered crossing arrays.
        # A crossing after this fixed landmark is not used in the statistic.
        for value in (observed,predicted):
            require(value is None or (type(value) is int and value > 0),
                    "invalid landmark timing value")
        a = observed if observed is not None and observed <= horizon else None
        b = predicted if predicted is not None and predicted <= horizon else None
        if a is not None and b is not None:
            difference = b-a
            kind = ("observed_earlier" if difference > 0 else
                    "predicted_earlier" if difference < 0 else "same_timestamp")
            self.matched[kind].add(abs(difference))
            self.counts["both"] += 1
            self.observed_matched_sum += a
            self.predicted_matched_sum += b
        elif a is not None:
            self.bounds["observed_only"].add(horizon-a)
            self.counts["observed_only"] += 1
        elif b is not None:
            self.bounds["predicted_only"].add(horizon-b)
            self.counts["predicted_only"] += 1
        else:
            self.counts["neither"] += 1

    def report(self, outcomes):
        require(set(self.counts) <= set(outcomes)
                and all(type(n) is int and n >= 0 for n in self.counts.values())
                and {k:self.counts[k] for k in outcomes} == outcomes,
                "timing support outcome mismatch")
        matched = {k:v.report(v.count,self.horizon-1) for k,v in self.matched.items()}
        require(sum(v["count"] for v in matched.values()) == outcomes["both"],
                "matched timing support mismatch")
        equal = matched["same_timestamp"]
        require(equal["sum_ns"] == equal["sum_squared_ns2"] == 0,
                "nonzero simultaneous crossing difference")
        for k in ("observed_earlier","predicted_earlier"):
            require(matched[k]["count"] == 0 or matched[k]["minimum_ns"] > 0,
                    "nonpositive directional timing difference")
        positive = matched["observed_earlier"]["sum_ns"]
        negative = matched["predicted_earlier"]["sum_ns"]
        count = outcomes["both"]
        require(count <= self.observed_matched_sum <= count*self.horizon
                and count <= self.predicted_matched_sum <= count*self.horizon
                and self.predicted_matched_sum-self.observed_matched_sum == positive-negative,
                "matched crossing sum mismatch")
        return {
            "matched_crossings": count,
            "matched_observed_crossing_sum_ns":self.observed_matched_sum,
            "matched_predicted_crossing_sum_ns":self.predicted_matched_sum,
            "matched_predicted_minus_observed_sum_ns":positive-negative,
            "matched_absolute_error_sum_ns":positive+negative,
            "matched_squared_error_sum_ns2":sum(v["sum_squared_ns2"] for v in matched.values()),
            "matched_error_magnitude_by_direction":matched,
            "one_sided_censored_lower_bound_magnitude": {
                k:v.report(outcomes[k],self.horizon-1) for k,v in self.bounds.items()},
            "neither_crossed":outcomes["neither"],
        }


def reconcile_distribution(total, parts):
    for key in FIELDS[:3]:
        require(total[key] == sum(p[key] for p in parts),
                "landmark timing partition moment mismatch")
    nonempty = [p for p in parts if p["count"]]
    for key,op in (("minimum_ns",min),("maximum_ns",max)):
        expected = op(p[key] for p in nonempty) if nonempty else None
        require(total[key] == expected, "landmark timing partition extrema mismatch")


MATCHED_FIELDS = ("matched_crossings", "matched_observed_crossing_sum_ns",
                  "matched_predicted_crossing_sum_ns", "matched_predicted_minus_observed_sum_ns",
                  "matched_absolute_error_sum_ns", "matched_squared_error_sum_ns2")


def reconcile_matched(total, parts):
    """Reconcile the matched cohort independently of censored support."""
    for key in MATCHED_FIELDS:
        require(total[key] == sum(p[key] for p in parts),
                "landmark timing partition sum mismatch")
    for key in DIRECTIONS:
        reconcile_distribution(total["matched_error_magnitude_by_direction"][key],
                               [p["matched_error_magnitude_by_direction"][key] for p in parts])


def reconcile(total, parts):
    reconcile_matched(total, parts)
    require(total["neither_crossed"] == sum(p["neither_crossed"] for p in parts),
            "landmark timing partition sum mismatch")
    for key in ONE_SIDED:
        reconcile_distribution(total["one_sided_censored_lower_bound_magnitude"][key],
                               [p["one_sided_censored_lower_bound_magnitude"][key] for p in parts])


def matched_projection(value):
    return {key: value[key] for key in (*MATCHED_FIELDS, "matched_error_magnitude_by_direction")}
