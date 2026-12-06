"""Exact quote movement conditioned on observed within-segment gaps.

These are endpoint observations, not time-weighted prices, exchange latency,
or an interpolation of the path between updates.
"""
from collections import Counter
from fractions import Fraction

import depth_quote_transitions as quotes

require = quotes.require
KINDS = ("snapshot_to_increment", "increment_to_increment")
BOUNDS = (0, 1, 1_000_000, 10_000_000, 100_000_000,
          1_000_000_000, 10_000_000_000)
# Larger than the complete datetime-supported calendar range in nanoseconds.
MAX_GAP = 10**21


def bucket(gap):
    require(type(gap) is int and 0 <= gap <= MAX_GAP,
            "invalid quote observation gap")
    return max(bound for bound in BOUNDS if bound <= gap)


class Group:
    def __init__(self):
        self.count = self.total = self.zero = 0
        self.minimum = self.maximum = None
        self.movements = {key: quotes.Movement() for key in quotes.METRICS}
        self.joint = Counter()

    def add(self, gap, before, after):
        bucket(gap)
        old, new = quotes.prices(before), quotes.prices(after)
        changes = {key: new[key]-old[key] for key in quotes.METRICS}
        self.count += 1
        self.total += gap
        self.zero += int(gap == 0)
        self.minimum = gap if self.minimum is None else min(self.minimum, gap)
        self.maximum = gap if self.maximum is None else max(self.maximum, gap)
        for key, value in changes.items():
            self.movements[key].add(value)
        self.joint[quotes.direction(changes["bid_price"]),
                   quotes.direction(changes["ask_price"])] += 1

    def merge(self, other):
        self.count += other.count
        self.total += other.total
        self.zero += other.zero
        if other.count:
            self.minimum = other.minimum if self.minimum is None else min(self.minimum, other.minimum)
            self.maximum = other.maximum if self.maximum is None else max(self.maximum, other.maximum)
        for key in quotes.METRICS:
            self.movements[key].merge(other.movements[key])
        self.joint.update(other.joint)

    def report(self, bound=None):
        require(all(type(n) is int and n >= 0 for n in
                    (self.count,self.total,self.zero)) and self.zero <= self.count,
                "invalid quote gap inventory")
        if self.count:
            require(type(self.minimum) is int and type(self.maximum) is int
                    and 0 <= self.minimum <= self.maximum <= MAX_GAP
                    and self.count*self.minimum <= self.total <= self.count*self.maximum
                    and (self.minimum == 0) == (self.zero > 0)
                    and (self.maximum == 0) == (self.zero == self.count),
                    "invalid quote gap extrema")
            if bound is not None:
                require(bucket(self.minimum) == bucket(self.maximum) == bound,
                        "quote gap outside selected bucket")
        else:
            require(self.minimum is None and self.maximum is None
                    and self.total == 0, "invented empty quote gap")
        movement = {key:m.report(self.count,m.net) for key,m in self.movements.items()}
        bid,ask,spread,mid = (self.movements[k].net for k in quotes.METRICS)
        require(spread == ask-bid and mid == ask+bid, "quote gap derived movement mismatch")
        require(set(self.joint) <= {(a,b) for a in quotes.DIRECTIONS for b in quotes.DIRECTIONS}
                and all(type(n) is int and n >= 0 for n in self.joint.values())
                and sum(self.joint.values()) == self.count, "quote gap pair inventory mismatch")
        for d in quotes.DIRECTIONS:
            require(sum(self.joint[d,a] for a in quotes.DIRECTIONS)
                    == self.movements["bid_price"].counts[d]
                    and sum(self.joint[b,d] for b in quotes.DIRECTIONS)
                    == self.movements["ask_price"].counts[d],
                    "quote gap pair marginal mismatch")
        return {
            "observation_gaps": {
                "count":self.count, "zero_count":self.zero, "sum_ns":self.total,
                "minimum_ns":self.minimum, "maximum_ns":self.maximum,
            },
            "price_movements": movement,
            "bid_ask_price_direction_pairs": {
                a:{b:self.joint[a,b] for b in quotes.DIRECTIONS} for a in quotes.DIRECTIONS},
        }


class Support:
    def __init__(self):
        self.groups = {(kind,bound):Group() for kind in KINDS for bound in BOUNDS}

    def add(self, kind, gap, before, after):
        require(kind in KINDS, "invalid quote transition kind")
        self.groups[kind,bucket(gap)].add(gap,before,after)

    def report(self, quote_report, segments, increments, span, largest):
        require(type(segments) is int and type(increments) is int
                and 0 <= segments <= increments
                and type(span) is int and span >= 0
                and type(largest) is int and largest >= 0,
                "invalid quote timing reference")
        require(quote_report["segments"] == segments
                and quote_report["within_segment_transitions"] == increments,
                "quote timing reference inventory mismatch")
        whole = Group()
        by_kind = {}
        by_bucket = {bound: Group() for bound in BOUNDS}
        cross = {}
        for kind,expected in zip(KINDS,(segments,increments-segments)):
            subtotal = Group()
            cells = {}
            for bound in BOUNDS:
                group = self.groups[kind,bound]
                cells[str(bound)] = group.report(bound)
                subtotal.merge(group)
                by_bucket[bound].merge(group)
            require(subtotal.count == expected, "quote timing transition kind mismatch")
            by_kind[kind] = subtotal.report()
            cross[kind] = cells
            whole.merge(subtotal)
        total = whole.report()
        require(whole.count == increments and whole.total == span
                and whole.maximum == (largest if increments else None),
                "quote timing span mismatch")
        require(total["price_movements"] == quote_report["price_movements"]
                and total["bid_ask_price_direction_pairs"] == quote_report["bid_ask_price_direction_pairs"],
                "quote timing movement reconciliation mismatch")
        return {
            "gap_bucket_lower_bounds_ns":list(BOUNDS),
            "all_within_segment":total,
            "by_transition_kind":by_kind,
            "by_gap_bucket":{str(b):g.report(b) for b,g in by_bucket.items()},
            "by_transition_kind_and_gap_bucket":cross,
            "reset_boundaries_excluded":True,
            "observation_gaps_are_exchange_latency":False,
            "unobserved_price_path_inferred":False,
            "time_weighted_prices_estimated":False,
            "cross_market_movements_aggregated":False,
        }
