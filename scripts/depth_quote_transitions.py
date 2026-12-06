"""Exact transition accounting within synchronized retained depth segments.

Only observed endpoints of adjacent normalized events are compared.
A reset closes the series; its next snapshot never forms a transition.
Doubled midpoint avoids division and retains the selected price grid.
"""
from collections import Counter
from fractions import Fraction

SIDES = ("bids", "asks")
DIRECTIONS = ("down", "equal", "up")
TOP_CLASSES = ("price_down", "price_up", "same_price_quantity_down",
               "same_price_quantity_up", "unchanged")
METRICS = ("bid_price", "ask_price", "spread", "doubled_midpoint")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def exact(value):
    require(type(value) is Fraction, "quote movement must use exact fractions")
    return value


def wire(value):
    return {"numerator": str(value.numerator), "denominator": str(value.denominator)}


def direction(delta):
    return "up" if delta > 0 else "down" if delta < 0 else "equal"


class Movement:
    def __init__(self):
        self.counts = Counter()
        self.up = self.down = Fraction(0)
        self.largest = None

    def add(self, delta):
        exact(delta)
        self.counts[direction(delta)] += 1
        self.up += max(delta, 0)
        self.down += max(-delta, 0)
        absolute = abs(delta)
        self.largest = absolute if self.largest is None else max(self.largest, absolute)

    @property
    def count(self):
        return sum(self.counts.values())

    @property
    def net(self):
        return self.up-self.down

    def merge(self, other):
        self.counts.update(other.counts)
        self.up += other.up
        self.down += other.down
        if other.largest is not None:
            self.largest = other.largest if self.largest is None else max(self.largest, other.largest)

    def report(self, expected, endpoint_net):
        require(set(self.counts) <= set(DIRECTIONS)
                and all(type(n) is int and n >= 0 for n in self.counts.values())
                and self.count == expected, "quote movement count mismatch")
        require(self.up >= 0 and self.down >= 0
                and (self.up > 0) == (self.counts["up"] > 0)
                and (self.down > 0) == (self.counts["down"] > 0)
                and self.net == endpoint_net, "quote movement conservation mismatch")
        require((self.largest is None) == (expected == 0), "quote movement extrema mismatch")
        if expected:
            require(0 <= self.largest <= self.up+self.down
                    and self.up <= self.largest*self.counts["up"]
                    and self.down <= self.largest*self.counts["down"],
                    "quote movement extrema mismatch")
        return {"direction_counts": {k:self.counts[k] for k in DIRECTIONS},
                "sum_positive": wire(self.up), "sum_negative_magnitude": wire(self.down),
                "net": wire(self.net), "sum_absolute": wire(self.up+self.down),
                "largest_absolute": None if self.largest is None else wire(self.largest)}


def prices(top):
    require(type(top) is dict and set(top) == set(SIDES), "invalid quote sides")
    for side in SIDES:
        require(type(top[side]) is tuple and len(top[side]) == 2
                and all(exact(v) > 0 for v in top[side]), "invalid quote endpoint")
    bid, ask = (top[s][0] for s in SIDES)
    require(bid < ask, "locked or crossed quote endpoint")
    return {"bid_price": bid, "ask_price": ask, "spread": ask-bid,
            "doubled_midpoint": bid+ask}


class Totals:
    def __init__(self):
        self.movements = {key: Movement() for key in METRICS}
        self.joint = Counter()
        self.top = {side: Counter() for side in SIDES}
        self.same_price_quantity = {side: Movement() for side in SIDES}
        self.quantity_net = {side: Fraction(0) for side in SIDES}
        self.endpoint_net = {key: Fraction(0) for key in METRICS}
        self.segments = self.transitions = 0

    def transition(self, before, after):
        old, new = prices(before), prices(after)
        delta = {key: new[key]-old[key] for key in METRICS}
        for key, value in delta.items():
            self.movements[key].add(value)
        self.joint[direction(delta["bid_price"]), direction(delta["ask_price"])] += 1
        for side in SIDES:
            bp, bq = before[side]
            ap, aq = after[side]
            if ap != bp:
                kind = "price_" + direction(ap-bp)
            else:
                quantity = aq-bq
                self.same_price_quantity[side].add(quantity)
                self.quantity_net[side] += quantity
                kind = "unchanged" if not quantity else "same_price_quantity_" + direction(quantity)
            self.top[side][kind] += 1
        self.transitions += 1

    def finish_segment(self, first, last):
        require(self.segments == 0, "quote segment already closed")
        a, b = prices(first), prices(last)
        self.endpoint_net = {key:b[key]-a[key] for key in METRICS}
        self.segments = 1

    def merge(self, other):
        require(other.segments == 1, "quote aggregate requires closed segment")
        self.segments += 1
        self.transitions += other.transitions
        self.joint.update(other.joint)
        for key in METRICS:
            self.movements[key].merge(other.movements[key])
            self.endpoint_net[key] += other.endpoint_net[key]
        for side in SIDES:
            self.top[side].update(other.top[side])
            self.same_price_quantity[side].merge(other.same_price_quantity[side])
            self.quantity_net[side] += other.quantity_net[side]

    def report(self, expected_segments, expected_transitions, price_changes, level_changes):
        require(self.segments == expected_segments and self.transitions == expected_transitions,
                "quote segment inventory mismatch")
        require(set(self.joint) <= {(a,b) for a in DIRECTIONS for b in DIRECTIONS}
                and all(type(n) is int and n >= 0 for n in self.joint.values())
                and sum(self.joint.values()) == expected_transitions, "quote joint count mismatch")
        movement = {key: self.movements[key].report(expected_transitions,self.endpoint_net[key])
                    for key in METRICS}
        for d in DIRECTIONS:
            require(sum(self.joint[d,a] for a in DIRECTIONS) == self.movements["bid_price"].counts[d]
                    and sum(self.joint[b,d] for b in DIRECTIONS) == self.movements["ask_price"].counts[d],
                    "quote joint marginal mismatch")
        # Spread/midpoint arithmetic must reconcile exactly across every
        # segment, not against a global first/last pair spanning resets.
        for values in (self.endpoint_net, {key:m.net for key,m in self.movements.items()}):
            require(values["spread"] == values["ask_price"]-values["bid_price"]
                    and values["doubled_midpoint"] == values["ask_price"]+values["bid_price"],
                    "quote derived movement mismatch")
        quantities = {}
        for side,key in (("bids","bid_price"),("asks","ask_price")):
            counts = self.top[side]
            require(set(counts) <= set(TOP_CLASSES)
                    and all(type(n) is int and n >= 0 for n in counts.values())
                    and sum(counts.values()) == expected_transitions, "quote top class mismatch")
            require(counts["price_down"] == self.movements[key].counts["down"]
                    and counts["price_up"] == self.movements[key].counts["up"]
                    and counts["price_down"]+counts["price_up"] == price_changes[side]
                    and expected_transitions-counts["unchanged"] == level_changes[side],
                    "quote existing top change mismatch")
            same = self.same_price_quantity[side]
            require(same.counts["down"] == counts["same_price_quantity_down"]
                    and same.counts["up"] == counts["same_price_quantity_up"]
                    and same.counts["equal"] == counts["unchanged"],
                    "quote same-price quantity mismatch")
            quantities[side] = same.report(self.movements[key].counts["equal"],self.quantity_net[side])
        return {"segments":self.segments, "within_segment_transitions":self.transitions,
                "price_movements":movement,
                "bid_ask_price_direction_pairs": {
                    a:{b:self.joint[a,b] for b in DIRECTIONS} for a in DIRECTIONS},
                "top_change_classes": {s:{k:self.top[s][k] for k in TOP_CLASSES} for s in SIDES},
                "same_price_best_quantity_movements": quantities,
                "reset_boundaries_excluded":True,
                "quantity_changes_are_execution_flow":False,
                "unobserved_price_path_inferred":False,
                "cross_market_movements_aggregated":False}


class Segment:
    def __init__(self):
        self.first = self.last = None
        self.totals = Totals()

    def add(self, top):
        prices(top)
        if self.first is None:
            self.first = dict(top)
        else:
            self.totals.transition(self.last,top)
        self.last = dict(top)

    def finish(self, events, price_changes, level_changes):
        require(self.first is not None and self.last is not None and events >= 2,
                "unbridged quote segment")
        self.totals.finish_segment(self.first,self.last)
        self.totals.report(1,events-1,price_changes,level_changes)
        return self.totals
