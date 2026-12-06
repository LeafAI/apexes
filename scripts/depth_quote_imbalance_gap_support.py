"""Bounded best-level quantity imbalance classes for retained quote endpoints.

No ratio sums are accumulated: arbitrary rational denominators would grow
with the number of observations. Classify exact endpoint ratios and compare
their order, retaining only fixed-size counters. This is not depth-weighted
liquidity, order flow, execution prediction, or a time-weighted statistic.
"""
from collections import Counter
from fractions import Fraction

import depth_quote_gap_support as gaps
import depth_quote_quantity_gap_support as quantities
import depth_quote_transitions as quotes

require = quotes.require
DIRECTIONS = quotes.DIRECTIONS
CLASSES = quantities.CLASSES
BANDS = ("ask_strong", "ask_moderate", "ask_light", "balanced",
         "bid_light", "bid_moderate", "bid_strong")
CLAIMS = (
    "imbalance_is_execution_flow",
    "imbalance_is_full_book_liquidity",
    "imbalance_predicts_price_or_fills",
    "time_weighted_imbalance_estimated",
    "unobserved_quote_path_inferred",
    "cross_market_imbalance_aggregated",
)


def band(bid, ask):
    require(type(bid) is Fraction and type(ask) is Fraction and bid > 0 and ask > 0,
            "invalid imbalance quantities")
    # Compare |bid-ask|/(bid+ask) with fixed thresholds by multiplication.
    diff = bid-ask
    magnitude = abs(diff)
    if not magnitude:
        return "balanced"
    strength = ("strong" if 2*magnitude >= bid+ask else
                "moderate" if 4*magnitude >= bid+ask else "light")
    return ("bid_" if diff > 0 else "ask_")+strength


def top_band(top):
    quotes.prices(top)
    return band(top["bids"][1], top["asks"][1])


def shift(old, new):
    # The ratio (bid-ask)/(bid+ask) is strictly increasing in bid/ask.
    # Positive quantities allow cross multiplication without division.
    return quotes.direction(new["bids"][1]*old["asks"][1]
                            - old["bids"][1]*new["asks"][1])


def dense(counter, keys, expected):
    require(set(counter) <= set(keys)
            and all(type(n) is int and n >= 0 for n in counter.values())
            and sum(counter.values()) == expected, "imbalance count inventory mismatch")
    return {key:counter[key] for key in keys}


class Inventory:
    """Independent observation-band inventory; never joins across segments."""
    def __init__(self):
        self.observed = Counter()
        self.first = self.last = None

    def add(self, top):
        name = top_band(top)
        if self.first is None:
            self.first = name
        self.last = name
        self.observed[name] += 1


class Endpoints:
    def __init__(self):
        self.observed, self.first, self.last = Counter(),Counter(),Counter()
        self.segments = 0

    def add(self, segment, expected, final_top):
        require(type(expected) is int and expected >= 2 and segment.first in BANDS
                and segment.last == top_band(final_top), "invalid imbalance segment boundary")
        dense(segment.observed,BANDS,expected)
        require(segment.observed[segment.first] > 0 and segment.observed[segment.last] > 0,
                "imbalance endpoint missing from inventory")
        if segment.first == segment.last:
            require(segment.observed[segment.first] >= 2, "imbalance repeated endpoint missing")
        self.observed.update(segment.observed)
        self.first[segment.first] += 1
        self.last[segment.last] += 1
        self.segments += 1

    def report(self, segments, transitions, total, first):
        require(type(segments) is int and type(transitions) is int
                and 0 <= segments <= transitions and segments == self.segments,
                "imbalance segment count mismatch")
        observed = dense(self.observed,BANDS,segments+transitions)
        initial = dense(self.first,BANDS,segments)
        final = dense(self.last,BANDS,segments)
        for name in BANDS:
            require(total["before_band_counts"][name]+final[name] == observed[name]
                    and total["after_band_counts"][name]+initial[name] == observed[name]
                    and first["before_band_counts"][name] == initial[name],
                    "imbalance independent observation marginal mismatch")
        return {"segments":segments,"observations":segments+transitions,
                "observed_band_counts":observed,"snapshot_band_counts":initial,
                "terminal_band_counts":final}


class Group:
    def __init__(self):
        self.count = 0
        self.bands = Counter()
        self.directions = Counter()
        self.top_classes = Counter()
        self.price = {d:{key:quotes.Movement() for key in quotes.METRICS}
                      for d in DIRECTIONS}

    def add(self, old, new):
        previous, current = quotes.prices(old),quotes.prices(new)
        a,b = band(old["bids"][1],old["asks"][1]),band(new["bids"][1],new["asks"][1])
        direction = shift(old,new)
        c,d = (quantities.top_class(old[s],new[s]) for s in quotes.SIDES)
        self.count += 1
        self.bands[a,b,direction] += 1
        self.directions[direction] += 1
        self.top_classes[c,d,direction] += 1
        for key in quotes.METRICS:
            self.price[direction][key].add(current[key]-previous[key])

    def merge(self, other):
        self.count += other.count
        self.bands.update(other.bands)
        self.directions.update(other.directions)
        self.top_classes.update(other.top_classes)
        for direction in DIRECTIONS:
            for key in quotes.METRICS:
                self.price[direction][key].merge(other.price[direction][key])

    def report(self, price_ref, quantity_ref):
        n = self.count
        require(type(n) is int and n >= 0 and n == price_ref["observation_gaps"]["count"]
                == quantity_ref["transitions"], "imbalance gap count mismatch")
        directions = dense(self.directions,DIRECTIONS,n)
        dense(self.bands,[(a,b,d) for a in BANDS for b in BANDS for d in DIRECTIONS],n)
        dense(self.top_classes,[(a,b,d) for a in CLASSES for b in CLASSES for d in DIRECTIONS],n)
        for i,a in enumerate(BANDS):
            for j,b in enumerate(BANDS):
                if i != j:
                    direction = "up" if i < j else "down"
                    require(all(self.bands[a,b,d] == 0 for d in DIRECTIONS if d != direction),
                            "imbalance band direction mismatch")
                elif a == "balanced":
                    require(self.bands[a,b,"down"] == self.bands[a,b,"up"] == 0,
                            "imbalance balanced endpoints cannot move")
        for a in CLASSES:
            for b in CLASSES:
                require(sum(self.top_classes[a,b,d] for d in DIRECTIONS)
                        == quantity_ref["bid_ask_top_class_pairs"][a][b],
                        "imbalance top-class projection mismatch")
        # If both prices are retained, opposite quantity movements imply a
        # strict ratio direction. A changed price removes that constraint.
        bid_sign = {"same_price_quantity_down":-1,"unchanged":0,"same_price_quantity_up":1}
        for a,sa in bid_sign.items():
            for b,sb in bid_sign.items():
                if sa == sb and sa != 0:
                    continue
                direction = "up" if sa > sb else "down" if sa < sb else "equal"
                require(all(self.top_classes[a,b,d] == 0 for d in DIRECTIONS if d != direction),
                        "imbalance same-price quantity direction mismatch")
        for d in DIRECTIONS:
            require(sum(self.bands[a,b,d] for a in BANDS for b in BANDS)
                    == sum(self.top_classes[a,b,d] for a in CLASSES for b in CLASSES)
                    == directions[d], "imbalance direction marginal mismatch")
        conditional = {}
        for d in DIRECTIONS:
            moves = self.price[d]
            bid,ask,spread,mid = (moves[key].net for key in quotes.METRICS)
            require(spread == ask-bid and mid == ask+bid, "imbalance conditional price algebra mismatch")
            conditional[d] = {k:m.report(directions[d],m.net) for k,m in moves.items()}
            for i,key in enumerate(("bid_price","ask_price")):
                def own(pair):
                    return pair[i]
                for pd in DIRECTIONS:
                    require(moves[key].counts[pd] == sum(self.top_classes[a,b,d]
                            for a in CLASSES for b in CLASSES
                            if quantities.price_direction(own((a,b))) == pd),
                            "imbalance conditional price direction mismatch")
        for key in quotes.METRICS:
            merged = quotes.Movement()
            for d in DIRECTIONS:
                merged.merge(self.price[d][key])
            require(merged.report(n,merged.net) == price_ref["price_movements"][key],
                    "imbalance conditional price reconciliation mismatch")
        return {
            "transitions":n,
            "direction_counts":directions,
            "before_band_counts":{a:sum(self.bands[a,b,d] for b in BANDS for d in DIRECTIONS) for a in BANDS},
            "after_band_counts":{b:sum(self.bands[a,b,d] for a in BANDS for d in DIRECTIONS) for b in BANDS},
            "band_transition_counts":{a:{b:sum(self.bands[a,b,d] for d in DIRECTIONS) for b in BANDS}
                                      for a in BANDS},
            "within_band_direction_counts":{a:{d:self.bands[a,a,d] for d in DIRECTIONS} for a in BANDS},
            "direction_by_bid_ask_top_class":{a:{b:{d:self.top_classes[a,b,d] for d in DIRECTIONS}
                                              for b in CLASSES} for a in CLASSES},
            "price_movements_by_imbalance_direction":conditional,
        }


class Support:
    def __init__(self):
        self.groups = {(kind,bound):Group() for kind in gaps.KINDS for bound in gaps.BOUNDS}

    def add(self,kind,gap,old,new):
        require(kind in gaps.KINDS,"invalid imbalance transition kind")
        self.groups[kind,gaps.bucket(gap)].add(old,new)

    def report(self, price_ref, quantity_ref, endpoints, segments, transitions):
        require(price_ref["gap_bucket_lower_bounds_ns"] == quantity_ref["gap_bucket_lower_bounds_ns"]
                == list(gaps.BOUNDS),"imbalance gap bounds mismatch")
        whole, by_kind, cross = Group(),{},{}
        buckets = {b:Group() for b in gaps.BOUNDS}
        for kind in gaps.KINDS:
            subtotal, cells = Group(),{}
            for bound in gaps.BOUNDS:
                group = self.groups[kind,bound]
                key = str(bound)
                cells[key] = group.report(price_ref["by_transition_kind_and_gap_bucket"][kind][key],
                                          quantity_ref["by_transition_kind_and_gap_bucket"][kind][key])
                subtotal.merge(group)
                buckets[bound].merge(group)
            by_kind[kind] = subtotal.report(price_ref["by_transition_kind"][kind],
                                            quantity_ref["by_transition_kind"][kind])
            cross[kind] = cells
            whole.merge(subtotal)
        total = whole.report(price_ref["all_within_segment"],quantity_ref["all_within_segment"])
        require(total["transitions"] == transitions and by_kind[gaps.KINDS[0]]["transitions"] == segments,
                "imbalance transition inventory mismatch")
        return {
            "band_order":list(BANDS),
            "absolute_imbalance_strength_thresholds":["1/4","1/2"],
            "strength_thresholds_inclusive":True,
            "gap_bucket_lower_bounds_ns":list(gaps.BOUNDS),
            "observation_inventory":endpoints.report(segments,transitions,total,by_kind[gaps.KINDS[0]]),
            "all_within_segment":total,
            "by_transition_kind":by_kind,
            "by_gap_bucket":{str(b):g.report(price_ref["by_gap_bucket"][str(b)],
                                           quantity_ref["by_gap_bucket"][str(b)]) for b,g in buckets.items()},
            "by_transition_kind_and_gap_bucket":cross,
            "reset_boundaries_excluded":True,
            **dict.fromkeys(CLAIMS,False),
        }
