"""Same-price best-quantity movement by retained quote observation gap.

Quantity differences are meaningful only at the same best price on a side.
They are endpoint changes, not executed volume, additions or cancellations.
A price change is a different top level; its quantity difference is excluded.
"""
from collections import Counter
from fractions import Fraction

import depth_quote_gap_support as gaps
import depth_quote_transitions as quotes

require = quotes.require
SIDES = quotes.SIDES
CLASSES = quotes.TOP_CLASSES


def top_class(old, new):
    if old[0] != new[0]:
        return "price_" + quotes.direction(new[0]-old[0])
    delta = new[1]-old[1]
    return "same_price_quantity_" + quotes.direction(delta) if delta else "unchanged"


def price_direction(kind):
    return kind[6:] if kind.startswith("price_") else "equal"


class Group:
    def __init__(self):
        self.count = 0
        self.top = {side: Counter() for side in SIDES}
        self.quantity = {side: quotes.Movement() for side in SIDES}
        self.quantity_net = {side: Fraction(0) for side in SIDES}
        self.joint = Counter()
        # Quantity movement on one side is further conditioned on the other
        # side's observed top class. There are five mutually exclusive cells.
        self.conditioned = {
            side: {kind: quotes.Movement() for kind in CLASSES} for side in SIDES
        }

    def add(self, old, new):
        quotes.prices(old)
        quotes.prices(new)
        classes = {side: top_class(old[side], new[side]) for side in SIDES}
        self.count += 1
        self.joint[classes["bids"], classes["asks"]] += 1
        for side, other in (("bids", "asks"), ("asks", "bids")):
            kind = classes[side]
            self.top[side][kind] += 1
            if price_direction(kind) == "equal":
                delta = new[side][1]-old[side][1]
                self.quantity[side].add(delta)
                self.quantity_net[side] += delta
                self.conditioned[side][classes[other]].add(delta)

    def merge(self, other):
        self.count += other.count
        self.joint.update(other.joint)
        for side in SIDES:
            self.top[side].update(other.top[side])
            self.quantity[side].merge(other.quantity[side])
            self.quantity_net[side] += other.quantity_net[side]
            for kind in CLASSES:
                self.conditioned[side][kind].merge(other.conditioned[side][kind])

    def report(self, reference):
        require(type(self.count) is int and self.count >= 0
                and reference["observation_gaps"]["count"] == self.count,
                "quantity gap count mismatch")
        require(set(self.joint) <= {(a,b) for a in CLASSES for b in CLASSES}
                and all(type(n) is int and n >= 0 for n in self.joint.values())
                and sum(self.joint.values()) == self.count,
                "quantity gap joint inventory mismatch")
        matrix = {a: {b: self.joint[a,b] for b in CLASSES} for a in CLASSES}
        directions = {a: {b: 0 for b in quotes.DIRECTIONS} for a in quotes.DIRECTIONS}
        for a in CLASSES:
            for b in CLASSES:
                directions[price_direction(a)][price_direction(b)] += matrix[a][b]
        require(directions == reference["bid_ask_price_direction_pairs"],
                "quantity gap joint price projection mismatch")
        quantities, conditioned, classes = {}, {}, {}
        for side, other, key in (("bids", "asks", "bid_price"), ("asks", "bids", "ask_price")):
            counts = self.top[side]
            require(set(counts) <= set(CLASSES)
                    and all(type(n) is int and n >= 0 for n in counts.values())
                    and sum(counts.values()) == self.count,
                    "quantity gap top class mismatch")
            def cell(own, opposite):
                return matrix[own][opposite] if side == "bids" else matrix[opposite][own]
            for kind in CLASSES:
                require(sum(cell(kind, opposite) for opposite in CLASSES) == counts[kind],
                        "quantity gap joint marginal mismatch")
            price = reference["price_movements"][key]["direction_counts"]
            require(counts["price_down"] == price["down"]
                    and counts["price_up"] == price["up"]
                    and self.count-counts["price_down"]-counts["price_up"] == price["equal"],
                    "quantity gap price count mismatch")
            expected = {"down": counts["same_price_quantity_down"],
                        "up": counts["same_price_quantity_up"],
                        "equal": counts["unchanged"]}
            movement = self.quantity[side]
            require(dict((d,movement.counts[d]) for d in quotes.DIRECTIONS) == expected,
                    "quantity gap movement count mismatch")
            quantities[side] = movement.report(price["equal"], self.quantity_net[side])
            classes[side] = {kind: counts[kind] for kind in CLASSES}
            cells = {}
            merged = quotes.Movement()
            for opposite in CLASSES:
                value = self.conditioned[side][opposite]
                want = {"down":cell("same_price_quantity_down", opposite),
                        "up":cell("same_price_quantity_up", opposite),
                        "equal":cell("unchanged", opposite)}
                require({d:value.counts[d] for d in quotes.DIRECTIONS} == want,
                        "quantity gap conditional direction mismatch")
                cells[opposite] = value.report(sum(want.values()), value.net)
                merged.merge(value)
            require(merged.net == self.quantity_net[side]
                    and merged.report(price["equal"], self.quantity_net[side]) == quantities[side],
                    "quantity gap conditional movement mismatch")
            conditioned[side] = cells
        return {
            "transitions": self.count,
            "top_change_classes": classes,
            "bid_ask_top_class_pairs": matrix,
            "same_price_best_quantity_movements": quantities,
            "same_price_quantity_by_opposite_top_class": conditioned,
        }


class Support:
    def __init__(self):
        self.groups = {(kind,bound): Group() for kind in gaps.KINDS for bound in gaps.BOUNDS}

    def add(self, kind, gap, old, new):
        require(kind in gaps.KINDS, "invalid quantity gap transition kind")
        self.groups[kind,gaps.bucket(gap)].add(old,new)

    def report(self, quote_report, gap_report):
        require(gap_report["gap_bucket_lower_bounds_ns"] == list(gaps.BOUNDS),
                "quantity gap bucket inventory mismatch")
        whole = Group()
        by_kind, cross = {}, {}
        by_bucket = {bound: Group() for bound in gaps.BOUNDS}
        for kind in gaps.KINDS:
            subtotal, cells = Group(), {}
            for bound in gaps.BOUNDS:
                group = self.groups[kind,bound]
                cells[str(bound)] = group.report(
                    gap_report["by_transition_kind_and_gap_bucket"][kind][str(bound)])
                subtotal.merge(group)
                by_bucket[bound].merge(group)
            by_kind[kind] = subtotal.report(gap_report["by_transition_kind"][kind])
            cross[kind] = cells
            whole.merge(subtotal)
        total = whole.report(gap_report["all_within_segment"])
        require(total["transitions"] == quote_report["within_segment_transitions"]
                and total["top_change_classes"] == quote_report["top_change_classes"]
                and total["same_price_best_quantity_movements"]
                    == quote_report["same_price_best_quantity_movements"],
                "quantity gap independent quote reconciliation mismatch")
        return {
            "gap_bucket_lower_bounds_ns": list(gaps.BOUNDS),
            "all_within_segment": total,
            "by_transition_kind": by_kind,
            "by_gap_bucket": {
                str(bound): group.report(gap_report["by_gap_bucket"][str(bound)])
                for bound,group in by_bucket.items()},
            "by_transition_kind_and_gap_bucket": cross,
            "reset_boundaries_excluded": True,
            "quantity_comparison_requires_same_best_price": True,
            "quantity_changes_are_execution_flow": False,
            "quantity_changes_are_order_additions_or_cancellations": False,
            "observation_gaps_are_exchange_latency": False,
            "cross_market_movements_aggregated": False,
        }
