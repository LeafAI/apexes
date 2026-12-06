"""Independent oracle for gap-conditioned same-price best-quantity changes."""
from copy import deepcopy
from fractions import Fraction as F
from itertools import product
import unittest
from unittest.mock import patch

import depth_quote_quantity_gap_support as quantity
import depth_quote_gap_support as gaps
import depth_quote_transitions as quotes
import review_depth_book as book
import review_depth_inventory as inventory
import test_review_depth_journal as fixtures
from test_review_depth_book import populated, row
from test_review_depth_payload import seal
from test_depth_quote_transitions import top
from test_depth_quote_gap_support import movements, oracle as price_oracle, oracle_bucket

FIRST, NEXT = gaps.KINDS
CLASSES = quantity.CLASSES
SIDES = quantity.SIDES


def classify(old, new):
    p, q = old
    r, s = new
    if r < p:
        return "price_down"
    if r > p:
        return "price_up"
    if s < q:
        return "same_price_quantity_down"
    if s > q:
        return "same_price_quantity_up"
    return "unchanged"


def oracle_group(rows):
    pairs = [(classify(old["bids"], new["bids"]), classify(old["asks"], new["asks"]))
             for _, _, old, new in rows]
    same = {}
    conditioned = {}
    for i, side in enumerate(SIDES):
        same[side] = movements([new[side][1]-old[side][1]
                                for _, _, old, new in rows if old[side][0] == new[side][0]])
        conditioned[side] = {}
        for kind in CLASSES:
            conditioned[side][kind] = movements([
                new[side][1]-old[side][1]
                for (_, _, old, new), pair in zip(rows, pairs)
                if old[side][0] == new[side][0] and pair[1-i] == kind])
    return {
        "transitions": len(rows),
        "top_change_classes": {
            side: {kind: sum(pair[i] == kind for pair in pairs) for kind in CLASSES}
            for i, side in enumerate(SIDES)},
        "bid_ask_top_class_pairs": {
            a: {b: pairs.count((a,b)) for b in CLASSES} for a in CLASSES},
        "same_price_best_quantity_movements": same,
        "same_price_quantity_by_opposite_top_class": conditioned,
    }


def oracle(rows):
    return {
        "gap_bucket_lower_bounds_ns": list(gaps.BOUNDS),
        "all_within_segment": oracle_group(rows),
        "by_transition_kind": {kind: oracle_group([r for r in rows if r[0] == kind])
                               for kind in gaps.KINDS},
        "by_gap_bucket": {str(b): oracle_group([r for r in rows if oracle_bucket(r[1]) == b])
                          for b in gaps.BOUNDS},
        "by_transition_kind_and_gap_bucket": {
            kind: {str(b): oracle_group([r for r in rows if r[0] == kind and oracle_bucket(r[1]) == b])
                   for b in gaps.BOUNDS} for kind in gaps.KINDS},
        "reset_boundaries_excluded": True,
        "quantity_comparison_requires_same_best_price": True,
        "quantity_changes_are_execution_flow": False,
        "quantity_changes_are_order_additions_or_cancellations": False,
        "observation_gaps_are_exchange_latency": False,
        "cross_market_movements_aggregated": False,
    }


def support(rows):
    s = quantity.Support()
    for value in rows:
        s.add(*value)
    return s


def references(rows):
    total = oracle_group(rows)
    return {
        "within_segment_transitions": len(rows),
        "top_change_classes": total["top_change_classes"],
        "same_price_best_quantity_movements": total["same_price_best_quantity_movements"],
    }, price_oracle(rows)


def result(rows):
    return support(rows).report(*references(rows))


def endpoint(price, kind):
    return {
        "price_down": (price-1, F(100)),
        "price_up": (price+1, F(100)),
        "same_price_quantity_down": (price, F(1,4)),
        "same_price_quantity_up": (price, F(5,4)),
        "unchanged": (price, F(1)),
    }[kind]


def all_pairs(kind=FIRST, gap=0):
    return [(kind, gap, top(10,20), {
        "bids": endpoint(F(10),a), "asks": endpoint(F(20),b),
    }) for a,b in product(CLASSES,repeat=2)]


class GroupTests(unittest.TestCase):
    def test_all_25_top_class_pairs_and_conditional_quantities(self):
        rows = all_pairs()
        actual = result(rows)
        self.assertEqual(actual, oracle(rows))
        total = actual["all_within_segment"]
        self.assertEqual(total["bid_ask_top_class_pairs"],
                         {a: dict.fromkeys(CLASSES,1) for a in CLASSES})
        for side in SIDES:
            for cell in total["same_price_quantity_by_opposite_top_class"][side].values():
                self.assertEqual(cell, movements([F(-3,4), F(1,4), F(0)]))

    def test_different_best_price_never_compares_quantity_even_equal_quantity(self):
        rows = [(FIRST, 0, top(10,20,1,100), top(11,19,100,1)),
                (NEXT, 1, top(10,20,1,1), top(11,21,1,1))]
        total = result(rows)["all_within_segment"]
        for side in SIDES:
            self.assertEqual(total["same_price_best_quantity_movements"][side], movements([]))
        self.assertEqual(total["bid_ask_top_class_pairs"]["price_up"]["price_down"], 1)

    def test_mixed_price_and_quantity_change_counts_only_same_price_side(self):
        rows = [(FIRST,1,top(10,20,1,100),top(10,19,3,1))]
        actual = result(rows)["all_within_segment"]
        self.assertEqual(actual["same_price_best_quantity_movements"]["bids"], movements([F(2)]))
        self.assertEqual(actual["same_price_best_quantity_movements"]["asks"], movements([]))
        self.assertEqual(actual["same_price_quantity_by_opposite_top_class"]["bids"]["price_down"],
                         movements([F(2)]))

    def test_zero_gap_and_unchanged_level_are_real_observations(self):
        rows = [(FIRST,0,top(10,20,2,3),top(10,20,2,3))]
        actual = result(rows)
        self.assertEqual(actual["by_gap_bucket"]["0"]["same_price_best_quantity_movements"]["bids"],
                         movements([F(0)]))
        self.assertEqual(actual["by_gap_bucket"]["1"]["same_price_best_quantity_movements"]["bids"],
                         movements([]))

    def test_quantity_fractions_and_large_values_never_float(self):
        rows = [(FIRST,0,top(1,3,F(1,10**28),2**95),top(1,3,F(2,10**28),1)),
                (NEXT,gaps.MAX_GAP,top(1,3,2**95,1),top(1,3,1,F(1,10**28)))]
        self.assertEqual(result(rows),oracle(rows))

    def test_invalid_endpoints_do_not_mutate_group(self):
        g = quantity.Group()
        for bad in ({},top(0,2),top(2,2),top(3,2),top(1,2,0,1)):
            with self.subTest(bad=bad),self.assertRaises(ValueError):
                g.add(top(1,2),bad)
            self.assertEqual(g.report(price_oracle([])["all_within_segment"]),oracle_group([]))

    def test_merge_associative_and_does_not_mutate_source(self):
        rows = all_pairs()
        a,b,c = (quantity.Group() for _ in range(3))
        for g, part in zip((a,b,c),(rows[:10],rows[10:20],rows[20:])):
            for _,_,old,new in part:
                g.add(old,new)
        b.merge(c)
        a.merge(b)
        a.merge(quantity.Group())
        self.assertEqual(a.report(price_oracle(rows)["all_within_segment"]),oracle_group(rows))
        self.assertEqual(c.report(price_oracle(rows[20:])["all_within_segment"]),oracle_group(rows[20:]))


class PartitionTests(unittest.TestCase):
    def test_complete_cross_partition_at_all_gap_boundaries(self):
        rows = []
        for kind,bound in product(gaps.KINDS,gaps.BOUNDS):
            rows.extend(all_pairs(kind,bound))
            if bound:
                rows.extend(all_pairs(kind,bound-1)[::7])
        self.assertEqual(result(rows),oracle(rows))

    def test_empty_inventory(self):
        self.assertEqual(result([]),oracle([]))

    def test_invalid_kind_and_gap_are_nonmutating(self):
        s = quantity.Support()
        for kind,gap in (("reset",1),(FIRST,-1),(NEXT,True),(NEXT,gaps.MAX_GAP+1)):
            with self.subTest(kind=kind,gap=gap),self.assertRaises(ValueError):
                s.add(kind,gap,top(1,2),top(1,2))
            self.assertEqual(s.report(*references([])),oracle([]))

    def test_order_independent_aggregates(self):
        rows = all_pairs(FIRST,0)+all_pairs(NEXT,10**6)
        self.assertEqual(result(rows),result(rows[::-1]))

    def test_independent_global_top_count_reconciliation(self):
        rows = all_pairs()
        q,g = references(rows)
        q["top_change_classes"]["bids"]["unchanged"] += 1
        with self.assertRaisesRegex(ValueError,"independent quote reconciliation"):
            support(rows).report(q,g)

    def test_independent_global_quantity_movement_reconciliation(self):
        rows = all_pairs()
        for side,field in product(SIDES,("sum_positive","sum_negative_magnitude","net",
                                          "sum_absolute","largest_absolute")):
            q,g = references(rows)
            q["same_price_best_quantity_movements"][side][field] = {"numerator":"999","denominator":"1"}
            with self.subTest(side=side,field=field),self.assertRaisesRegex(ValueError,"independent quote reconciliation"):
                support(rows).report(q,g)

    def test_joint_price_projection_independently_checked_per_bucket(self):
        rows = all_pairs()
        q,g = references(rows)
        g["by_transition_kind_and_gap_bucket"][FIRST]["0"]["bid_ask_price_direction_pairs"]["up"]["up"] += 1
        with self.assertRaisesRegex(ValueError,"joint price projection"):
            support(rows).report(q,g)

    def test_swapped_kind_or_bucket_refused(self):
        rows = [(FIRST,1,top(10,20),top(10,20,2,1)),
                (NEXT,10**6,top(10,20),top(11,20,2,1))]
        for key in ((NEXT,1),(FIRST,10**6),(NEXT,10**6)):
            s = support(rows)
            s.groups[FIRST,1],s.groups[key] = s.groups[key],s.groups[FIRST,1]
            with self.subTest(key=key),self.assertRaises(ValueError):
                s.report(*references(rows))

    def test_tampered_joint_and_top_counts_refused(self):
        rows = all_pairs()
        for mutate in (
            lambda g: setattr(g,"count",True),
            lambda g: g.joint.update({("unknown","unchanged"):1}),
            lambda g: g.joint.update({("unchanged","unchanged"):1}),
            lambda g: g.top["bids"].update({"unchanged":1}),
            lambda g: g.top["asks"].update({"unknown":1}),
            lambda g: g.quantity["bids"].counts.update({"up":1}),
            lambda g: g.conditioned["asks"]["unchanged"].counts.update({"up":1}),
        ):
            s = support(rows)
            mutate(s.groups[FIRST,0])
            with self.subTest(mutate=mutate),self.assertRaises(ValueError):
                s.report(*references(rows))

    def test_self_consistent_but_wrong_conditioned_quantity_magnitude_refused(self):
        rows = [(FIRST,0,top(10,20),top(10,20,2,1))]
        s = support(rows)
        m = quotes.Movement()
        m.add(F(2))
        s.groups[FIRST,0].conditioned["bids"]["unchanged"] = m
        with self.assertRaisesRegex(ValueError,"conditional movement mismatch"):
            s.report(*references(rows))

    def test_joint_marginal_refused_even_with_same_price_projection(self):
        rows = [(FIRST,0,top(10,20),top(10,20,2,1))]
        s = support(rows)
        g = s.groups[FIRST,0]
        g.joint.clear()
        g.joint["unchanged","unchanged"] = 1
        with self.assertRaisesRegex(ValueError,"joint marginal"):
            s.report(*references(rows))


class BookTests(unittest.TestCase):
    def test_both_market_books_match_exact_fixture_without_mutating_inputs(self):
        expected = [(FIRST,1,top(100,101,2,3),top(99,101,5,3)),
                    (NEXT,1,top(99,101,5,3),top(F(201,2),102,6,4)),
                    (FIRST,1,top(90,110,1,2),top(90,109,2,1))]
        for market in ("spot","usd_m_perpetual"):
            _,selection,bundle = populated(market)
            original = deepcopy(bundle)
            value = book.reconstruct(bundle["events"],selection)
            self.assertEqual(value["quote_quantity_gap_support"],oracle(expected))
            self.assertEqual(bundle,original)

    def test_reset_gap_and_terminal_segment_excluded_from_comparisons(self):
        _,selection,bundle = populated()
        events = bundle["events"]
        full = book.reconstruct(events,selection)["quote_quantity_gap_support"]
        partial = book.reconstruct(events[:-1],selection)["quote_quantity_gap_support"]
        self.assertEqual(full,partial)
        self.assertEqual(full["all_within_segment"]["transitions"],3)
        self.assertEqual(full["by_transition_kind"][FIRST]["transitions"],2)

    def test_quantity_only_absent_delete_and_empty_increment(self):
        _,selection,bundle = populated()
        events = bundle["events"]
        events[2]["Depth"].update(bids=[row(100,5),row(98,0)],asks=[])
        events[3]["Depth"].update(bids=[],asks=[])
        events[7]["Depth"].update(bids=[],asks=[])
        r = book.reconstruct(events,selection)["quote_quantity_gap_support"]["all_within_segment"]
        self.assertEqual(r["same_price_best_quantity_movements"]["bids"],movements([F(3),F(0),F(0)]))
        self.assertEqual(r["same_price_best_quantity_movements"]["asks"],movements([F(0)]*3))
        self.assertEqual(r["bid_ask_top_class_pairs"]["unchanged"]["unchanged"],2)

    def test_equal_timestamp_retains_quantity_observation(self):
        _,selection,bundle = populated()
        events = bundle["events"]
        events[2]["Depth"]["timestamp"] = events[1]["Depth"]["timestamp"]
        events[2]["Depth"].update(bids=[row(100,5)],asks=[])
        r = book.reconstruct(events,selection)["quote_quantity_gap_support"]["by_gap_bucket"]["0"]
        self.assertEqual(r["same_price_best_quantity_movements"]["bids"],movements([F(3)]))

    def test_selected_pair_reconstructs_each_market_independently(self):
        fixture = fixtures.PairedTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.build(seal)
        result = inventory.verify(fixture.root,fixture.selected)
        self.assertEqual(result,inventory.verify(fixture.root,fixture.selected))
        for market in result["markets"]:
            b = market["book"]
            value = b["quote_quantity_gap_support"]
            self.assertEqual(value["all_within_segment"]["same_price_best_quantity_movements"],
                             b["quote_transitions"]["same_price_best_quantity_movements"])
            self.assertFalse(value["cross_market_movements_aggregated"])
            self.assertFalse(value["quantity_changes_are_execution_flow"])
        self.assertFalse(result["deployment_authorized"])

    def test_late_selected_byte_mutation_refused(self):
        fixture = fixtures.PairedTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.build(seal)
        original = quantity.Support.report
        path = fixture.root/"spot"/"qualified.json"
        def changed(s,*args):
            r = original(s,*args)
            path.write_bytes(path.read_bytes()+b" ")
            return r
        with patch.object(quantity.Support,"report",changed),self.assertRaises(ValueError):
            inventory.verify(fixture.root,fixture.selected)


if __name__=="__main__":
    unittest.main()
