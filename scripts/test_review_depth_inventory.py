"""Exact inventory conservation and selected paired closure regressions."""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import acquire_depth_evidence as acquisition
import review_depth_book as book
import review_depth_grid as grid
import review_depth_inventory as inventory
import test_review_depth_journal as fixtures
from test_qualify_paired_depth import instrument
from test_review_depth_book import populated, row
from test_review_depth_payload import seal

SCRIPT = Path(__file__).with_name("review_depth_inventory.py")


def inspect_events(events, selection, selected_instrument=None):
    selected_instrument = selected_instrument or instrument(selection["market"])
    reconstructed = book.reconstruct(events,selection)
    aligned = grid.inspect_grid(events,selection,selected_instrument,reconstructed)
    return inventory.inventory(events,selection,selected_instrument,reconstructed,aligned)


class InventoryTests(unittest.TestCase):
    def test_each_operation_and_exact_weighted_conservation(self):
        side = inventory.Inventory()
        for price,quantity,snapshot,changed in (
            (100,10,True,True),(90,4,True,True),(100,14,False,True),
            (90,3,False,True),(90,3,False,False),(80,0,False,False),
            (100,0,False,True),(95,2,False,True),
        ):
            self.assertIs(side.apply(price,quantity,snapshot),changed)
            side.observe()
        side.reconcile()
        self.assertEqual(side.levels,{90:3,95:2})
        self.assertEqual(side.quantity,5)
        self.assertEqual(side.weighted,460)
        self.assertEqual(side.minimum,3)
        self.assertEqual(side.maximum,18)
        self.assertEqual(side.counts,{"seed":2,"increase":1,"decrease":1,
                                      "unchanged":1,"absent_delete":1,"delete":1,"insert":1})
        self.assertEqual(side.lots["increase"],4)
        self.assertEqual(side.lots["decrease"],1)
        self.assertEqual(side.tick_lots["delete"],1400)
        self.assertEqual(side.lots["unchanged"],0)

    def test_replacement_is_absolute_not_additive(self):
        side=inventory.Inventory()
        side.apply(1,100,True)
        side.observe()
        side.apply(1,70,False)
        side.observe()
        side.reconcile()
        self.assertEqual(side.quantity,70)
        self.assertEqual(side.lots["decrease"],30)
        self.assertEqual(side.input_lots,170)

    def test_large_integer_units_remain_exact(self):
        side=inventory.Inventory()
        price,quantity=10**55+1,10**55+3
        side.apply(price,quantity,True)
        side.observe()
        side.apply(price,quantity-1,False)
        side.observe()
        side.reconcile()
        self.assertEqual(side.weighted,price*(quantity-1))
        self.assertEqual(side.tick_lots["decrease"],price)

    def test_seed_and_unit_refusals(self):
        for price,quantity in ((0,1),(-1,1),(1,-1),(True,1),(1,False),(1,1.0)):
            with self.subTest(price=price,quantity=quantity),self.assertRaises(ValueError):
                inventory.Inventory().apply(price,quantity,False)
        side=inventory.Inventory()
        with self.assertRaises(ValueError):
            side.apply(1,0,True)
        side.apply(1,1,True)
        with self.assertRaises(ValueError):
            side.apply(1,2,True)
        side.apply(1,0,False)
        with self.assertRaises(ValueError):
            side.observe()

    def test_reconciliation_refuses_corrupt_state_or_flow(self):
        for mutate in (lambda s:setattr(s,"quantity",3),
                       lambda s:setattr(s,"weighted",3),
                       lambda s:s.counts.update({"delete":1}),
                       lambda s:s.lots.update({"increase":1}),
                       lambda s:s.tick_lots.update({"increase":1})):
            side=inventory.Inventory()
            side.apply(10,2,True)
            side.observe()
            mutate(side)
            with self.assertRaises(ValueError):
                side.reconcile()

    def test_side_capacity_limit(self):
        side=inventory.Inventory()
        side.apply(1,1,True)
        side.apply(2,1,True)
        with patch.object(book,"MAX_BOOK_LEVELS",1),self.assertRaises(ValueError):
            side.observe()


class ReconstructionTests(unittest.TestCase):
    def test_both_markets_and_reset_conservation(self):
        for market in ("spot","usd_m_perpetual"):
            _,selection,bundle=populated(market)
            result=inspect_events(bundle["events"],selection)
            self.assertEqual(result["events"],{"snapshot":2,"increment":3,
                "invalidation":4,"invalidation_without_active_segment":2})
            self.assertEqual(result["increment_effects"],{"both_sides":2,
                "bids_only":1,"asks_only":0,"neither_side":0})
            self.assertFalse(result["terminal_active_segment"])
            bids,asks=(result["by_side"][side] for side in book.SIDES)
            self.assertEqual(bids["operation_counts"],{"seed":3,"insert":1,"increase":2,
                "decrease":0,"unchanged":0,"delete":1,"absent_delete":1})
            self.assertEqual(bids["absolute_changed_lots"],{"seed":"7000","insert":"6000",
                "increase":"2000","decrease":"0","unchanged":"0","delete":"2000","absent_delete":"0"})
            self.assertEqual(bids["discarded_at_reset"],{"levels":3,"lots":"13000","tick_lots":"127800000"})
            self.assertEqual(asks["discarded_at_reset"],{"levels":3,"lots":"7000","tick_lots":"73700000"})
            self.assertEqual(bids["terminal_retained"],{"levels":0,"lots":"0","tick_lots":"0"})
            self.assertEqual(bids["minimum_observed_inventory_lots"],"1000")
            self.assertEqual(bids["maximum_observed_inventory_lots"],"11000")
            self.assertEqual(asks["minimum_observed_inventory_lots"],"2000")
            self.assertEqual(asks["maximum_observed_inventory_lots"],"7000")

    def test_terminal_active_segment_is_not_discarded(self):
        _,selection,bundle=populated()
        result=inspect_events(bundle["events"][:-1],selection)
        self.assertTrue(result["terminal_active_segment"])
        bids=result["by_side"]["bids"]
        self.assertEqual(bids["reset_closed_segments"],1)
        self.assertEqual(bids["discarded_at_reset"],{"levels":2,"lots":"11000","tick_lots":"109800000"})
        self.assertEqual(bids["terminal_retained"],{"levels":1,"lots":"2000","tick_lots":"18000000"})

    def test_empty_and_unchanged_updates_are_not_inventory_changes(self):
        _,selection,bundle=populated()
        events=bundle["events"]
        events[2]["Depth"].update(bids=[row(100,2),row(98,0)],asks=[row(101,3)])
        events[3]["Depth"].update(bids=[],asks=[])
        events[7]["Depth"].update(bids=[],asks=[row(110,1)])
        result=inspect_events(events,selection)
        self.assertEqual(result["increment_effects"],{"both_sides":0,"bids_only":0,
                         "asks_only":1,"neither_side":2})
        self.assertEqual(result["by_side"]["asks"]["absolute_changed_lots"]["decrease"],"1000")
        self.assertEqual(result["by_side"]["bids"]["absolute_changed_lots"]["absent_delete"],"0")

    def test_selected_lot_units_not_hardcoded(self):
        _,selection,bundle=populated()
        selected=instrument("spot")
        selected["lot_size"]="0.01"
        result=inspect_events(bundle["events"],selection,selected)
        self.assertEqual(result["by_side"]["bids"]["discarded_at_reset"]["lots"],"1300")

    def test_input_rows_and_segment_top_are_independently_reconciled(self):
        _,selection,bundle=populated()
        events=bundle["events"]
        reconstructed=book.reconstruct(events,selection)
        aligned=grid.inspect_grid(events,selection,instrument("spot"),reconstructed)
        for mutate in (lambda r,g:r["level_operations"]["bids"].update(inserted=5),
                       lambda r,g:g["by_side"]["bids"].update(rows=9),
                       lambda r,g:g["by_side"]["bids"].update(sum_input_row_quantity_lots="1"),
                       lambda r,g:g["segments"][0]["final_top"]["bids"].update(quantity_lots="1"),
                       lambda r,g:g["segments"].pop()):
            r,g=deepcopy(reconstructed),deepcopy(aligned)
            mutate(r,g)
            with self.assertRaises(ValueError):
                inventory.inventory(events,selection,instrument("spot"),r,g)

    def test_inventory_budget_refused_before_success(self):
        _,selection,bundle=populated()
        events=bundle["events"]
        reconstructed=book.reconstruct(events,selection)
        aligned=grid.inspect_grid(events,selection,instrument("spot"),reconstructed)
        for key,value in (("MAX_EVENTS",8),("MAX_TOTAL_LEVELS",14)):
            with patch.object(book,key,value),self.assertRaisesRegex(ValueError,"budget"):
                inventory.inventory(events,selection,instrument("spot"),reconstructed,aligned)


class SelectionTests(unittest.TestCase):
    def setUp(self):
        self.builder=fixtures.PairedTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)

    def test_selected_pair_no_replay_or_cross_market_aggregation(self):
        self.builder.build(seal)
        with patch.object(acquisition.depth_capture_process.subprocess, "Popen") as run:
            result=inventory.verify(self.builder.root,self.builder.selected)
            run.assert_not_called()
        self.assertEqual(result,inventory.verify(self.builder.root,self.builder.selected))
        self.assertTrue(result["selected_inventory_conservation_verified"])
        self.assertTrue(result["batch_payload_hashes_recomputed"])
        self.assertEqual([m["inventory"]["by_side"]["bids"]["discarded_at_reset"]["lots"]
                          for m in result["markets"]],["13000","13000"])
        for key in ("replay_executed","original_exchange_frames_verified",
                    "continuous_market_coverage_verified","market_order_flow_inferred",
                    "cross_market_inventory_aggregated","deployment_authorized"):
            self.assertIs(result[key],False)

    def test_incorrect_payload_hash_prevents_inventory_claim(self):
        def mutate(market,rows,selection,bundle):
            seal(market,rows,selection,bundle)
            if market=="usd_m_perpetual":
                rows[1]["payload_sha256"]="0"*64
        self.builder.build(mutate)
        with self.assertRaisesRegex(ValueError,"batch payload"):
            inventory.verify(self.builder.root,self.builder.selected)

    def test_replacement_during_second_market_refused(self):
        self.builder.build(seal)
        original=inventory.inspect
        def replace(bundle,raw,selection,instrument):
            result=original(bundle,raw,selection,instrument)
            if selection["market"]=="usd_m_perpetual":
                path=self.builder.root/"spot"/"qualified.json"
                replacement=path.with_name("replacement")
                replacement.write_bytes(path.read_bytes())
                os.replace(replacement,path)
            return result
        with patch.object(inventory,"inspect",replace),self.assertRaises(ValueError):
            inventory.verify(self.builder.root,self.builder.selected)

    def test_cli_selected_and_redacted_refusal(self):
        self.builder.build(seal)
        command=[sys.executable,"-B",str(SCRIPT),str(self.builder.root),"--sha256"]
        done=subprocess.run(command+[self.builder.selected],capture_output=True,check=True)
        self.assertEqual(json.loads(done.stdout),inventory.verify(self.builder.root,self.builder.selected))
        refused=subprocess.run(command+["0"*64],capture_output=True)
        self.assertEqual(refused.returncode,1)
        self.assertEqual(refused.stdout,b"")
        self.assertNotIn(str(self.builder.root).encode(),refused.stderr)


if __name__=="__main__":
    unittest.main()
