"""Selected instrument grid, reconstructed book, and pair pinning regressions."""
from copy import deepcopy
from fractions import Fraction as F
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import qualify_paired_depth as paired
import review_depth_book as book
import review_depth_grid as grid
import review_depth_journal as journal
import test_review_depth_journal as fixtures
from test_qualify_paired_depth import instrument
from test_review_depth_book import populated, populate, row
from test_review_depth_journal import serialize, encode, digest


class ExactGridTests(unittest.TestCase):
    def test_decimal_grid_is_exact(self):
        self.assertEqual(grid.units(F("100.50"),F("0.01")),10050)
        self.assertEqual(grid.units(F("0.003"),F("0.001")),3)
        self.assertEqual(grid.units(F(0),F("0.001")),0)
        self.assertEqual(grid.units(F("0.15"),F("0.05")),3)
        self.assertEqual(grid.units(F("0.0000000000000000000000000001"),
                                    F("0.0000000000000000000000000001")),1)

    def test_off_grid_or_wrong_numeric_type(self):
        for value,step in ((F("1.001"),F("0.01")),(F("0.0001"),F("0.001")),
                           (F(-1),F(1)),(F(1),F(0)),(F(1),F(-1)),(1,F(1))):
            with self.subTest(value=value,step=step), self.assertRaises(ValueError):
                grid.units(value,step)

    def test_selected_metadata_identity_and_exact_domain(self):
        for market in paired.MARKETS:
            value = instrument(market)
            self.assertEqual(grid.grid(value,market,"BTCUSDT"),(F("0.01"),F("0.001"),F(1)))
            for key,bad in (("tick_size","0"),("lot_size","1e-3"),("multiplier","-1"),
                            ("tick_size",True),("lot_size","0."+"1"*29),
                            ("tick_size","79228162514264337593543950336"),
                            ("symbol","ETHUSDT"),("venue","Okx"),("base_currency","ETH")):
                wrong = dict(value,**{key:bad})
                with self.subTest(market=market,key=key,bad=bad), self.assertRaises(ValueError):
                    grid.grid(wrong,market,"BTCUSDT")

    def test_large_unit_counts_remain_exact_strings(self):
        value = grid.units(F("79228162514264337593543950335"),
                           F("0.0000000000000000000000000001"))
        rows = grid.Rows()
        rows.add(value,value)
        self.assertEqual(rows.report()["maximum_price_ticks"],str(value))
        self.assertEqual(rows.report()["sum_input_row_quantity_lots"],str(value))

    def test_fraction_wire_must_be_canonical(self):
        self.assertEqual(grid.decode_fraction({"numerator":"1","denominator":"2"}),F(1,2))
        for bad in ({"numerator":"2","denominator":"4"},{"numerator":"01","denominator":"2"},
                    {"numerator":1,"denominator":"2"},{"numerator":"1","denominator":"-2"},
                    {"numerator":"1","denominator":"2","extra":1}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                grid.decode_fraction(bad)


class RowAccountingTests(unittest.TestCase):
    def test_empty_and_deletion_only_rows(self):
        empty = grid.Rows().report()
        self.assertEqual(empty["rows"],0)
        self.assertIsNone(empty["minimum_price_ticks"])
        self.assertIsNone(empty["maximum_positive_quantity_lots"])
        rows = grid.Rows()
        rows.add(100,0)
        rows.add(101,0)
        data = rows.report()
        self.assertEqual(data["zero_quantity_rows"],2)
        self.assertEqual(data["minimum_price_ticks"],"100")
        self.assertIsNone(data["minimum_positive_quantity_lots"])
        self.assertEqual(data["sum_input_row_quantity_lots"],"0")

    def test_merge_reconciles_all_fields(self):
        a,b,whole = grid.Rows(),grid.Rows(),grid.Rows()
        for target,p,q in ((a,10,0),(a,20,3),(b,5,7),(b,50,1)):
            target.add(p,q)
            whole.add(p,q)
        a.merge(b)
        self.assertEqual(a.signature(),whole.signature())
        self.assertEqual(a.report(),whole.report())
        self.assertEqual(a.report()["sum_input_row_quantity_lots"],"11")
        self.assertEqual(a.report()["minimum_positive_quantity_lots"],"1")

    def test_invalid_units_and_corrupt_counts_refused(self):
        for p,q in ((0,1),(-1,1),(1,-1),(True,1),(1,True),(F(1),1)):
            with self.subTest(p=p,q=q),self.assertRaises(ValueError):
                grid.Rows().add(p,q)
        bad = grid.Rows()
        bad.add(1,1)
        bad.zero = 2
        with self.assertRaises(ValueError):
            bad.report()


class ReconstructionTests(unittest.TestCase):
    def inspect(self, market="spot", mutate=None, metadata=None):
        rows, selection, bundle = populated(market)
        if mutate:
            mutate(bundle)
        return grid.inspect(bundle,serialize(rows),selection,metadata or instrument(market))

    def test_exact_counts_and_all_partitions(self):
        for market in paired.MARKETS:
            data = self.inspect(market)
            result = data["grid"]
            self.assertEqual(result["events"],{"snapshot":2,"increment":3,"invalidation":4})
            self.assertEqual(result["overall"]["rows"],15)
            self.assertEqual(result["overall"]["zero_quantity_rows"],3)
            self.assertEqual(result["overall"]["positive_quantity_rows"],12)
            self.assertEqual(result["by_side"]["bids"]["rows"],8)
            self.assertEqual(result["by_side"]["asks"]["rows"],7)
            self.assertEqual(result["by_side"]["bids"]["zero_quantity_rows"],2)
            self.assertEqual(result["by_side"]["asks"]["zero_quantity_rows"],1)
            self.assertEqual(result["by_event_kind"]["snapshot"]["rows"],6)
            self.assertEqual(result["by_event_kind"]["snapshot"]["zero_quantity_rows"],0)
            self.assertEqual(result["by_event_kind"]["increment"]["rows"],9)
            self.assertEqual(result["overall"]["minimum_price_ticks"],"9000")
            self.assertEqual(result["overall"]["maximum_price_ticks"],"11000")
            self.assertEqual(result["overall"]["minimum_positive_quantity_lots"],"1000")
            self.assertEqual(result["overall"]["maximum_positive_quantity_lots"],"6000")
            self.assertFalse(result["sum_input_quantities_are_retained_liquidity"])
            for side in grid.SIDES:
                self.assertEqual(sum(g["rows"] for g in result["by_side_and_event_kind"][side].values()),
                                 result["by_side"][side]["rows"])

    def test_segment_spread_and_final_top_in_selected_units(self):
        result = self.inspect()["grid"]["segments"]
        first,second = result
        self.assertEqual(first["minimum_spread_ticks"],"100")
        self.assertEqual(first["maximum_spread_ticks"],"200")
        self.assertEqual(first["final_spread_ticks"],"150")
        self.assertEqual(first["final_top"]["bids"],{"price_ticks":"10050","quantity_lots":"6000"})
        self.assertEqual(second["final_spread_ticks"],"1900")
        self.assertEqual(second["final_top"]["asks"],{"price_ticks":"10900","quantity_lots":"1000"})
        self.assertEqual((first["start_index"],first["end_index_exclusive"]),(1,4))
        self.assertEqual((second["start_index"],second["end_index_exclusive"]),(6,8))

    def test_off_grid_snapshot_and_delta_are_refused(self):
        for index,side,new in ((1,"bids",[row("100.001",2),row(99,4)]),
                               (1,"asks",[row(101,"0.0001"),row(102,4)]),
                               (2,"bids",[row("100.001",0),row(99,5),row(98,0)]),
                               (2,"asks",[row(101,"3.0001")])):
            def change(bundle):
                bundle["events"][index]["Depth"][side] = new
            with self.subTest(index=index,side=side), self.assertRaises(ValueError):
                self.inspect(mutate=change)

    def test_zero_delete_still_requires_price_grid(self):
        def change(bundle):
            bundle["events"][2]["Depth"]["bids"] = [row(100,0),row(99,5),row("98.001",0)]
        with self.assertRaisesRegex(ValueError,"outside selected instrument grid"):
            self.inspect(mutate=change)

    def test_empty_increment_is_not_an_invalidation(self):
        def change(bundle):
            bundle["events"][3]["Depth"].update(bids=[],asks=[])
        data = self.inspect(mutate=change)["grid"]
        self.assertEqual(data["increments_without_level_rows"],1)
        self.assertEqual(data["events"]["invalidation"],4)
        self.assertEqual(data["events"]["increment"],3)

    def test_independent_selected_step_for_each_market(self):
        spot = self.inspect(metadata=dict(instrument("spot"),tick_size="0.5",lot_size="0.5"))["grid"]
        future = self.inspect("usd_m_perpetual",metadata=dict(instrument("usd_m_perpetual"),
                                                               tick_size="0.25",lot_size="1"))["grid"]
        self.assertEqual(spot["segments"][0]["final_spread_ticks"],"3")
        self.assertEqual(future["segments"][0]["final_spread_ticks"],"6")
        self.assertEqual(spot["segments"][0]["final_top"]["bids"]["quantity_lots"],"12")
        self.assertEqual(future["segments"][0]["final_top"]["bids"]["quantity_lots"],"6")

    def test_reconstruction_accounting_mismatch_refused(self):
        rows,selection,bundle = populated()
        result = book.inspect(bundle,serialize(rows),selection)["book"]
        for key in ("snapshots","increments","invalidations","normalized_level_rows"):
            wrong = deepcopy(result)
            wrong[key] += 1
            with self.subTest(key=key),self.assertRaises(ValueError):
                grid.inspect_grid(bundle["events"],selection,instrument("spot"),wrong)
        wrong = deepcopy(result)
        wrong["level_operations"]["bids"]["deleted"] += 1
        with self.assertRaises(ValueError):
            grid.inspect_grid(bundle["events"],selection,instrument("spot"),wrong)

    def test_work_limits_refuse(self):
        rows,selection,bundle = populated()
        result = book.inspect(bundle,serialize(rows),selection)["book"]
        for module,key,value in ((grid,"MAX_SEGMENTS",1),(book,"MAX_EVENTS",8),
                                  (book,"MAX_TOTAL_LEVELS",14)):
            with self.subTest(key=key),patch.object(module,key,value),self.assertRaises(ValueError):
                grid.inspect_grid(bundle["events"],selection,instrument("spot"),result)


class SelectedPairTests(unittest.TestCase):
    def setUp(self):
        self.builder = fixtures.PairedTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)
        self.builder.build(populate)
        self.root = self.builder.root

    def verify(self):
        return grid.verify(self.root,self.builder.selected)

    def reselect_instrument(self, market, value):
        path = self.root/market
        raw = encode(value)
        (path/"instrument.json").write_bytes(raw)
        selected = json.loads((path/"selection.json").read_bytes())
        selected["sha256"]["instrument.json"] = digest(raw)
        raw = encode(selected)
        (path/"selection.json").write_bytes(raw)
        pair = json.loads((self.root/paired.PAIR_NAME).read_bytes())
        for entry in pair["markets"]:
            if entry["market"] == market:
                entry["selection_sha256"] = digest(raw)
        raw = encode(pair)
        (self.root/paired.PAIR_NAME).write_bytes(raw)
        self.builder.selected = digest(raw)

    def test_exact_selected_pair_and_claim_ceiling(self):
        result = self.verify()
        self.assertEqual(result,self.verify())
        self.assertEqual(result["pair_sha256"],self.builder.selected)
        self.assertEqual(result["kind"],"paired_depth_selected_instrument_grid_review")
        self.assertTrue(result["selected_instrument_grid_alignment_verified"])
        for flag in ("historical_exchange_grid_attested","exchange_order_filter_compliance_verified",
                     "original_exchange_frames_verified","continuous_market_coverage_verified",
                     "execution_replay_equivalence_verified","upstream_completeness_verified",
                     "independently_attested","deployment_authorized","replay_executed"):
            self.assertIs(result[flag],False)
        self.assertEqual([m["market"] for m in result["markets"]],list(paired.MARKETS))

    def test_selected_metadata_cannot_be_substituted_without_digest(self):
        path = self.root/"spot"/"instrument.json"
        path.write_bytes(encode(dict(instrument("spot"),tick_size="0.5")))
        with self.assertRaises(ValueError):
            self.verify()

    def test_reselected_metadata_applies_only_to_its_own_market(self):
        self.reselect_instrument("usd_m_perpetual",dict(instrument("usd_m_perpetual"),tick_size="0.5"))
        result = self.verify()
        self.assertEqual(result["markets"][0]["grid"]["segments"][0]["final_spread_ticks"],"150")
        self.assertEqual(result["markets"][1]["grid"]["segments"][0]["final_spread_ticks"],"3")
        self.reselect_instrument("usd_m_perpetual",dict(instrument("usd_m_perpetual"),tick_size="1"))
        journal.verify(self.root,self.builder.selected)
        with self.assertRaisesRegex(ValueError,"outside selected instrument grid"):
            self.verify()

    def test_instrument_pinned_across_both_market_inspections(self):
        actual = grid.inspect
        def replace(bundle,raw,selection,metadata):
            result = actual(bundle,raw,selection,metadata)
            if selection["market"]=="usd_m_perpetual":
                path = self.root/"spot"/"instrument.json"
                other = self.root/"replacement"
                other.write_bytes(path.read_bytes())
                other.replace(path)
            return result
        with patch.object(grid,"inspect",side_effect=replace), self.assertRaises(ValueError):
            self.verify()

    def test_ambiguous_callback_refused(self):
        with self.assertRaises(ValueError):
            journal.verify(self.root,self.builder.selected,bundle_inspector=journal.inspect,
                           instrument_bundle_inspector=grid.inspect)

    def test_cli_refuses_without_output(self):
        script = Path(grid.__file__).resolve()
        command = [sys.executable,"-B",str(script),str(self.root),"--sha256"]
        output = subprocess.run(command+[self.builder.selected],capture_output=True,check=True)
        self.assertEqual(json.loads(output.stdout),self.verify())
        refused = subprocess.run(command+["0"*64],capture_output=True)
        self.assertEqual(refused.returncode,1)
        self.assertEqual(refused.stdout,b"")
        self.assertNotIn(str(self.root).encode(),refused.stderr)


if __name__ == "__main__":
    unittest.main()
