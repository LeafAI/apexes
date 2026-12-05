"""Synthetic selected receipt closure tests; no provider or order access."""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import qualify_queue_calibration as base
import review_queue_source_closure as closure
from test_qualify_queue_calibration import FIXTURE, encode, fixture_report


def receipts(inputs):
    market = {"schema_version": 1, "kind": "queue_normalized_market_receipt",
              "source": inputs["market_source"], "venue": inputs["venue"], "symbol": inputs["symbol"],
              "start": "2026-01-01T00:00:00Z", "end_inclusive": "2026-01-01T00:01:00Z",
              "snapshots": [deepcopy(row["snapshot"]) for row in inputs["observations"]],
              "trades": [deepcopy(t) for row in inputs["observations"] for t in row["trades"]]}
    orders = {"schema_version":1, "kind":"queue_normalized_order_receipt",
              "source":inputs["order_fill_source"], "venue":inputs["venue"], "symbol":inputs["symbol"],
              "orders":[]}
    for index,row in enumerate(inputs["observations"]):
        order = {key:row[key] for key in ("order_id","accepted_at","observed_until","side",
                                           "limit_price","quantity")}
        order["state_at_horizon"] = "filled" if row["observed_filled"] == row["quantity"] else "resting"
        order["fills"] = [] if row["observed_filled"] == "0" else [{
            "fill_id":f"fill-{index}","timestamp":row["observed_until"],
            "price":row["limit_price"],"quantity":row["observed_filled"],"liquidity":"maker"}]
        orders["orders"].append(order)
    return market,orders


class ReconcileTests(unittest.TestCase):
    def setUp(self):
        self.inputs = json.loads(FIXTURE.read_bytes())
        self.report = fixture_report(self.inputs)
        self.market,self.orders = receipts(self.inputs)

    def reconcile(self):
        return closure.reconcile(self.inputs,self.report,self.market,self.orders)

    def test_exact_source_closure_and_split_counts(self):
        result = self.reconcile()
        self.assertEqual(result["market_snapshot_rows"],4)
        self.assertEqual(result["selected_snapshot_rows"],4)
        self.assertEqual(result["selected_trade_rows"],4)
        self.assertEqual(result["trade_rows_outside_sample_windows"],0)
        self.assertEqual(result["maker_fill_rows"],3)
        self.assertEqual(result["sample_counts"]["training"],{
            "samples":2,"trade_rows":2,"maker_fill_rows":2,
            "zero_fill_samples":0,"full_fill_samples":0})
        self.assertEqual(result["sample_counts"]["holdout"],{
            "samples":2,"trade_rows":2,"maker_fill_rows":1,
            "zero_fill_samples":1,"full_fill_samples":0})

    def test_extra_prints_at_acceptance_and_between_samples_are_outside_window(self):
        extra = deepcopy(self.market["trades"][0])
        extra.update(trade_id="outside",timestamp=self.inputs["observations"][0]["accepted_at"])
        self.market["trades"].insert(0,extra)
        extra2 = deepcopy(extra)
        extra2.update(trade_id="gap",timestamp="2026-01-01T00:00:15Z")
        self.market["trades"].insert(2,extra2)
        result=self.reconcile()
        self.assertEqual(result["trade_rows_outside_sample_windows"],2)

    def test_omitted_ineligible_trade_including_horizon_boundary_refused(self):
        extra=deepcopy(self.market["trades"][0])
        extra.update(trade_id="ineligible",side="Buy",timestamp=self.inputs["observations"][0]["observed_until"])
        self.market["trades"].insert(1,extra)
        with self.assertRaisesRegex(ValueError,"trade window"):
            self.reconcile()

    def test_same_timestamp_tape_order_preserved(self):
        extra=deepcopy(self.market["trades"][0])
        extra.update(trade_id="equal-time",side="Buy")
        self.inputs["observations"][0]["trades"].append(extra)
        self.market["trades"].insert(1,extra)
        self.reconcile()
        self.market["trades"][0],self.market["trades"][1]=self.market["trades"][1],self.market["trades"][0]
        with self.assertRaisesRegex(ValueError,"trade window"):
            self.reconcile()

    def test_more_recent_snapshot_refused(self):
        extra=deepcopy(self.market["snapshots"][0])
        extra.update(timestamp=self.inputs["observations"][0]["accepted_at"],sequence=999)
        self.market["snapshots"].insert(1,extra)
        with self.assertRaisesRegex(ValueError,"latest selected"):
            self.reconcile()

    def test_equal_timestamp_snapshot_is_ambiguous(self):
        self.market["snapshots"].insert(1,deepcopy(self.market["snapshots"][0]))
        with self.assertRaisesRegex(ValueError,"ambiguous"):
            self.reconcile()

    def test_snapshot_level_change_refused(self):
        self.market["snapshots"][0]["bids"][0]["quantity"]="9"
        with self.assertRaisesRegex(ValueError,"snapshot differs"):
            self.reconcile()

    def test_exact_decimal_and_timezone_equivalence(self):
        self.market["snapshots"][0]["bids"][0]["quantity"]="8.000"
        self.market["snapshots"][0]["timestamp"]="2026-01-01T09:00:09.950000+09:00"
        self.market["trades"][0]["price"]="100.00"
        self.orders["orders"][0]["fills"][0]["quantity"]="2.000"
        self.reconcile()

    def test_source_window_and_identity_refused(self):
        for key,value in (("end_inclusive","2026-01-01T00:00:11Z"),
                          ("source","other"),("venue","Okx")):
            original=self.market[key]
            self.market[key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):
                self.reconcile()
            self.market[key]=original

    def test_duplicate_trade_id_even_outside_samples_refused(self):
        extra=deepcopy(self.market["trades"][0])
        extra["timestamp"]="2026-01-01T00:00:00Z"
        self.market["trades"].insert(0,extra)
        with self.assertRaisesRegex(ValueError,"duplicate source trade"):
            self.reconcile()

    def test_multiple_maker_fills_sum_exactly(self):
        fill=self.orders["orders"][0]["fills"][0]
        first=deepcopy(fill)
        first.update(fill_id="partial-first",quantity="0.125")
        fill["quantity"]="1.875"
        self.orders["orders"][0]["fills"].insert(0,first)
        self.assertEqual(self.reconcile()["maker_fill_rows"],4)

    def test_label_difference_even_if_receipt_internally_valid(self):
        self.orders["orders"][0]["fills"][0]["quantity"]="1"
        with self.assertRaisesRegex(ValueError,"maker label"):
            self.reconcile()

    def test_fill_scope_liquidity_and_horizon_refusals(self):
        fill=self.orders["orders"][0]["fills"][0]
        for key,bad in (("liquidity","taker"),("price","101"),("quantity","5"),
                        ("timestamp",self.inputs["observations"][0]["accepted_at"]),
                        ("timestamp","2026-01-01T00:00:14Z")):
            original=fill[key]
            fill[key]=bad
            with self.subTest(key=key),self.assertRaises(ValueError):
                self.reconcile()
            fill[key]=original
        self.orders["orders"][0]["state_at_horizon"]="cancelled"
        with self.assertRaisesRegex(ValueError,"horizon state"):
            self.reconcile()

    def test_order_and_fill_identity_duplicate_refusals(self):
        first,second=self.orders["orders"][:2]
        second["fills"][0]["fill_id"]=first["fills"][0]["fill_id"]
        with self.assertRaisesRegex(ValueError,"duplicate or invalid fill"):
            self.reconcile()
        second["fills"][0]["fill_id"]="unique"
        second["order_id"]=first["order_id"]
        with self.assertRaisesRegex(ValueError,"duplicate or invalid order"):
            self.reconcile()

    def test_unrelated_order_receipt_refused(self):
        self.orders["orders"][0]["order_id"]="unrelated"
        with self.assertRaisesRegex(ValueError,"maker label"):
            self.reconcile()

    def test_market_and_fill_budgets(self):
        with patch.object(closure.numeric,"MAX_MARKET_ROWS",3),self.assertRaises(ValueError):
            self.reconcile()
        with patch.object(closure,"MAX_ROWS",2),self.assertRaisesRegex(ValueError,"fill row budget"):
            self.reconcile()

    def test_tampered_report_refused_before_source_reconciliation(self):
        self.report["holdout_predictions"][0]["predicted_filled"]="0"
        with patch.object(closure,"market_index") as market,self.assertRaises(ValueError):
            self.reconcile()
        market.assert_not_called()


class SelectionTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        inputs=json.loads(FIXTURE.read_bytes())
        report=fixture_report(inputs)
        market,orders=receipts(inputs)
        raw,report=encode(inputs),encode(report)
        selected=base.selection_bytes(base.selection_for(raw,report,"a"*64))
        market,orders=encode(market),encode(orders)
        self.marker={"schema_version":1,"kind":"queue_calibration_source_selection",
                     "calibration_sha256":base.digest(selected),"market_sha256":base.digest(market),
                     "orders_sha256":base.digest(orders)}
        for name,data in (("selection.json",selected),("input.json",raw),("report.json",report),
                          ("market.json",market),("orders.json",orders)):
            (self.root/name).write_bytes(data)
        self.digest=self.write_marker()

    def write_marker(self):
        raw=encode(self.marker)
        (self.root/"source-selection.json").write_bytes(raw)
        return base.digest(raw)

    def test_selected_cli_and_claim_boundaries(self):
        result=closure.review(self.root,self.digest)
        self.assertTrue(result["normalized_receipts_reconciled"])
        for key in ("independent_provenance_verified","market_completeness_verified",
                    "continuous_order_lifecycle_verified","queue_position_verified",
                    "empirical_calibration_qualified","deployment_authorized"):
            self.assertIs(result[key],False)
        cmd=[sys.executable,"-B",str(Path(closure.__file__).resolve()),str(self.root),"--sha256"]
        success=subprocess.run(cmd+[self.digest],capture_output=True,check=True)
        self.assertEqual(json.loads(success.stdout),result)
        refused=subprocess.run(cmd+["0"*64],capture_output=True)
        self.assertEqual(refused.returncode,1)
        self.assertEqual(refused.stdout,b"")
        self.assertNotIn(str(self.root).encode(),refused.stderr)

    def test_every_selected_leaf_digest_is_required(self):
        for name in ("selection.json","input.json","report.json","market.json","orders.json"):
            path=self.root/name
            raw=path.read_bytes()
            path.write_bytes(raw+b" ")
            with self.subTest(name=name),self.assertRaises(ValueError):
                closure.review(self.root,self.digest)
            path.write_bytes(raw)

    def test_same_bytes_replacement_detected_after_reconciliation(self):
        original=closure.reconcile
        def replace(*args):
            result=original(*args)
            path=self.root/"market.json"
            replacement=self.root/"replacement"
            replacement.write_bytes(path.read_bytes())
            os.replace(replacement,path)
            return result
        with patch.object(closure,"reconcile",replace),self.assertRaises(ValueError):
            closure.review(self.root,self.digest)

    def test_invalid_marker_even_if_rehashed(self):
        self.marker["schema_version"]=True
        with self.assertRaises(ValueError):
            closure.review(self.root,self.write_marker())

    def test_symlink_receipt_refused(self):
        path=self.root/"orders.json"
        actual=self.root/"actual"
        path.rename(actual)
        path.symlink_to(actual)
        with self.assertRaises(OSError):
            closure.review(self.root,self.digest)


if __name__=="__main__":
    unittest.main()
