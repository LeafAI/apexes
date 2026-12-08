"""Selected signed report partition review regressions (no external service)."""
import argparse
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
import uuid

import attest_execution_export as attest
import canary_audit as audit
import review_execution_windows as review
from test_attest_execution_export import report, selection, IDENTITY, JOURNAL


def identifier(n):
    return str(uuid.UUID(int=n))


START = "2026-12-07T00:00:00.000000001Z"
MID = "2026-12-07T00:00:00.000000002Z"
END = "2026-12-07T00:00:00.000000003Z"
COVERAGE = {"start_inclusive": START, "end_exclusive": END}
WINDOWS = [
    {"start_inclusive": START, "end_exclusive": MID},
    {"start_inclusive": MID, "end_exclusive": END},
]


def fixture():
    full = report()["report"]["value"]
    full["submission_state_counts"] = {"Accepted": 2}
    refusal = {
        "id": identifier(11), "occurred_at": MID, "symbol": "BTCUSDT",
        "venue": "Binance", "asset_class": "Spot", "side": "Buy",
        "order_type": "Limit", "quantity": "1", "price": "5",
        "stop_price": None, "leverage": None, "margin_mode": None,
        "violations": [
            {"code": "max_order_size", "detail": "first"},
            {"code": "max_order_size", "detail": "second"},
            {"code": "insufficient_balance", "detail": "third"},
        ],
    }
    full["pre_trade_risk_refusal_count"] = 1
    full["pre_trade_risk_refusals"] = [refusal]
    windows = []
    for index, span in enumerate(WINDOWS):
        window = report(copy.deepcopy(span))["report"]["value"]
        window.update(snapshot_refusal_count=1,
                      created_order_ids=[identifier(index+1)],
                      fill_ids=[identifier(index+3)],
                      filled_order_ids=[identifier(1)],
                      risk_refusals=[copy.deepcopy(refusal)] if index else [],
                      risk_refusal_counts_by_code={"max_order_size": 1, "insufficient_balance": 1}
                      if index else {})
        window["amounts"] = {
            "quantities": [{
                "instrument": {"venue": "Binance", "asset_class": "Spot",
                               "symbol": "BTCUSDT", "side": "Buy"},
                "fill_count": 1, "quantity": "1.0",
            }],
            "fees_by_asset": {"USDT": "0.10"},
        }
        windows.append(window)
    return full, windows


def selected():
    return {"coverage": COVERAGE, "windows": [{}, {}]}


class ProjectionTests(unittest.TestCase):
    def setUp(self):
        self.full, self.windows = fixture()

    def verify(self):
        return review.review_partition(selected(), self.full, self.windows)

    def test_same_filled_order_may_span_windows(self):
        receipt = self.verify()
        self.assertEqual(receipt["partitioned_order_count"], 2)
        self.assertEqual(receipt["partitioned_fill_count"], 2)
        self.assertEqual(receipt["partitioned_refusal_count"], 1)
        self.assertEqual(receipt["distinct_filled_order_count"], 1)
        self.assertTrue(receipt["native_amount_totals_matched"])

    def test_distinct_products_collapse_only_to_complete_symbol_side(self):
        self.windows[1]["filled_order_ids"] = [identifier(2)]
        self.windows[1]["amounts"]["quantities"][0]["instrument"]["asset_class"] = "Perpetual"
        result = self.verify()
        self.assertEqual(result["distinct_filled_order_count"], 2)
        self.assertTrue(result["native_amount_totals_matched"])

    def test_refusal_shape_and_optional_reduce_only(self):
        for row in (self.full["pre_trade_risk_refusals"][0], self.windows[1]["risk_refusals"][0]):
            row["reduce_only"] = True
            row["price"] = "-1"
        self.verify()
        self.windows[1]["risk_refusals"][0]["reduce_only"] = 1
        with self.assertRaises(ValueError):
            self.verify()

    def test_exact_nanosecond_boundary_and_equivalent_offset(self):
        self.windows[1]["window"] = {
            "start_inclusive": "2026-12-07T09:00:00.000000002+09:00",
            "end_exclusive": "2026-12-07T09:00:00.000000003+09:00",
        }
        self.verify()
        self.windows[1]["risk_refusals"][0]["occurred_at"] = START
        self.full["pre_trade_risk_refusals"][0]["occurred_at"] = START
        with self.assertRaisesRegex(ValueError, "outside selected window"):
            self.verify()

    def test_gap_overlap_reversal_and_partial_inventory_refused(self):
        for mutation in (
            lambda w: w[0]["window"].update(end_exclusive=END),
            lambda w: w[1]["window"].update(start_inclusive=START),
            lambda w: w.reverse(),
            lambda w: w.pop(),
        ):
            with self.subTest(mutation=mutation):
                self.full, self.windows = fixture()
                mutation(self.windows)
                with self.assertRaises(ValueError):
                    self.verify()

    def test_duplicate_ids_with_matching_counts_refused(self):
        for key in ("created_order_ids", "fill_ids"):
            self.full, self.windows = fixture()
            self.windows[1][key] = self.windows[0][key][:]
            with self.assertRaisesRegex(ValueError, "repeated"):
                self.verify()
        self.full, self.windows = fixture()
        self.windows[1]["fill_ids"] *= 2
        with self.assertRaisesRegex(ValueError, "duplicate"):
            self.verify()

    def test_incomplete_count_and_unknown_filled_order_refused(self):
        self.windows[1]["created_order_ids"] = []
        with self.assertRaisesRegex(ValueError, "partition snapshot"):
            self.verify()
        self.full, self.windows = fixture()
        self.windows[1]["filled_order_ids"] = [identifier(99)]
        with self.assertRaisesRegex(ValueError, "absent"):
            self.verify()

    def test_refusal_details_and_distinct_code_counts(self):
        self.windows[1]["risk_refusal_counts_by_code"]["max_order_size"] = 2
        with self.assertRaisesRegex(ValueError, "code counts"):
            self.verify()
        self.full, self.windows = fixture()
        self.windows[1]["risk_refusals"][0]["violations"][0]["detail"] = "tampered"
        with self.assertRaisesRegex(ValueError, "differs"):
            self.verify()

    def test_inconsistent_snapshot_metadata_refused(self):
        for key, value in (("snapshot_journal_sha256", "d"*64),
                           ("snapshot_exceptions", [{"code": "other"}]),
                           ("snapshot_reconciled", False),
                           ("snapshot_order_count", 3),
                           ("snapshot_reservation_breaches", [{"order_id": identifier(1)}]),
                           ("schema", "other")):
            self.full, self.windows = fixture()
            self.windows[1][key] = value
            with self.assertRaisesRegex(ValueError, "differs"):
                self.verify()

    def test_quantity_fee_and_fill_count_mismatch(self):
        for key, val in (("quantity", "1.01"), ("fill_count", 2)):
            self.full, self.windows = fixture()
            self.windows[1]["amounts"]["quantities"][0][key] = val
            with self.assertRaises(ValueError):
                self.verify()
        self.full, self.windows = fixture()
        self.windows[1]["amounts"]["fees_by_asset"] = {"BNB": "0.10"}
        with self.assertRaisesRegex(ValueError, "totals differ"):
            self.verify()

    def test_decimal_precision_and_overflow(self):
        self.full["filled_quantity_by_symbol_side"][0]["quantity"] = "79228162514264337593543950335"
        self.windows[0]["amounts"]["quantities"][0]["quantity"] = "79228162514264337593543950334"
        self.windows[1]["amounts"]["quantities"][0]["quantity"] = "1"
        self.verify()
        for invalid in ("79228162514264337593543950336", "1e0", "-1", "0", "NaN", 1):
            with self.subTest(invalid=invalid):
                self.windows[1]["amounts"]["quantities"][0]["quantity"] = invalid
                with self.assertRaises(ValueError):
                    self.verify()

    def test_warning_only_amounts_retained_structural_amounts_suppressed(self):
        for code, available in (("persisted_reservation_breach", True),
                                ("submission_outcome_unresolved", True),
                                ("positive_fee_without_asset", False)):
            self.full, self.windows = fixture()
            self.full["reconciled"] = False
            self.full["exceptions"] = [{"code": code, "order_id": identifier(1), "fill_id": None}]
            for window in self.windows:
                window["snapshot_reconciled"] = False
                window["snapshot_exceptions"] = copy.deepcopy(self.full["exceptions"])
                if not available:
                    window["amounts"] = None
            result = self.verify()
            self.assertFalse(result["snapshot_reconciled"])
            self.assertEqual(result["native_amount_totals_matched"], available)
            self.windows[0]["amounts"] = None if available else {"quantities": [], "fees_by_asset": {}}
            with self.assertRaises(ValueError):
                self.verify()

    def test_status_count_and_bounds(self):
        self.full["submission_state_counts"] = {"Accepted": 1}
        with self.assertRaisesRegex(ValueError, "status counts"):
            self.verify()
        self.full, self.windows = fixture()
        self.full["order_count"] = review.MAX_ORDERS + 1
        with self.assertRaisesRegex(ValueError, "bounds"):
            self.verify()


class SignedInventoryTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.private = self.root / "private.pem"
        self.public = self.root / "public.pem"
        self.openssl("genpkey", "-algorithm", "ED25519", "-out", self.private)
        self.openssl("pkey", "-in", self.private, "-pubout", "-out", self.public)
        der = self.openssl("pkey", "-pubin", "-in", self.public, "-outform", "DER")
        self.fingerprint = hashlib.sha256(der).hexdigest()
        self.full, self.windows = fixture()
        self.manifest = self.root / "manifest.json"
        self.output = self.root / "review.json"

    def openssl(self, *args):
        return subprocess.run(["openssl", *map(str, args)], check=True,
                              capture_output=True, timeout=10).stdout

    def pin(self, path):
        return {"name": path.name, "sha256": attest.sha(path.read_bytes())}

    def signed(self, name, value, window=None, journal=JOURNAL):
        sel = self.root / (name + "-selection.json")
        exp = self.root / (name + "-report.json")
        sig = self.root / (name + "-signature.bin")
        message = self.root / (name + "-message.bin")
        chosen = selection(window)
        chosen["expected_journal_sha256"] = journal
        sel.write_bytes(audit.canonical(chosen))
        exp.write_bytes(audit.canonical({"schema_version": 1, "database_identity_sha256": IDENTITY,
                                         "report": {"kind": "complete" if window is None else "window",
                                                    "value": value}}))
        message.write_bytes(attest.message(attest.validate_export(sel.read_bytes(), exp.read_bytes())))
        self.openssl("pkeyutl", "-sign", "-inkey", self.private, "-rawin", "-in", message, "-out", sig)
        return {"selection": self.pin(sel), "report": self.pin(exp), "signature": self.pin(sig)}

    def inventory(self):
        return {
            "schema_version": 1, "database_identity_sha256": IDENTITY,
            "journal_sha256": JOURNAL, "signer_key_sha256": self.fingerprint,
            "public_key": self.pin(self.public), "coverage": COVERAGE,
            "complete": self.signed("full", self.full),
            "windows": [self.signed("w"+str(index), val, val["window"])
                        for index, val in enumerate(self.windows)],
        }

    def args(self, value):
        self.manifest.write_bytes(audit.canonical(value))
        return argparse.Namespace(manifest=self.manifest, manifest_sha256=self.pin(self.manifest)["sha256"],
                                  output=self.output)

    def test_verified_receipt_and_no_overwrite(self):
        args = self.args(self.inventory())
        result = review.review(args)
        self.assertEqual(result["manifest_sha256"], args.manifest_sha256)
        self.assertEqual(len(result["exports"]), 3)
        self.assertTrue(result["signatures_verified"])
        for key in ("database_replayed", "exchange_reconciliation_verified", "regulatory_certification"):
            self.assertFalse(result[key])
        self.assertEqual(self.output.read_bytes(), audit.canonical(result))
        self.assertEqual(self.output.stat().st_mode & 0o777, 0o600)
        with self.assertRaises(FileExistsError):
            review.review(args)

    def test_wrong_manifest_pin_and_signature_refused(self):
        chosen = self.inventory()
        args = self.args(chosen)
        args.manifest_sha256 = "0"*64
        with self.assertRaises(ValueError):
            review.review(args)
        signature = self.root / chosen["windows"][0]["signature"]["name"]
        signature.write_bytes(b"\0"*64)
        chosen["windows"][0]["signature"] = self.pin(signature)
        with self.assertRaisesRegex(ValueError, "signature verification failed"):
            review.review(self.args(chosen))
        self.assertFalse(self.output.exists())

    def test_valid_signature_without_independent_journal_pin_refused(self):
        chosen = self.inventory()
        chosen["windows"][0] = self.signed("unpinned", self.windows[0], WINDOWS[0], journal=None)
        with self.assertRaisesRegex(ValueError, "independent journal pin"):
            review.review(self.args(chosen))

    def test_manifest_leaf_and_inventory_guards(self):
        chosen = self.inventory()
        for name in ("../public.pem", "/public.pem", ".", "a/b"):
            bad = copy.deepcopy(chosen)
            bad["public_key"]["name"] = name
            with self.assertRaises(ValueError):
                review.review(self.args(bad))
        bad = copy.deepcopy(chosen)
        bad["windows"][1] = bad["windows"][0]
        with self.assertRaisesRegex(ValueError, "duplicate"):
            review.review(self.args(bad))

    def test_authenticated_but_conflicting_partition_refused(self):
        self.windows[1]["amounts"]["fees_by_asset"] = {"USDT": "0.20"}
        with self.assertRaisesRegex(ValueError, "totals differ"):
            review.review(self.args(self.inventory()))
        self.assertFalse(self.output.exists())

    def test_cli_warning_exit_two_and_receipt(self):
        self.full["reconciled"] = False
        self.full["exceptions"] = [{"code": "submission_outcome_unresolved"}]
        for window in self.windows:
            window["snapshot_reconciled"] = False
            window["snapshot_exceptions"] = copy.deepcopy(self.full["exceptions"])
        args = self.args(self.inventory())
        output = subprocess.run(["python3", str(Path(review.__file__)), "--manifest", str(args.manifest),
                                 "--manifest-sha256", args.manifest_sha256, "--output", str(args.output)],
                                capture_output=True, timeout=20)
        self.assertEqual(output.returncode, 2, output.stderr)
        self.assertEqual(json.loads(output.stdout)["snapshot_exception_count"], 1)
        self.assertTrue(self.output.exists())


if __name__ == "__main__":
    unittest.main()
