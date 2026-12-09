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
    # One filled order spans both windows; the other was cancelled unfilled.
    full["order_status_counts"] = {"Filled": 1, "Cancelled": 1}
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



def reservation(order=1, fills=(3, 4)):
    return {
        "order_id": identifier(order),
        "spend_asset": "USDT", "receipt_asset": "BTC",
        "reserved_amount": "10.00", "owned_quantity": None,
        "reference_price": "5.00", "market_buy_cap": None,
        "commission_rate": "0.001", "commission_observed_at": START,
        "discount_asset": None, "discount_amount": None,
        "discount_price": None, "discount_observed_at": None,
        "parent_allocation_id": identifier(40),
        "fill_ids": [identifier(fill) for fill in fills],
    }


def sync_snapshot(full, windows):
    full["reconciled"] = not full["exceptions"]
    structural = any(row["code"] not in review.WARNING_ONLY for row in full["exceptions"])
    for window in windows:
        window["snapshot_reconciled"] = full["reconciled"]
        window["snapshot_exceptions"] = copy.deepcopy(full["exceptions"])
        window["snapshot_reservation_breaches"] = copy.deepcopy(full["reservation_breaches"])
        if structural:
            window["amounts"] = None


def mark_exception(full, windows, code, order=1, fill=None):
    full["exceptions"].append({
        "code": code, "order_id": identifier(order),
        "fill_id": identifier(fill) if fill is not None else None,
    })
    if code == "persisted_reservation_breach":
        full["reservation_breach_orders"] += 1
        full["reservation_breaches"].append(reservation(order))
    elif code == "submission_outcome_unresolved":
        full["unresolved_submissions"] += 1
    elif code == "positive_fee_without_asset":
        full["unpriced_fee_count"] += 1
    sync_snapshot(full, windows)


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
            mark_exception(self.full, self.windows, code, fill=None if available else 3)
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


class IdentityIntegrityTests(unittest.TestCase):
    setUp = ProjectionTests.setUp
    verify = ProjectionTests.verify

    def test_valid_exception_inventory_preserves_diagnostic_amounts(self):
        mark_exception(self.full, self.windows, "persisted_reservation_breach")
        mark_exception(self.full, self.windows, "submission_outcome_unresolved")
        result = self.verify()
        self.assertTrue(result["native_amount_totals_matched"])
        self.assertFalse(result["snapshot_reconciled"])
        self.assertEqual(result["snapshot_exception_count"], 2)

    def test_reject_unknown_or_malformed_exception_shape(self):
        for row in (
            {"code": "persisted_reservation_breach"},
            {"code": "invented", "order_id": identifier(1), "fill_id": None},
            {"code": "unknown_fill_venue", "order_id": identifier(1), "fill_id": None},
            {"code": "invalid_order_price", "order_id": identifier(1), "fill_id": identifier(3)},
            {"code": "invalid_order_price", "order_id": None, "fill_id": None},
            {"code": "invalid_order_price", "order_id": identifier(1), "fill_id": None, "extra": True},
            {"code": "invalid_order_price", "order_id": "not-an-id", "fill_id": None},
        ):
            with self.subTest(row=row):
                self.full, self.windows = fixture()
                self.full["exceptions"] = [row]
                sync_snapshot(self.full, self.windows)
                with self.assertRaises((ValueError, TypeError)):
                    self.verify()

    def test_duplicate_exception_cannot_inflate_counts(self):
        mark_exception(self.full, self.windows, "submission_outcome_unresolved")
        self.full["exceptions"] *= 2
        self.full["unresolved_submissions"] = 2
        sync_snapshot(self.full, self.windows)
        with self.assertRaisesRegex(ValueError, "duplicate snapshot exception"):
            self.verify()

    def test_exception_counters_require_exact_evidence(self):
        for counter, code, fill in (
            ("unresolved_submissions", "submission_outcome_unresolved", None),
            ("reservation_breach_orders", "persisted_reservation_breach", None),
            ("unpriced_fee_count", "positive_fee_without_asset", 3),
        ):
            with self.subTest(counter=counter):
                self.full, self.windows = fixture()
                self.full[counter] = 1
                with self.assertRaisesRegex(ValueError, "exception count mismatch"):
                    self.verify()
                self.full, self.windows = fixture()
                mark_exception(self.full, self.windows, code, fill=fill)
                self.full[counter] = 0
                with self.assertRaisesRegex(ValueError, "exception count mismatch"):
                    self.verify()

    def test_working_identity_exception_bound(self):
        mark_exception(self.full, self.windows, "working_order_without_exchange_identity")
        with self.assertRaisesRegex(ValueError, "exceeds working orders"):
            self.verify()
        self.full["order_status_counts"] = {"Filled": 1, "New": 1}
        self.full["working_orders"] = 1
        self.verify()

    def test_unresolved_states_require_corresponding_diagnostics(self):
        for state in ("Submitting", "Uncertain"):
            with self.subTest(state=state):
                self.full, self.windows = fixture()
                self.full["submission_state_counts"] = {"Accepted": 1, state: 1}
                with self.assertRaisesRegex(ValueError, "below state inventory"):
                    self.verify()
                mark_exception(self.full, self.windows, "submission_outcome_unresolved")
                self.verify()

    def test_unknown_states_are_structural_and_not_silently_qualified(self):
        self.full["submission_state_counts"] = {"Accepted": 1, "Unknown": 1}
        with self.assertRaisesRegex(ValueError, "unknown submission state"):
            self.verify()
        mark_exception(self.full, self.windows, "unknown_submission_state")
        with self.assertRaisesRegex(ValueError, "lacks unresolved"):
            self.verify()
        mark_exception(self.full, self.windows, "submission_outcome_unresolved")
        self.assertFalse(self.verify()["native_amount_totals_matched"])
        self.full, self.windows = fixture()
        self.full["order_status_counts"] = {"Filled": 1, "Unknown": 1}
        with self.assertRaisesRegex(ValueError, "unknown order status"):
            self.verify()
        mark_exception(self.full, self.windows, "order_status_fill_quantity_mismatch")
        self.assertFalse(self.verify()["native_amount_totals_matched"])

    def test_missing_exception_order_and_fill_refused(self):
        mark_exception(self.full, self.windows, "invalid_order_price", order=99)
        with self.assertRaisesRegex(ValueError, "exception order absent"):
            self.verify()
        self.full, self.windows = fixture()
        mark_exception(self.full, self.windows, "invalid_fill_amount", fill=99)
        with self.assertRaisesRegex(ValueError, "fill absent"):
            self.verify()

    def test_exception_fill_owner_must_appear_in_its_own_window(self):
        mark_exception(self.full, self.windows, "invalid_fill_amount", order=2, fill=3)
        with self.assertRaisesRegex(ValueError, "owner absent"):
            self.verify()

    def test_one_fill_cannot_have_conflicting_exception_owners(self):
        mark_exception(self.full, self.windows, "invalid_fill_amount", order=1, fill=3)
        mark_exception(self.full, self.windows, "unknown_fill_side", order=2, fill=3)
        with self.assertRaisesRegex(ValueError, "conflicting retained fill ownership"):
            self.verify()

    def test_orphan_requires_explicit_fill_and_absent_order(self):
        self.windows[1]["filled_order_ids"] = [identifier(99)]
        mark_exception(self.full, self.windows, "orphan_fill_without_order", order=99, fill=4)
        self.assertFalse(self.verify()["native_amount_totals_matched"])
        self.full["exceptions"] = []
        mark_exception(self.full, self.windows, "invalid_order_price")
        with self.assertRaisesRegex(ValueError, "without orphan exception"):
            self.verify()

    def test_orphan_claim_cannot_reference_created_order(self):
        mark_exception(self.full, self.windows, "orphan_fill_without_order", fill=3)
        with self.assertRaisesRegex(ValueError, "orphan order present"):
            self.verify()

    def test_orphan_cannot_also_carry_matched_order_diagnostics(self):
        self.windows[1]["filled_order_ids"] = [identifier(99)]
        mark_exception(self.full, self.windows, "orphan_fill_without_order", order=99, fill=4)
        mark_exception(self.full, self.windows, "invalid_fill_amount", order=99, fill=4)
        with self.assertRaisesRegex(ValueError, "conflicting exception"):
            self.verify()

    def test_creation_window_causality_requires_explicit_corruption_evidence(self):
        self.windows[0]["filled_order_ids"] = [identifier(2)]
        self.windows[1]["filled_order_ids"] = [identifier(2)]
        with self.assertRaisesRegex(ValueError, "precedes creation"):
            self.verify()
        mark_exception(self.full, self.windows, "fill_predates_order_creation", order=2, fill=3)
        self.assertFalse(self.verify()["native_amount_totals_matched"])
        self.full["exceptions"][0]["fill_id"] = identifier(4)
        sync_snapshot(self.full, self.windows)
        with self.assertRaisesRegex(ValueError, "precedes creation"):
            self.verify()

    def test_reservation_breach_rows_must_match_warning_orders(self):
        mark_exception(self.full, self.windows, "persisted_reservation_breach")
        for bad in ([], [reservation(2)], [reservation(1), reservation(1)]):
            with self.subTest(bad=bad):
                self.full["reservation_breaches"] = bad
                sync_snapshot(self.full, self.windows)
                with self.assertRaises(ValueError):
                    self.verify()

    def test_reservation_diagnostic_fields_are_typed_without_claiming_validity(self):
        mark_exception(self.full, self.windows, "persisted_reservation_breach")
        self.full["reservation_breaches"][0]["reserved_amount"] = "-1.00"
        sync_snapshot(self.full, self.windows)
        self.verify()
        for key, value in (
            ("reserved_amount", 1), ("owned_quantity", "1e3"),
            ("discount_amount", "79228162514264337593543950336"),
            ("reference_price", "--1"), ("commission_observed_at", "2026-12-07"),
            ("discount_observed_at", "2026-12-07T00:00:00+00:99"),
            ("parent_allocation_id", "wrong"), ("spend_asset", ["USDT"]),
            ("fill_ids", [identifier(3), identifier(3)]),
        ):
            with self.subTest(key=key, value=value):
                self.full["reservation_breaches"] = [reservation()]
                self.full["reservation_breaches"][0][key] = value
                sync_snapshot(self.full, self.windows)
                with self.assertRaises(ValueError):
                    self.verify()

    def test_breach_fill_ids_must_exist_and_belong_to_window_order(self):
        mark_exception(self.full, self.windows, "persisted_reservation_breach")
        self.full["reservation_breaches"][0]["fill_ids"] = [identifier(3), identifier(4), identifier(99)]
        sync_snapshot(self.full, self.windows)
        with self.assertRaisesRegex(ValueError, "fill absent"):
            self.verify()
        self.full["reservation_breaches"] = [reservation()]
        self.windows[1]["filled_order_ids"] = [identifier(2)]
        sync_snapshot(self.full, self.windows)
        with self.assertRaisesRegex(ValueError, "owner absent"):
            self.verify()

    def test_breach_fill_cannot_belong_to_two_reservations(self):
        mark_exception(self.full, self.windows, "persisted_reservation_breach")
        mark_exception(self.full, self.windows, "persisted_reservation_breach", order=2)
        with self.assertRaisesRegex(ValueError, "reservation fill repeated"):
            self.verify()
        self.full["reservation_breaches"][0]["fill_ids"] = [identifier(3)]
        self.full["reservation_breaches"][1]["fill_ids"] = [identifier(4)]
        self.windows[1]["filled_order_ids"] = [identifier(2)]
        sync_snapshot(self.full, self.windows)
        self.verify()

    def test_reservation_link_and_exception_link_must_agree(self):
        mark_exception(self.full, self.windows, "persisted_reservation_breach")
        mark_exception(self.full, self.windows, "invalid_fill_amount", order=2, fill=3)
        with self.assertRaisesRegex(ValueError, "conflicting retained fill ownership"):
            self.verify()

    def test_known_links_cannot_consume_fills_needed_for_other_orders(self):
        self.windows[1]["fill_ids"] = [identifier(4), identifier(5)]
        self.windows[1]["filled_order_ids"] = [identifier(1), identifier(2)]
        self.full["fill_count"] = 3
        for window in self.windows:
            window["snapshot_fill_count"] = 3
        mark_exception(self.full, self.windows, "persisted_reservation_breach")
        self.full["reservation_breaches"][0]["fill_ids"] = [identifier(3), identifier(4), identifier(5)]
        sync_snapshot(self.full, self.windows)
        with self.assertRaisesRegex(ValueError, "cannot cover retained order identities"):
            self.verify()

    def test_fill_status_lower_bound_only_applies_to_available_amounts(self):
        self.full["order_status_counts"] = {"Filled": 2}
        with self.assertRaisesRegex(ValueError, "below completed and partial"):
            self.verify()
        mark_exception(self.full, self.windows, "order_status_fill_quantity_mismatch", order=2)
        self.assertFalse(self.verify()["native_amount_totals_matched"])

    def test_breach_inventory_must_cover_known_exception_fills(self):
        mark_exception(self.full, self.windows, "persisted_reservation_breach")
        mark_exception(self.full, self.windows, "invalid_fill_amount", fill=3)
        self.full["reservation_breaches"][0]["fill_ids"] = [identifier(4)]
        sync_snapshot(self.full, self.windows)
        with self.assertRaisesRegex(ValueError, "exception fill missing"):
            self.verify()

    def test_breached_order_must_list_fills_in_every_activity_window(self):
        mark_exception(self.full, self.windows, "persisted_reservation_breach")
        self.full["reservation_breaches"][0]["fill_ids"] = [identifier(3)]
        sync_snapshot(self.full, self.windows)
        with self.assertRaisesRegex(ValueError, "activity missing"):
            self.verify()

    def test_exclusive_breach_window_cannot_hide_unlisted_fills(self):
        mark_exception(self.full, self.windows, "persisted_reservation_breach")
        self.windows[0]["fill_ids"].append(identifier(5))
        self.full["fill_count"] += 1
        for window in self.windows:
            window["snapshot_fill_count"] = self.full["fill_count"]
        with self.assertRaisesRegex(ValueError, "unlisted fills"):
            self.verify()

    def test_predates_exception_cannot_reference_later_fill_window(self):
        mark_exception(self.full, self.windows, "fill_predates_order_creation", fill=4)
        with self.assertRaisesRegex(ValueError, "contradicts activity window"):
            self.verify()

    def test_clean_window_amounts_require_native_instrument_shape(self):
        for field, invalid in (("venue", "Other"), ("asset_class", "Unknown"),
                               ("symbol", "   "), ("side", "Other")):
            with self.subTest(field=field):
                self.full, self.windows = fixture()
                self.windows[0]["amounts"]["quantities"][0]["instrument"][field] = invalid
                with self.assertRaisesRegex(ValueError, "invalid window instrument"):
                    self.verify()

    def test_fee_inventory_cannot_exceed_number_of_fills(self):
        self.windows[1]["amounts"]["fees_by_asset"]["BNB"] = "1"
        self.full["fees_by_asset"]["BNB"] = "1"
        with self.assertRaisesRegex(ValueError, "window fee inventory exceeds"):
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

    def test_signed_breach_identity_inconsistency_refuses_receipt(self):
        mark_exception(self.full, self.windows, "persisted_reservation_breach")
        self.full["reservation_breaches"][0]["fill_ids"] = [identifier(3), identifier(4), identifier(99)]
        sync_snapshot(self.full, self.windows)
        with self.assertRaisesRegex(ValueError, "fill absent"):
            review.review(self.args(self.inventory()))
        self.assertFalse(self.output.exists())

    def test_cli_warning_exit_two_and_receipt(self):
        mark_exception(self.full, self.windows, "submission_outcome_unresolved")
        args = self.args(self.inventory())
        output = subprocess.run(["python3", str(Path(review.__file__)), "--manifest", str(args.manifest),
                                 "--manifest-sha256", args.manifest_sha256, "--output", str(args.output)],
                                capture_output=True, timeout=20)
        self.assertEqual(output.returncode, 2, output.stderr)
        self.assertEqual(json.loads(output.stdout)["snapshot_exception_count"], 1)
        self.assertTrue(self.output.exists())


if __name__ == "__main__":
    unittest.main()
