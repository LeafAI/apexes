"""Redacted schema-2 capital view evidence and schema-1 compatibility."""
import argparse
import copy
import tempfile
import unittest
from pathlib import Path

import canary_audit as audit
import review_context_qualification as review
from test_review_context_qualification import fixture, evaluate, START, DECISION


def capital_fixture(product):
    selected, envelope = fixture(product)
    receipt = envelope["receipt"]
    receipt["schema_version"] = 2
    receipt["best_joint_callback"]["capital_view"] = {
        "kind": "spot_venue_only" if product == "Spot" else "usdm_margin_venue_only",
        "wallet_requested_at": START,
        "wallet_received_at": "2026-12-09T12:00:04Z",
        "local_ledger_available": False,
        "local_reservations_available": False,
        "local_allocations_qualified": False,
    }
    return selected, envelope


class CapitalReviewTests(unittest.TestCase):
    def test_both_products_validate_strategy_view_without_reconciliation_claim(self):
        for product in review.PRODUCTS:
            selected, envelope = capital_fixture(product)
            checked = evaluate(selected, envelope, product)
            self.assertTrue(checked["selected_source_claim_complete"])
            self.assertTrue(checked["strategy_capital_view_claim_complete"])
            self.assertFalse(checked["local_capital_reconciliation_verified"])
            self.assertEqual(checked["receipt_schema_version"], 2)

    def test_legacy_receipt_stays_readable_but_never_qualifies_capital_view(self):
        for product in review.PRODUCTS:
            checked = evaluate(*fixture(product), product)
            self.assertTrue(checked["selected_source_claim_complete"])
            self.assertFalse(checked["strategy_capital_view_claim_complete"])
            self.assertEqual(checked["receipt_schema_version"], 1)

    def test_schema_two_requires_field_but_missing_projection_is_partial(self):
        selected, envelope = capital_fixture("Spot")
        r = envelope["receipt"]
        c = r["best_joint_callback"]
        c.pop("capital_view")
        with self.assertRaises(ValueError):
            evaluate(selected, envelope)
        c["capital_view"] = None
        with self.assertRaises(ValueError):
            evaluate(selected, envelope)
        r["complete_selected_source_observation"] = False
        r["termination"] = "market_timeout"
        checked = evaluate(selected, envelope, exit_code=2)
        self.assertFalse(checked["strategy_capital_view_claim_complete"])
        self.assertFalse(checked["selected_source_claim_complete"])

    def test_wrong_product_or_wallet_absent_refused(self):
        for product in review.PRODUCTS:
            selected, envelope = capital_fixture(product)
            c = envelope["receipt"]["best_joint_callback"]
            changed = copy.deepcopy(envelope)
            changed["receipt"]["best_joint_callback"]["capital_view"]["kind"] = (
                "usdm_margin_venue_only" if product == "Spot" else "spot_venue_only")
            with self.assertRaises(ValueError):
                evaluate(selected, changed, product)
            c["wallet_context_available"] = False
            with self.assertRaises(ValueError):
                evaluate(selected, envelope, product)

    def test_local_claims_and_private_amounts_refused(self):
        for field, value in [
            ("local_ledger_available", True), ("local_reservations_available", True),
            ("local_allocations_qualified", True), ("local_ledger_available", 0),
            ("private_wallet_balance", "123"), ("position_count", 0),
            ("account_id", "synthetic"),
        ]:
            selected, envelope = capital_fixture("Perpetual")
            envelope["receipt"]["best_joint_callback"]["capital_view"][field] = value
            with self.assertRaises(ValueError, msg=field):
                evaluate(selected, envelope, "Perpetual")

    def test_wallet_time_boundaries_and_nanoseconds(self):
        selected, envelope = capital_fixture("Spot")
        view = envelope["receipt"]["best_joint_callback"]["capital_view"]
        for request, receipt in [
            ("2026-12-09T11:59:59.999999999Z", START),
            (START, "2026-12-09T12:00:05.000000001Z"),
            ("2026-12-09T12:00:01Z", START),
            (DECISION, "2026-12-09T12:00:05.000000002Z"),
        ]:
            view.update(wallet_requested_at=request, wallet_received_at=receipt)
            with self.assertRaises(ValueError):
                evaluate(selected, envelope)
        view.update(wallet_requested_at=START, wallet_received_at="2026-12-09T12:00:05Z")
        self.assertTrue(evaluate(selected, envelope)["strategy_capital_view_claim_complete"])

    def test_legacy_schema_cannot_smuggle_capital_claims(self):
        selected, envelope = capital_fixture("Spot")
        envelope["receipt"]["schema_version"] = 1
        with self.assertRaises(ValueError):
            evaluate(selected, envelope)

    def test_pair_strict_capital_policy_refuses_legacy_and_partial(self):
        with tempfile.TemporaryDirectory() as temporary:
            args = argparse.Namespace(revision="a"*40, require_capital_views=True)
            root = Path(temporary)
            def put(prefix, kind, value):
                attr = prefix + "_" + kind
                raw = audit.canonical(value)
                path = root / (attr + ".json")
                path.write_bytes(raw)
                setattr(args, attr, path)
                setattr(args, attr + "_sha256", review.digest(raw))
            for prefix, product in (("spot", "Spot"), ("usdm", "Perpetual")):
                selected, receipt = capital_fixture(product)
                put(prefix, "selection", selected)
                put(prefix, "receipt", receipt)
                setattr(args, prefix + "_exit", 0)
            result = review.review_pair(args)
            self.assertTrue(result["both_strategy_capital_view_claims_complete"])
            self.assertFalse(result["local_capital_reconciliation_verified"])
            _, legacy = fixture("Spot")
            put("spot", "receipt", legacy)
            with self.assertRaises(ValueError):
                review.review_pair(args)
            args.require_capital_views = False
            self.assertFalse(review.review_pair(args)["both_strategy_capital_view_claims_complete"])


if __name__ == "__main__":
    unittest.main()
