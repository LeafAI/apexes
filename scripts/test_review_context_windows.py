"""Schema-3 receipt review: exact acquisition windows, no external authority."""
import argparse
import copy
from pathlib import Path
import tempfile
import unittest

import canary_audit as audit
import review_context_qualification as review
import review_context_capture_bundle as bundle
from test_review_context_capital import capital_fixture
from test_review_context_qualification import evaluate, START, DECISION
import test_review_context_capture_bundle as bundle_fixture

RECEIVED = "2026-12-09T12:00:04Z"
SAMPLE = "2026-12-09T12:00:05Z"


def window_fixture(product):
    selected, envelope = capital_fixture(product)
    receipt = envelope["receipt"]
    receipt["schema_version"] = 3
    c = receipt["best_joint_callback"]
    interval = {"requested_at": START, "received_at": RECEIVED}
    transport = {"outcome": "succeeded", "started_at": START,
                 "completed_at": RECEIVED, "sampled_at": SAMPLE,
                 "age_ms": 1000, "elapsed_ms": 4000}
    c.update(wallet_response_interval=dict(interval),
             position_risk_response_interval=dict(interval) if product == "Perpetual" else None,
             wallet_transport_interval=dict(transport),
             commission_transport_interval=dict(transport))
    return selected, envelope


def partial(envelope):
    envelope["receipt"].update(complete_selected_source_observation=False,
                               termination="market_stream_ended")


class WindowTests(unittest.TestCase):
    def test_complete_receipts_preserve_legacy_claims_and_redaction(self):
        for product in review.PRODUCTS:
            selected, envelope = window_fixture(product)
            checked = evaluate(selected, envelope, product)
            self.assertEqual(checked["receipt_schema_version"], 3)
            self.assertTrue(checked["strategy_capital_view_claim_complete"])
            self.assertTrue(checked["selected_source_claim_complete"])
            self.assertFalse(checked["local_capital_reconciliation_verified"])
            callback = envelope["receipt"]["best_joint_callback"]
            for name in ("wallet_transport_interval", "commission_transport_interval"):
                self.assertEqual(set(callback[name]), review.TRANSPORT_FIELDS)
            for name in ("wallet_response_interval", "position_risk_response_interval"):
                if callback[name] is not None:
                    self.assertEqual(set(callback[name]), review.INTERVAL_FIELDS)

    def test_every_window_field_is_required_and_extra_private_fields_refused(self):
        for name in review.WINDOW_FIELDS:
            selected, envelope = window_fixture("Perpetual")
            c = envelope["receipt"]["best_joint_callback"]
            del c[name]
            with self.subTest(missing=name), self.assertRaises(ValueError):
                evaluate(selected, envelope, "Perpetual")
            selected, envelope = window_fixture("Perpetual")
            c = envelope["receipt"]["best_joint_callback"]
            c[name]["account_id"] = "must-not-retain"
            with self.subTest(extra=name), self.assertRaises(ValueError):
                evaluate(selected, envelope, "Perpetual")

    def test_wallet_and_risk_must_be_inside_run_and_have_exact_fresh_intervals(self):
        for product, field in (("Spot", "wallet_response_interval"),
                               ("Perpetual", "position_risk_response_interval")):
            for edits in (
                {"requested_at": "2026-12-09T11:59:59.999999999Z"},
                {"received_at": "2026-12-09T12:00:05.000000002Z"},
                {"requested_at": "2026-12-09T12:00:04.000000001Z"},
                {"received_at": "2026-12-09T12:00:05.000000001Z"},
                {"requested_at": None}, {"received_at": 0},
            ):
                selected, envelope = window_fixture(product)
                c = envelope["receipt"]["best_joint_callback"]
                c[field].update(edits)
                with self.subTest(field=field, edits=edits), self.assertRaises(ValueError):
                    evaluate(selected, envelope, product)
        for name in ("wallet_response_interval", "position_risk_response_interval"):
            selected, envelope = window_fixture("Perpetual")
            envelope["receipt"]["best_joint_callback"][name] = None
            with self.assertRaises(ValueError):
                evaluate(selected, envelope, "Perpetual")

    def test_wallet_response_must_match_capital_and_transport_independently(self):
        selected, envelope = window_fixture("Spot")
        c = envelope["receipt"]["best_joint_callback"]
        c["wallet_response_interval"]["received_at"] = "2026-12-09T12:00:03Z"
        with self.assertRaises(ValueError):
            evaluate(selected, envelope)
        c["capital_view"]["wallet_received_at"] = c["wallet_response_interval"]["received_at"]
        self.assertTrue(evaluate(selected, envelope)["selected_source_claim_complete"])
        c["wallet_transport_interval"]["completed_at"] = "2026-12-09T12:00:02Z"
        c["wallet_transport_interval"]["age_ms"] = 3000
        c["wallet_transport_interval"]["elapsed_ms"] = 2000
        with self.assertRaises(ValueError):
            evaluate(selected, envelope)

    def test_outcomes_timing_and_elapsed_counters_are_not_trusted_labels(self):
        for name in ("wallet_transport_interval", "commission_transport_interval"):
            for edits in (
                {"outcome": "failed"}, {"outcome": True},
                {"started_at": "2026-12-09T11:59:59.999999999Z"},
                {"started_at": "2026-12-09T12:00:00.000000001Z"},
                {"completed_at": None},
                {"completed_at": "2026-12-09T11:59:59Z"},
                {"completed_at": "2026-12-09T12:00:05.000000001Z"},
                {"sampled_at": "2026-12-09T12:00:05.000000002Z"},
                {"sampled_at": "2026-12-09T12:00:03Z"},
                {"age_ms": 999}, {"elapsed_ms": 3999},
                {"age_ms": 30001}, {"age_ms": True}, {"elapsed_ms": -1},
                {"elapsed_ms": 1 << 64},
            ):
                selected, envelope = window_fixture("Spot")
                envelope["receipt"]["best_joint_callback"][name].update(edits)
                with self.subTest(field=name, edits=edits), self.assertRaises(ValueError):
                    evaluate(selected, envelope)

    def test_exact_transport_age_boundary_and_conservative_detached_age(self):
        row = {"outcome": "succeeded", "started_at": START, "completed_at": RECEIVED,
               "sampled_at": SAMPLE, "age_ms": 1000, "elapsed_ms": 4000}
        source = (review.time_ns(START), review.time_ns(RECEIVED))
        limit = review.time_ns("2026-12-09T12:00:34Z")
        review.transport_interval(row, "succeeded", source, source[0], limit)
        with self.assertRaises(ValueError):
            review.transport_interval(row, "succeeded", source, source[0], limit + 1)
        row["age_ms"] = 1001
        with self.assertRaises(ValueError):
            review.transport_interval(row, "succeeded", source, source[0], limit)

    def test_partial_diagnostics_keep_negative_and_missing_distinct(self):
        for label in ("failed", "not_found", "cancelled", "pending", None):
            selected, envelope = window_fixture("Spot")
            c = envelope["receipt"]["best_joint_callback"]
            c["wallet_transport"] = label
            row = c["wallet_transport_interval"]
            if label is None:
                c["wallet_transport_interval"] = None
            else:
                row["outcome"] = label
                if label == "pending":
                    row.update(completed_at=None, age_ms=5000, elapsed_ms=5000)
            partial(envelope)
            with self.subTest(label=label):
                checked = evaluate(selected, envelope, exit_code=2)
                self.assertFalse(checked["selected_source_claim_complete"])
                self.assertTrue(checked["strategy_capital_view_claim_complete"])
            if label == "pending":
                row["completed_at"] = RECEIVED
                with self.assertRaises(ValueError):
                    evaluate(selected, envelope, exit_code=2)

    def test_success_without_source_refused_even_for_partial_receipt(self):
        selected, envelope = window_fixture("Spot")
        c = envelope["receipt"]["best_joint_callback"]
        c.update(wallet_context_available=False, wallet_response_interval=None, capital_view=None)
        partial(envelope)
        with self.assertRaises(ValueError):
            evaluate(selected, envelope, exit_code=2)
        c.update(wallet_transport=None, wallet_transport_interval=None)
        self.assertFalse(evaluate(selected, envelope, exit_code=2)["selected_source_claim_complete"])

    def test_pre_run_fee_depth_and_funding_rejected_even_if_fresh(self):
        for field in ("fee_observed_at", "depth_observed_at", "funding_received_at"):
            selected, envelope = window_fixture("Perpetual")
            c = envelope["receipt"]["best_joint_callback"]
            c[field] = "2026-12-09T11:59:59.999999999Z"
            # Isolate pre-run validation for market sources whose own
            # freshness permits pre-run times close to the callback.
            if field != "fee_observed_at":
                c["decision_at"] = "2026-12-09T12:00:00.1Z"
                for name in ("wallet_response_interval", "position_risk_response_interval"):
                    c[name]["received_at"] = START
                c["capital_view"]["wallet_received_at"] = START
                for name in ("wallet_transport_interval", "commission_transport_interval"):
                    c[name].update(completed_at=START, sampled_at=START,
                                   age_ms=0, elapsed_ms=0)
                if field == "depth_observed_at":
                    c["funding_received_at"] = START
                else:
                    c["depth_observed_at"] = START
            with self.subTest(field=field), self.assertRaises(ValueError):
                evaluate(selected, envelope, "Perpetual")

    def test_spot_cannot_claim_risk_window_and_schema_downgrade_is_not_silent(self):
        selected, envelope = window_fixture("Spot")
        c = envelope["receipt"]["best_joint_callback"]
        c["position_risk_response_interval"] = copy.deepcopy(c["wallet_response_interval"])
        with self.assertRaises(ValueError):
            evaluate(selected, envelope)
        c["position_risk_response_interval"] = None
        envelope["receipt"]["schema_version"] = 2
        with self.assertRaises(ValueError):
            evaluate(selected, envelope)
        for field in review.WINDOW_FIELDS:
            del c[field]
        self.assertEqual(evaluate(selected, envelope)["receipt_schema_version"], 2)


class PairWindowTests(unittest.TestCase):
    def test_explicit_policy_refuses_mixed_legacy_pair(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            args = argparse.Namespace(revision="a"*40, require_source_windows=True)
            for prefix, product in (("spot", "Spot"), ("usdm", "Perpetual")):
                for kind, value in zip(("selection", "receipt"), window_fixture(product)):
                    raw = audit.canonical(value)
                    path = root/f"{prefix}-{kind}.json"
                    path.write_bytes(raw)
                    setattr(args, f"{prefix}_{kind}", path)
                    setattr(args, f"{prefix}_{kind}_sha256", review.digest(raw))
                setattr(args, f"{prefix}_exit", 0)
            checked = review.review_pair(args)
            self.assertTrue(checked["both_selected_source_claims_complete"])
            self.assertEqual(checked["spot"]["receipt_schema_version"], 3)
            _, legacy = capital_fixture("Spot")
            raw = audit.canonical(legacy)
            args.spot_receipt.write_bytes(raw)
            args.spot_receipt_sha256 = review.digest(raw)
            with self.assertRaises(ValueError):
                review.review_pair(args)
            args.require_source_windows = False
            self.assertTrue(review.review_pair(args)["both_selected_source_claims_complete"])


class BundleWindowTests(unittest.TestCase):
    def test_explicit_policy_refuses_legacy_bundle(self):
        fixture = bundle_fixture.BundleTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        fixture.args.require_source_windows = True
        with self.assertRaises(ValueError):
            bundle.review_bundle(fixture.args)
        fixture.args.require_source_windows = False
        self.assertTrue(bundle.review_bundle(fixture.args)["both_selected_source_claims_complete"])

    def test_schema_three_bundle_passes_strict_policy_and_repinned_tamper_refuses(self):
        fixture = bundle_fixture.BundleTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        for prefix, product in (("spot", "Spot"), ("usdm", "Perpetual")):
            path = fixture.args.capture / f"{prefix}-receipt.json"
            receipt = audit.parse(path.read_bytes(), review.MAX_RECEIPT)
            r = receipt["receipt"]
            c = r["best_joint_callback"]
            view = c["capital_view"]
            requested, received = view["wallet_requested_at"], view["wallet_received_at"]
            decision = c["decision_at"]
            fee = c["fee_observed_at"]

            def transport(begin, end):
                return {"outcome": "succeeded", "started_at": begin,
                        "completed_at": end, "sampled_at": decision,
                        "age_ms": (review.time_ns(decision)-review.time_ns(end))//1_000_000,
                        "elapsed_ms": (review.time_ns(end)-review.time_ns(begin))//1_000_000}

            r["schema_version"] = 3
            c.update(wallet_response_interval={"requested_at": requested, "received_at": received},
                     wallet_transport_interval=transport(requested, received),
                     commission_transport_interval=transport(fee, fee),
                     position_risk_response_interval={"requested_at": requested, "received_at": received}
                     if product == "Perpetual" else None)
            raw = audit.canonical(receipt)
            path.write_bytes(raw)
            fixture.manifest[prefix].update(receipt_sha256=review.digest(raw), receipt_schema_version=3)
        fixture.repin()
        fixture.args.require_source_windows = True
        checked = bundle.review_bundle(fixture.args)
        self.assertTrue(checked["both_selected_source_claims_complete"])
        self.assertEqual(checked["spot"]["receipt_schema_version"], 3)
        self.assertEqual(checked["usdm"]["receipt_schema_version"], 3)
        self.assertFalse(checked["local_capital_reconciliation_verified"])
        # Tampering with a nested interval, even after repinning both
        # original receipt and manifest, cannot become valid evidence.
        path = fixture.args.capture / "spot-receipt.json"
        receipt = audit.parse(path.read_bytes(), review.MAX_RECEIPT)
        receipt["receipt"]["best_joint_callback"]["wallet_transport_interval"]["completed_at"] = None
        raw = audit.canonical(receipt)
        path.write_bytes(raw)
        fixture.manifest["spot"]["receipt_sha256"] = review.digest(raw)
        fixture.repin()
        with self.assertRaises(ValueError):
            bundle.review_bundle(fixture.args)
