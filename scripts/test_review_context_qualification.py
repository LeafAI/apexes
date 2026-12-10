"""Offline retained receipt consistency tests; no exchange or credentials."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import canary_audit as audit
import review_context_qualification as review
from qualify_live_context import MARKER, review_fixture_output


START = "2026-12-09T12:00:00Z"
DECISION = "2026-12-09T12:00:05.000000001Z"
END = "2026-12-09T12:00:06Z"


def fixture(product):
    usdm = product == "Perpetual"
    selected = {
        "instrument": {
            "symbol": "BTCUSDT", "market_type": "Crypto", "venue": "Binance",
            "asset_class": product, "base_currency": "BTC", "quote_currency": "USDT",
            "tick_size": "0.01", "lot_size": "0.001", "multiplier": "1",
        },
        "order_quantity": "0.001",
        "funding_boundary_quantity": "0.002" if usdm else None,
    }
    raw = audit.canonical(selected)
    callback = {
        "decision_at": DECISION,
        "wallet_transport": "succeeded", "commission_transport": "succeeded",
        "isolated_managed_gate_running": True, "wallet_context_available": True,
        "position_risk_context_available": True if usdm else None,
        "fee_observed_at": START,
        "depth_sequence": 100, "depth_observed_at": "2026-12-09T12:00:04.1Z",
        "depth_integrity": "contiguous" if usdm else "verified_ranges",
        "depth_source": "BinanceBarterSynchronizedL2" if usdm else "BinanceNativeRangeL2",
        "buy_cost_available": True, "sell_cost_available": True,
        "funding_received_at": "2026-12-09T12:00:04Z" if usdm else None,
        "funding_payload_sha256": "a" * 64 if usdm else None,
        "funding_boundary": "2026-12-09T16:00:00Z" if usdm else None,
        "long_funding_scenario_available": True if usdm else None,
        "short_funding_scenario_available": True if usdm else None,
    }
    report = {
        "schema_version": 1, "symbol": "BTCUSDT", "asset_class": product,
        "started_at": START, "finished_at": END,
        "fee_refresh": True, "wallet_refresh": True,
        "position_risk_refresh": True if usdm else None, "market_events": 12,
        "valid_top_of_book_seen": True, "best_joint_callback": callback,
        "complete_selected_source_observation": True, "termination": "selected_sources_observed",
        **dict.fromkeys(review.LIMITS, False),
    }
    envelope = {"kind": "binance_mainnet_read_only_context_qualification",
                "network": "mainnet", "selection_sha256": review.digest(raw), "receipt": report}
    return selected, envelope


def evaluate(selected, envelope, product="Spot", exit_code=0):
    return review.review_one(product, audit.canonical(selected),
                             audit.canonical(envelope), exit_code)


class SingleTests(unittest.TestCase):
    def test_both_products_complete_but_no_claim_of_venue_authentication(self):
        for product in review.PRODUCTS:
            with self.subTest(product=product):
                result = evaluate(*fixture(product), product)
                self.assertTrue(result["selected_source_claim_complete"])
                self.assertTrue(result["joint_callback_fields_complete"])
                self.assertEqual(result["product"], product)

    def test_redacted_source_diagnostics_compatible_with_retained_evidence(self):
        for product in review.PRODUCTS:
            selected, envelope = fixture(product)
            key = "spot_wallet" if product == "Spot" else "usdm_position_risk"
            other = "usdm_position_risk" if product == "Spot" else "spot_wallet"
            envelope["source_diagnostics"] = {key: "succeeded", other: None}
            self.assertTrue(evaluate(selected, envelope, product)["selected_source_claim_complete"])
            for bad in ("private arbitrary response", "timeout", [], {}, None):
                envelope["source_diagnostics"][key] = bad
                with self.assertRaises(ValueError):
                    evaluate(selected, envelope, product)
            envelope["source_diagnostics"][key] = "succeeded"
            envelope["source_diagnostics"][other] = "succeeded"
            with self.assertRaises(ValueError):
                evaluate(selected, envelope, product)
            envelope["source_diagnostics"][other] = None
            envelope["source_diagnostics"]["private_payload"] = "anything"
            with self.assertRaises(ValueError):
                evaluate(selected, envelope, product)

    def test_partial_receipt_may_report_unsupported_position_mode_without_authorizing_it(self):
        selected, envelope = fixture("Perpetual")
        report = envelope["receipt"]
        report.update(position_risk_refresh=False, complete_selected_source_observation=False,
                      termination="market_timeout")
        report["best_joint_callback"]["position_risk_context_available"] = False
        envelope["source_diagnostics"] = {
            "spot_wallet": None, "usdm_position_risk": "hedge_mode_unsupported"
        }
        result = evaluate(selected, envelope, "Perpetual", 2)
        self.assertFalse(result["selected_source_claim_complete"])
        self.assertFalse(report["trading_authorization"])
        envelope["source_diagnostics"]["usdm_position_risk"] = "invalid_inventory"
        with self.assertRaises(ValueError):
            evaluate(selected, envelope, "Perpetual", 2)

    def test_refuse_wrong_scope_and_independent_pin(self):
        for key, value in [("network", "testnet"), ("selection_sha256", "f" * 64),
                           ("kind", "other")]:
            selected, envelope = fixture("Spot")
            envelope[key] = value
            with self.assertRaises(ValueError):
                evaluate(selected, envelope)
        for key, value in [("symbol", "ETHUSDT"), ("asset_class", "Perpetual"),
                           ("schema_version", True), ("schema_version", 3)]:
            selected, envelope = fixture("Spot")
            envelope["receipt"][key] = value
            with self.assertRaises(ValueError):
                evaluate(selected, envelope)

    def test_strict_selection_identity_and_exact_quantity(self):
        for key, value in [("venue", "Okx"), ("market_type", "UsEquity"),
                           ("symbol", "ETHUSDT"), ("multiplier", "2"),
                           ("lot_size", "0"), ("tick_size", "1e-3")]:
            selected, envelope = fixture("Spot")
            selected["instrument"][key] = value
            envelope["selection_sha256"] = review.digest(audit.canonical(selected))
            with self.subTest(key=key), self.assertRaises(ValueError):
                evaluate(selected, envelope)
        for quantity in ["0.0001", "0.0011", "-1", "0", 1, "1e-3", "9" * 30]:
            selected, envelope = fixture("Spot")
            selected["order_quantity"] = quantity
            envelope["selection_sha256"] = review.digest(audit.canonical(selected))
            with self.subTest(quantity=quantity), self.assertRaises(ValueError):
                evaluate(selected, envelope)

    def test_independent_scope_repin_cannot_change_product_or_symbol(self):
        selected, envelope = fixture("Spot")
        selected["instrument"].update(symbol="ETHUSDT", base_currency="ETH")
        envelope["selection_sha256"] = review.digest(audit.canonical(selected))
        with self.assertRaises(ValueError):
            evaluate(selected, envelope)

    def test_missing_each_joint_flag_cannot_report_success(self):
        for key in ("wallet_context_available", "isolated_managed_gate_running",
                    "buy_cost_available", "sell_cost_available"):
            selected, envelope = fixture("Spot")
            envelope["receipt"]["best_joint_callback"][key] = False
            with self.subTest(key=key), self.assertRaises(ValueError):
                evaluate(selected, envelope)
        for key in ("fee_refresh", "wallet_refresh", "valid_top_of_book_seen"):
            selected, envelope = fixture("Spot")
            envelope["receipt"][key] = False
            with self.subTest(key=key), self.assertRaises(ValueError):
                evaluate(selected, envelope)

    def test_transport_failure_and_incomplete_partial_receipt(self):
        selected, envelope = fixture("Spot")
        r = envelope["receipt"]
        r["best_joint_callback"]["wallet_transport"] = "failed"
        r["complete_selected_source_observation"] = False
        r["termination"] = "market_timeout"
        result = evaluate(selected, envelope, exit_code=2)
        self.assertFalse(result["selected_source_claim_complete"])
        self.assertFalse(result["joint_callback_fields_complete"])
        with self.assertRaises(ValueError):
            evaluate(selected, envelope)

    def test_nanosecond_exact_age_boundary(self):
        selected, envelope = fixture("Spot")
        c = envelope["receipt"]["best_joint_callback"]
        c["depth_observed_at"] = "2026-12-09T12:00:04.000000001Z"
        self.assertTrue(evaluate(selected, envelope)["selected_source_claim_complete"])
        c["depth_observed_at"] = "2026-12-09T12:00:04Z"
        with self.assertRaises(ValueError):
            evaluate(selected, envelope)
        c["depth_observed_at"] = "2026-12-09T12:00:05.000000002Z"
        with self.assertRaises(ValueError):
            evaluate(selected, envelope)

    def test_fee_future_or_stale_refused(self):
        for timestamp in ["2026-12-09T12:00:05.000000002Z",
                          "2026-12-09T11:55:05Z", "not-time"]:
            selected, envelope = fixture("Spot")
            envelope["receipt"]["best_joint_callback"]["fee_observed_at"] = timestamp
            with self.subTest(timestamp=timestamp), self.assertRaises(ValueError):
                evaluate(selected, envelope)

    def test_depth_source_and_integrity_cannot_be_mixed(self):
        for key, value in [("depth_source", "BinanceBarterSynchronizedL2"),
                           ("depth_integrity", "snapshot_only"), ("depth_sequence", 0),
                           ("depth_sequence", True), ("depth_sequence", None)]:
            selected, envelope = fixture("Spot")
            envelope["receipt"]["best_joint_callback"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                evaluate(selected, envelope)
        selected, envelope = fixture("Perpetual")
        envelope["receipt"]["best_joint_callback"].update(
            depth_source="BinanceNativeRangeL2", depth_integrity="verified_ranges")
        with self.assertRaises(ValueError):
            evaluate(selected, envelope, "Perpetual")

    def test_snapshot_cost_is_partial_not_qualified(self):
        for product in review.PRODUCTS:
            selected, envelope = fixture(product)
            r = envelope["receipt"]
            r["best_joint_callback"]["depth_integrity"] = "snapshot_only"
            r["complete_selected_source_observation"] = False
            r["termination"] = "market_stream_ended"
            result = evaluate(selected, envelope, product, 2)
            self.assertFalse(result["selected_source_claim_complete"])
            self.assertFalse(result["joint_callback_fields_complete"])
            r["best_joint_callback"]["fee_observed_at"] = None
            with self.assertRaises(ValueError):
                evaluate(selected, envelope, product, 2)

    def test_funding_digest_boundary_and_scenario_requirements(self):
        for key, value in [("funding_payload_sha256", "G" * 64),
                           ("funding_payload_sha256", None),
                           ("funding_received_at", "2026-12-09T12:00:00Z"),
                           ("funding_boundary", DECISION),
                           ("long_funding_scenario_available", False),
                           ("short_funding_scenario_available", False),
                           ("position_risk_context_available", False)]:
            selected, envelope = fixture("Perpetual")
            envelope["receipt"]["best_joint_callback"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                evaluate(selected, envelope, "Perpetual")

    def test_spot_never_claims_funding_or_position_risk(self):
        for key in ("position_risk_context_available", "long_funding_scenario_available",
                    "short_funding_scenario_available", "funding_payload_sha256"):
            selected, envelope = fixture("Spot")
            envelope["receipt"]["best_joint_callback"][key] = False
            with self.subTest(key=key), self.assertRaises(ValueError):
                evaluate(selected, envelope)

    def test_refresh_timeout_retained_without_false_success(self):
        selected, envelope = fixture("Perpetual")
        r = envelope["receipt"]
        r.update(fee_refresh=False, wallet_refresh=False, position_risk_refresh=False,
                 market_events=0, valid_top_of_book_seen=False, best_joint_callback=None,
                 complete_selected_source_observation=False, termination="refresh_timeout")
        self.assertFalse(evaluate(selected, envelope, "Perpetual", 2)["selected_source_claim_complete"])
        r["fee_refresh"] = True
        with self.assertRaises(ValueError):
            evaluate(selected, envelope, "Perpetual", 2)

    def test_invalid_event_cannot_be_hidden_by_earlier_complete_sample(self):
        selected, envelope = fixture("Spot")
        r = envelope["receipt"]
        r.update(termination="invalid_market_event_scope_or_time",
                 complete_selected_source_observation=False)
        result = evaluate(selected, envelope, exit_code=2)
        self.assertTrue(result["joint_callback_fields_complete"])
        self.assertFalse(result["selected_source_claim_complete"])

    def test_callback_time_event_and_termination_consistency(self):
        for key, value in [("started_at", END), ("finished_at", START),
                           ("market_events", 0), ("market_events", 50001),
                           ("market_events", True), ("termination", "event_capacity"),
                           ("termination", "market_subscription_unavailable")]:
            selected, envelope = fixture("Spot")
            envelope["receipt"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                evaluate(selected, envelope)

    def test_overclaim_and_unexpected_private_field_refused(self):
        for key in (*review.LIMITS, "private_balance"):
            selected, envelope = fixture("Spot")
            envelope["receipt"][key] = True
            with self.subTest(key=key), self.assertRaises(ValueError):
                evaluate(selected, envelope)
        selected, envelope = fixture("Spot")
        envelope["receipt"]["best_joint_callback"]["commission_rate"] = "0.01"
        with self.assertRaises(ValueError):
            evaluate(selected, envelope)

    def test_duplicate_json_and_nonboolean_claim_refused(self):
        selected, envelope = fixture("Spot")
        raw = audit.canonical(envelope)
        changed = b'{"network":"mainnet",' + raw[1:]
        with self.assertRaises(ValueError):
            review.review_one("Spot", audit.canonical(selected), changed, 0)
        envelope["receipt"]["fee_refresh"] = 1
        with self.assertRaises(ValueError):
            evaluate(selected, envelope)


class FixtureBridgeTests(unittest.TestCase):
    def test_native_fixture_inventory_requires_all_cases(self):
        lines = []
        for product, expected in ([("Spot", True), ("Spot", False)] * 1
                                  + [("Spot", False)] * 4
                                  + [("Perpetual", True)] + [("Perpetual", False)] * 3):
            selected, envelope = fixture(product)
            if not expected:
                envelope["receipt"].update(complete_selected_source_observation=False,
                                           termination="market_timeout",
                                           valid_top_of_book_seen=False)
            lines.append(MARKER + json.dumps({
                "selection_json": audit.canonical(selected).decode(),
                "receipt": envelope, "expected": expected,
            }))
        self.assertEqual(review_fixture_output("\n".join(lines)), 10)
        with self.assertRaises(RuntimeError):
            review_fixture_output("\n".join(lines[:-1]))
        with self.assertRaises(ValueError):
            review_fixture_output("\n".join(lines).replace(
                '"expected": true', '"expected": false', 1))


class PairTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.args = argparse.Namespace(revision="a" * 40, output=None)
        for prefix, product in (("spot", "Spot"), ("usdm", "Perpetual")):
            selected, receipt = fixture(product)
            for kind, value in (("selection", selected), ("receipt", receipt)):
                self.put(prefix, kind, value)
            setattr(self.args, prefix + "_exit", 0)

    def put(self, prefix, kind, value):
        attr = prefix + "_" + kind
        path = self.root / (attr + ".json")
        raw = audit.canonical(value)
        path.write_bytes(raw)
        setattr(self.args, attr, path)
        setattr(self.args, attr + "_sha256", review.digest(raw))

    def command(self):
        command = [sys.executable, "-B", str(Path(review.__file__))]
        for key, value in vars(self.args).items():
            if value is not None:
                command.extend(["--" + key.replace("_", "-"), str(value)])
        return subprocess.run(command, capture_output=True, check=False)

    def test_both_products_exclusive_output_and_negative_qualifications(self):
        self.args.output = self.root / "result.json"
        run = self.command()
        self.assertEqual(run.returncode, 0, run.stderr)
        result = json.loads(run.stdout)
        self.assertTrue(result["both_selected_source_claims_complete"])
        self.assertTrue(result["retained_receipt_consistency_verified"])
        self.assertEqual(result["selected_revision"], "a" * 40)
        for key in (*review.LIMITS, "authorized_service_execution_independently_verified",
                    "exchange_source_authenticity_verified", "private_account_identity_verified",
                    "source_arithmetic_replayed", "runtime_revision_independently_verified",
                    "reported_process_exit_independently_verified"):
            self.assertIs(result[key], False)
        self.assertEqual(self.args.output.read_bytes(), run.stdout)
        self.assertEqual(self.args.output.stat().st_mode & 0o777, 0o600)
        repeat = self.command()
        self.assertEqual(repeat.returncode, 1)
        self.assertEqual(repeat.stdout, b"")

    def test_partial_pair_is_exit_two_with_explicit_evidence(self):
        _, receipt = fixture("Perpetual")
        receipt["receipt"].update(valid_top_of_book_seen=False,
                                  complete_selected_source_observation=False,
                                  termination="market_stream_ended")
        self.put("usdm", "receipt", receipt)
        self.args.usdm_exit = 2
        run = self.command()
        self.assertEqual(run.returncode, 2, run.stderr)
        result = json.loads(run.stdout)
        self.assertFalse(result["both_selected_source_claims_complete"])
        self.assertTrue(result["spot"]["selected_source_claim_complete"])
        self.assertFalse(result["usdm"]["selected_source_claim_complete"])

    def test_changed_bytes_wrong_pins_or_swapped_products_refuse(self):
        self.args.spot_receipt.write_bytes(self.args.spot_receipt.read_bytes() + b" ")
        self.assertEqual(self.command().returncode, 1)
        self.args.spot_receipt = self.args.usdm_receipt
        self.args.spot_receipt_sha256 = self.args.usdm_receipt_sha256
        run = self.command()
        self.assertEqual(run.returncode, 1)
        self.assertEqual(run.stdout, b"")

    def test_symlink_hardlink_and_invalid_revision_refuse(self):
        self.args.revision = "master"
        self.assertEqual(self.command().returncode, 1)
        self.args.revision = "a" * 40
        original = self.args.spot_selection
        alias = self.root / "alias.json"
        alias.symlink_to(original)
        self.args.spot_selection = alias
        self.assertEqual(self.command().returncode, 1)
        self.args.spot_selection = original
        alias.unlink()
        alias.hardlink_to(original)
        self.assertEqual(self.command().returncode, 1)


if __name__ == "__main__":
    unittest.main()
