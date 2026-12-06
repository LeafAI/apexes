"""Offline tests of the local consistency reviewer, not venue qualification."""
import argparse
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import review_futures_demo_operator as r


def plan_fixture():
    p = {
        "product": r.PRODUCT, "credential_sha256": "a" * 64,
        "migration_database_sha256": "b" * 64, "runtime_database_sha256": "c" * 64,
        "source_sha256": "d" * 64, "symbol": "BTCUSDT", "leverage": 2,
        "margin_mode": "isolated", "minimum_available_usdt": "100",
        "max_order_notional_usdt": "50", "max_position_notional_usdt": "100",
        "fee_reserve_rate": "0.01", "parameters": {"period": "2", "size": "0.01"},
        "strategy_execution_enabled": False, "schema": "apexes_futures_demo_" + "a" * 40,
    }
    p["strategy_sha256"] = r.sha(json.dumps({
        "domain": "apexes-futures-demo-operator-v1",
        "source_sha256": p["source_sha256"],
        "parameters": p["parameters"],
    }, separators=(",", ":")).encode())
    p["configuration_sha256"] = r.sha(
        ("apexes-futures-dispatch-v1:" + p["strategy_sha256"] + ":50:100:0.01").encode())
    p["owner_sha256"] = r.sha(("\0".join([
        "apexes:binance-usdm-demo-owner:v1", p["credential_sha256"],
        p["configuration_sha256"], "BTCUSDT", "2", "isolated", "100",
    ])).encode())
    return p


def encoded(value):
    return (json.dumps(value, sort_keys=True, indent=2) + "\n").encode()


class ReviewTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.plan_path = Path(self.directory.name) / "plan.json"
        self.report_path = Path(self.directory.name) / "report.json"
        self.plan = plan_fixture()
        self.plan_path.write_bytes(encoded(self.plan))
        self.args = argparse.Namespace(
            plan=self.plan_path, report=self.report_path,
            plan_sha256=r.sha(self.plan_path.read_bytes()), report_sha256=None,
            observed_exit_code=0, duration_seconds=60, drain_seconds=20,
            max_orders=2, max_market_events=100, market_source="direct",
            drain_policy="observe-only", relay_port=None,
        )
        self.report = {
            "report_version": r.VERSION,
            "identity": {
                **{k: self.plan[k] for k in (
                    "product", "schema", "owner_sha256", "runtime_database_sha256",
                    "strategy_sha256")},
                "plan_sha256": self.args.plan_sha256, "market_source": "direct",
                "execution_contract": r.contract(self.args),
            },
            "strategy_execution_enabled": True, "stop_reason": "requested",
            "stop_detail": None, "drain": "read_only_released", "drain_detail": None,
            "cancellation": "not_attempted", "callback_error": None, "callback_detail": None,
            "counts": dict.fromkeys(r.COUNT_FIELDS, 0),
            "last_local_snapshot": {
                "state": "draining", "pending_order": None, "verified_exchange_id": None,
                "cancel_attempted": False, "position_quantity": "0", "durable_unresolved": False,
            },
            "read_only_lease_released": True, "operator_recovery_required": False,
            "automatic_restart_allowed": False, "authenticated_demo_qualification_claimed": False,
            "exit_code": 0,
        }

    def write(self, value):
        self.report_path.write_bytes(encoded(value))
        self.args.report_sha256 = r.sha(self.report_path.read_bytes())

    def review(self, value=None):
        self.write(self.report if value is None else value)
        return r.review(self.args)

    def rejects(self, value, message):
        with self.assertRaisesRegex(r.Refusal, message):
            self.review(value)

    def armed(self):
        self.report.update(drain="armed_retained", read_only_lease_released=False,
                           operator_recovery_required=True, exit_code=3)
        self.report["last_local_snapshot"]["durable_unresolved"] = True
        self.report["counts"].update(market_observations=2, market_callbacks=2,
                                     dispatch_attempts=2, private_updates=3,
                                     terminal_receipts=2, terminal_notifications=2)
        self.report["stop_reason"] = "order_limit"
        self.args.observed_exit_code = 3

    def startup(self, reason, claimed, released, code, detail=None):
        value = {k: self.report[k] for k in r.COMMON}
        value.update(strategy_execution_enabled=False, stop_reason=reason, stop_detail=detail,
                     ownership_claimed=claimed, read_only_lease_released=released,
                     operator_recovery_required=claimed is not False and not released)
        self.args.observed_exit_code = code
        return value

    def test_positive_read_only_and_armed_outcomes_never_authorize_restart(self):
        result = self.review()
        self.assertEqual(result["local_outcome"], "local_read_only_release")
        self.assertFalse(result["ownership_release_authorized"])
        self.armed()
        result = self.review()
        self.assertEqual(result["local_outcome"], "local_armed_retained")
        self.assertTrue(result["operator_recovery_required_as_reported"])
        self.assertFalse(result["automatic_restart_allowed"])
        self.assertFalse(result["authenticated_demo_qualification_claimed"])

    def test_startup_report_exit_classification_and_claim_consistency(self):
        for reason, claimed, released, code, detail, result in [
            ("requested_before_claim", False, False, 0, None, "local_not_started"),
            ("requested_after_claim", True, True, 0, None, "local_read_only_release"),
            ("requested_after_startup", True, False, 1, None, "local_startup_failure"),
            ("market_startup_failed", True, True, 1, "feed refused", "local_startup_failure"),
            ("market_startup_failed", True, False, 1, "feed refused", "local_startup_failure"),
        ]:
            with self.subTest(reason=reason, released=released):
                value = self.startup(reason, claimed, released, code, detail)
                self.assertEqual(self.review(value)["local_outcome"], result)
        self.rejects(self.startup("requested_before_claim", True, False, 0), "claim mismatch")
        self.rejects(self.startup("requested_before_claim", False, True, 0), "release without claim")

    def test_refused_claim_is_unknown_not_an_absence_or_release_assertion(self):
        report = self.startup("ownership_claim_refused", None, False, 1,
                              "owner storage refused")
        result = self.review(report)
        self.assertEqual(result["local_outcome"], "local_ownership_unknown")
        self.assertEqual(result["startup_ownership_claim_as_reported"], "unknown")
        self.assertTrue(result["operator_recovery_required_as_reported"])
        self.assertFalse(result["ownership_release_authorized"])
        self.assertFalse(result["automatic_restart_allowed"])
        self.assertFalse(result["authenticated_demo_qualification_claimed"])
        for claimed in (False, True, 0, 1, "unknown"):
            self.rejects({**report, "ownership_claimed": claimed}, "unknown ownership")
        self.rejects({**report, "read_only_lease_released": True}, "release with unknown")
        self.rejects({**report, "operator_recovery_required": False}, "startup recovery flag")
        self.rejects({**report, "stop_detail": None}, "startup detail")
        self.args.observed_exit_code = 0
        self.rejects(report, "observed process exit status mismatch")
        self.args.observed_exit_code = 3
        self.rejects(report, "observed process exit status mismatch")

    def test_post_claim_startup_refusals_require_original_owner_inspection(self):
        for reason in ("session_startup_refused", "execution_startup_refused"):
            with self.subTest(reason=reason):
                report = self.startup(reason, True, False, 1, "typed startup failure")
                result = self.review(report)
                self.assertEqual(result["local_outcome"], "local_startup_failure")
                self.assertEqual(result["startup_ownership_claim_as_reported"], "claimed")
                self.assertTrue(result["operator_recovery_required_as_reported"])
                self.rejects({**report, "ownership_claimed": False}, "startup claim mismatch")
                self.rejects({**report, "ownership_claimed": None}, "ownership claimed")
                self.rejects({**report, "read_only_lease_released": True},
                             "release without confirmed shutdown")
                self.rejects({**report, "operator_recovery_required": False},
                             "startup recovery flag")
                self.rejects({**report, "stop_detail": None}, "startup detail")

    def test_unknown_ownership_is_not_valid_for_other_startup_reasons(self):
        for reason, detail in [
            ("requested_before_claim", None), ("requested_after_claim", None),
            ("requested_after_startup", None), ("market_startup_failed", "feed refused"),
        ]:
            with self.subTest(reason=reason):
                report = self.startup(reason, None, False, 1, detail)
                self.rejects(report, "ownership claimed")
        result = self.review(self.startup("requested_before_claim", False, False, 0))
        self.assertEqual(result["startup_ownership_claim_as_reported"], "not_claimed")
        self.assertFalse(result["operator_recovery_required_as_reported"])
        self.assertEqual(self.review()["startup_ownership_claim_as_reported"], "not_applicable")

    def test_exact_bytes_and_independent_plan_digest(self):
        self.write(self.report)
        self.report_path.write_bytes(self.report_path.read_bytes() + b" ")
        with self.assertRaisesRegex(r.Refusal, "SHA-256 mismatch"):
            r.review(self.args)
        self.write(self.report)
        self.plan_path.write_bytes(self.plan_path.read_bytes() + b" ")
        self.args.plan_sha256 = r.sha(self.plan_path.read_bytes())
        with self.assertRaisesRegex(r.Refusal, "exact plan bytes"):
            r.review(self.args)

    def test_plan_domain_separated_identity_and_policy_refusal(self):
        for field, val, expected in [
            ("strategy_sha256", "e" * 64, "strategy identity"),
            ("configuration_sha256", "e" * 64, "configuration identity"),
            ("owner_sha256", "e" * 64, "owner identity"),
            ("schema", "other", "owner schema"),
            ("runtime_database_sha256", "b" * 64, "database roles"),
            ("max_order_notional_usdt", "101", "risk bounds"),
            ("fee_reserve_rate", "0.010", "fee reserve"),
            ("strategy_execution_enabled", True, "nontrading"),
            ("leverage", True, "leverage"),
            ("parameters", {"unknown name": "1"}, "parameter name"),
        ]:
            with self.subTest(field=field):
                changed = {**self.plan, field: val}
                self.plan_path.write_bytes(encoded(changed))
                self.args.plan_sha256 = r.sha(self.plan_path.read_bytes())
                with self.assertRaisesRegex(r.Refusal, expected):
                    self.review()

    def test_report_identity_contract_and_type_must_match(self):
        for field, val in [
            ("product", "binance-mainnet"), ("owner_sha256", "f" * 64),
            ("schema", "wrong"), ("strategy_sha256", "f" * 64),
            ("runtime_database_sha256", "f" * 64),
        ]:
            changed = copy.deepcopy(self.report)
            changed["identity"][field] = val
            self.rejects(changed, "report/plan identity mismatch")
        for field, val in [
            ("duration_seconds", 61), ("drain_seconds", 19), ("max_orders", 3),
            ("max_market_events", 101), ("drain_policy", "cancel-owned-order"),
            ("relay_port", 1234),
        ]:
            changed = copy.deepcopy(self.report)
            changed["identity"]["execution_contract"][field] = val
            self.rejects(changed, "selected execution contract mismatch")
        self.args.max_orders = 1
        self.report["identity"]["execution_contract"]["max_orders"] = True
        self.rejects(self.report, "selected execution contract mismatch")

    def test_relay_port_and_cancel_policy_selected_independently(self):
        self.args.market_source = "loopback-relay"
        with self.assertRaisesRegex(r.Refusal, "relay port"):
            self.review()
        self.args.relay_port = 1234
        self.args.drain_policy = "cancel-owned-order"
        self.report["identity"]["market_source"] = "loopback-relay"
        self.report["identity"]["execution_contract"] = r.contract(self.args)
        self.assertEqual(self.review()["local_outcome"], "local_read_only_release")
        self.args.market_source = "direct"
        with self.assertRaisesRegex(r.Refusal, "direct mode"):
            self.review()

    def test_counters_cannot_exceed_limits_or_invent_accounting(self):
        self.armed()
        for field, val, expected in [
            ("market_observations", 101, "market observation limit"),
            ("suppressed_market_observations", 1, "market accounting"),
            ("dispatch_attempts", 3, "dispatch accounting"),
            ("abandoned_decisions", 1, "dispatch accounting"),
            ("uncertain_acknowledgments", 3, "uncertain ACK"),
            ("terminal_receipts", 3, "terminal accounting"),
            ("terminal_notifications", 3, "terminal accounting"),
            ("private_updates", 101027, "private_updates"),
            ("dispatch_attempts", True, "dispatch_attempts"),
        ]:
            with self.subTest(field=field):
                changed = copy.deepcopy(self.report)
                changed["counts"][field] = val
                self.rejects(changed, expected)
        changed = copy.deepcopy(self.report)
        changed["counts"]["market_observations"] = 3
        self.rejects(changed, "market accounting gap")

    def test_stop_limit_and_callback_error_consistency(self):
        self.armed()
        changed = copy.deepcopy(self.report)
        changed["counts"]["dispatch_attempts"] = 1
        changed["counts"]["terminal_receipts"] = 1
        changed["counts"]["terminal_notifications"] = 1
        self.rejects(changed, "order limit reason")
        self.report.update(stop_reason="callback_deadline", callback_error="callback_deadline",
                           exit_code=1)
        self.args.observed_exit_code = 1
        self.report["counts"]["market_observations"] = 3
        self.assertEqual(self.review()["local_outcome"], "local_execution_failure")
        self.report["callback_error"] = None
        self.rejects(self.report, "active callback failure not retained")

    def test_pending_order_and_quiet_drain_cannot_conflict(self):
        self.armed()
        snap = self.report["last_local_snapshot"]
        snap.update(pending_order="69f70895-4a0e-4506-9c2e-f26b536a1af1",
                    verified_exchange_id=123, cancel_attempted=True)
        self.rejects(self.report, "quiet drain with pending order")
        self.report.update(drain="unresolved", exit_code=1)
        self.args.observed_exit_code = 1
        self.assertEqual(self.review()["local_outcome"], "local_execution_failure")
        snap["verified_exchange_id"] = None
        self.rejects(self.report, "cancel without verified order")
        snap["cancel_attempted"] = False
        snap["pending_order"] = "not-a-uuid"
        self.rejects(self.report, "pending order UUID")
        snap["pending_order"] = None
        snap["verified_exchange_id"] = 123
        self.rejects(self.report, "order fields without pending order")

    def test_observed_exit_status_and_prohibited_authority(self):
        self.args.observed_exit_code = 3
        self.rejects(self.report, "observed process exit status mismatch")
        self.args.observed_exit_code = 0
        for field in ["automatic_restart_allowed", "authenticated_demo_qualification_claimed"]:
            self.rejects({**self.report, field: True}, "prohibited authority claim")
        self.rejects({**self.report, "exit_code": 3}, "reported exit code mismatch")
        self.rejects({**self.report, "read_only_lease_released": False}, "release/recovery flags")
        self.rejects({**self.report, "report_version": "other"}, "report version")
        self.rejects({**self.report, "credential": "unexpected"}, "active report fields")

    def test_observe_only_refuses_cancellation_and_unarmed_nonflat(self):
        self.armed()
        self.report["cancellation"] = "acknowledged"
        self.rejects(self.report, "observe-only cancellation")
        self.report["cancellation"] = "not_attempted"
        self.report["last_local_snapshot"].update(
            durable_unresolved=False, position_quantity="0.01")
        self.rejects(self.report, "nonflat without durable marker")

    def test_duplicate_nonfinite_invalid_json_and_bounded_artifacts(self):
        for raw, expected in [
            (b'{"identity":1,"identity":2}', "duplicate JSON key"),
            (b'{"identity":NaN}', "nonfinite JSON"),
            (b"\xff", "decode failed"),
            (b" " * (r.MAX_BYTES + 1), "artifact size"),
            (b"", "artifact size"),
        ]:
            self.report_path.write_bytes(raw)
            self.args.report_sha256 = r.sha(raw)
            with self.assertRaisesRegex(r.Refusal, expected):
                r.review(self.args)

    @unittest.skipUnless(hasattr(os, "mkfifo") and hasattr(os, "O_NOFOLLOW"), "Unix only")
    def test_nonregular_and_symlink_artifacts_refused_without_waiting(self):
        fifo = self.report_path
        os.mkfifo(fifo)
        with self.assertRaisesRegex(r.Refusal, "regular artifact"):
            r.load_pinned(fifo, "a" * 64)
        fifo.unlink()
        fifo.symlink_to(self.plan_path)
        with self.assertRaisesRegex(r.Refusal, "read or JSON decode failed"):
            r.load_pinned(fifo, self.args.plan_sha256)

    def test_cli_reports_consistency_without_mutating_inputs(self):
        self.write(self.report)
        args = [
            sys.executable, "-B", str(Path(r.__file__)),
            "--plan", str(self.plan_path), "--plan-sha256", self.args.plan_sha256,
            "--report", str(self.report_path), "--report-sha256", self.args.report_sha256,
            "--observed-exit-code", "0", "--duration-seconds", "60",
            "--drain-seconds", "20", "--max-orders", "2", "--max-market-events", "100",
            "--market-source", "direct", "--drain-policy", "observe-only",
        ]
        result = subprocess.run(args, capture_output=True, timeout=5, check=True)
        self.assertTrue(json.loads(result.stdout)["local_report_consistent"])
        self.assertEqual(r.sha(self.plan_path.read_bytes()), self.args.plan_sha256)
        self.assertEqual(r.sha(self.report_path.read_bytes()), self.args.report_sha256)
        args[args.index("--observed-exit-code") + 1] = "3"
        result = subprocess.run(args, capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertFalse(result.stdout)
        self.assertIn(b"observed process exit status mismatch", result.stderr)


if __name__ == "__main__":
    unittest.main()
