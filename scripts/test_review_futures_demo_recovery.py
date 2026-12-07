"""Independent offline checks, not authenticated exchange qualification."""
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
import review_futures_demo_recovery as v
from test_review_futures_demo_operator import encoded, plan_fixture

SESSION = "01000000-0000-4000-8000-000000000001"
BUY = "02000000-0000-4000-8000-000000000001"
SELL = "02000000-0000-4000-8000-000000000002"
FILL = "03000000-0000-4000-8000-000000000001"


def fixture():
    plan = plan_fixture()
    plan_bytes = encoded(plan)
    args = argparse.Namespace(
        product=r.PRODUCT, owner_sha256=plan["owner_sha256"],
        runtime_database_sha256=plan["runtime_database_sha256"],
        plan_sha256=r.sha(plan_bytes), epoch=7, session_id=SESSION,
        inspection_exit_code=0, audit_exit_code=0,
    )
    buy_fill = {
        "fill_id": FILL, "exchange_trade_id": 11, "quantity": "2.000",
        "price": "100", "fee_usdt": "0.20", "realized_pnl_usdt": "0.00",
        "filled_at_ms": 3000,
    }
    buy = {
        "client_order_id": BUY, "exchange_order_id": "100",
        "status": "Filled", "submission": "Accepted", "side": "Buy",
        "order_type": "Limit", "quantity": "2", "price": "100",
        "filled_quantity": "2", "reduce_only": False,
        "created_at_ms": 2000, "updated_at_ms": 3000, "fills": [buy_fill],
    }
    sell = {
        "client_order_id": SELL, "exchange_order_id": None,
        "status": "New", "submission": "Uncertain", "side": "Sell",
        "order_type": "Market", "quantity": "1", "price": None,
        "filled_quantity": "0", "reduce_only": True,
        "created_at_ms": 4000, "updated_at_ms": 4000, "fills": [],
    }
    local = {
        **dict.fromkeys(v.AUTHORITY, False),
        "recovery_report_version": v.LOCAL_VERSION, "action": "inspect-recovery",
        "identity": {**{k: plan[k] for k in v.IDENTITY_FIELDS},
                     "plan_sha256": args.plan_sha256},
        "phase": "execution_unresolved", "epoch": 7, "session_id": SESSION,
        "signed_quantity": "2", "realized_pnl_usdt": "0", "fees_usdt": "0.2",
        "pending_order": SELL, "orders": [buy, sell],
        "startup_baseline": {
            "owner_sha256": args.owner_sha256, "epoch": 7, "session_id": SESSION,
            "wallet_usdt": "250.00", "available_usdt": "250",
            "observed_at_ms": 1000,
        },
        "database_snapshot_only": True, "exchange_verified": False,
    }
    suffix = {
        "exchange_trade_id": 12, "quantity": "1", "price": "101",
        "fee_usdt": "0.101", "realized_pnl_usdt": "1", "filled_at_ms": 5000,
    }
    audit = {
        **dict.fromkeys(v.AUTHORITY, False),
        "audit_report_version": v.AUDIT_VERSION, "action": "audit-recovery",
        "local_snapshot": copy.deepcopy(local), "epoch": 7, "session_id": SESSION,
        "remote_known_orders": [
            {"client_order_id": BUY, "exchange_order_id": 100, "status": "Filled",
             "executed_quantity": "2", "updated_at_ms": 3000, "uncommitted_suffix": []},
            {"client_order_id": SELL, "exchange_order_id": 101, "status": "Filled",
             "executed_quantity": "1", "updated_at_ms": 5000, "uncommitted_suffix": [suffix]},
        ],
        "pending_client_order": SELL,
        "remote_projection": {
            "signed_quantity": "1", "realized_pnl_usdt": "1",
            "fees_usdt": "0.301", "uncommitted_fill_count": 1,
        },
        "observed_account": {
            "wallet_usdt": "250.699", "available_usdt": "180",
            "position_quantity": "1", "isolated_wallet": "50",
        },
        "wallet_baseline_arithmetic_agrees": True, "expected_wallet_usdt": "250.699",
        "authenticated_known_order_and_account_audit_completed": True,
        "complete_exchange_history_verified": False,
        "atomic_exchange_snapshot_verified": False, "uncommitted_suffix_written": False,
    }
    return args, plan_bytes, local, audit


class RecoveryReviewTests(unittest.TestCase):
    def setUp(self):
        self.args, self.plan, self.local, self.audit = fixture()

    def review(self, sync=True):
        if sync:
            self.audit["local_snapshot"] = copy.deepcopy(self.local)
        local, audit = encoded(self.local), encoded(self.audit)
        self.args.inspection_sha256 = r.sha(local)
        self.args.audit_sha256 = r.sha(audit)
        return v.review(self.args, self.plan, local, audit)

    def refuse(self, message, sync=True):
        with self.assertRaisesRegex(r.Refusal, message):
            self.review(sync)

    def test_exact_prefix_and_remote_suffix(self):
        result = self.review()
        self.assertEqual(result["known_order_count"], 2)
        self.assertEqual(result["uncommitted_fill_count"], 1)
        self.assertTrue(result["wallet_baseline_arithmetic_agrees"])
        self.assertTrue(result["local_consistency_only"])
        self.assertFalse(result["exchange_provenance_verified"])
        for field in v.AUTHORITY:
            self.assertIs(result[field], False)
        self.assertNotIn("observed_account", result)

    def test_legacy_without_baseline_is_not_wallet_verification(self):
        self.local["startup_baseline"] = None
        self.audit["expected_wallet_usdt"] = None
        self.audit["wallet_baseline_arithmetic_agrees"] = False
        self.assertFalse(self.review()["wallet_baseline_arithmetic_agrees"])
        self.audit["wallet_baseline_arithmetic_agrees"] = True
        self.refuse("absent wallet baseline")

    def test_empty_unresolved_journal_is_not_recovery_authority(self):
        self.local.update(orders=[], pending_order=None, signed_quantity="0",
                          fees_usdt="0")
        self.audit.update(remote_known_orders=[], pending_client_order=None,
                          remote_projection={"signed_quantity": "0", "realized_pnl_usdt": "0",
                                             "fees_usdt": "0", "uncommitted_fill_count": 0},
                          expected_wallet_usdt="250")
        self.audit["observed_account"].update(position_quantity="0", isolated_wallet="0",
                                               wallet_usdt="250", available_usdt="250")
        self.assertFalse(self.review()["resume_authorized"])

    def test_wrong_external_plan_and_owner_pins(self):
        for field in ("plan_sha256", "owner_sha256", "runtime_database_sha256"):
            with self.subTest(field=field):
                old = getattr(self.args, field)
                setattr(self.args, field, "f" * 64)
                self.refuse("selected")
                setattr(self.args, field, old)

    def test_original_marker_required(self):
        for field, value in (("phase", "idle"), ("phase", "observing"),
                             ("epoch", True), ("session_id", BUY)):
            with self.subTest(field=field, value=value):
                original = self.local[field]
                self.local[field] = value
                self.refuse("original|local epoch")
                self.local[field] = original

    def test_nested_snapshot_must_equal_independent_receipt(self):
        self.audit["local_snapshot"]["epoch"] = 8
        self.refuse("audit original snapshot", sync=False)
        self.audit["local_snapshot"] = copy.deepcopy(self.local)
        self.audit["local_snapshot"]["orders"][0]["reduce_only"] = 0
        self.refuse("audit original snapshot", sync=False)

    def test_all_authority_flags_must_be_literal_false(self):
        for obj in (self.local, self.audit):
            for key in v.AUTHORITY:
                with self.subTest(key=key):
                    obj[key] = True
                    self.refuse(key)
                    obj[key] = 0
                    self.refuse(key)
                    obj[key] = False

    def test_remote_claims_cannot_be_promoted(self):
        for key in ("complete_exchange_history_verified", "atomic_exchange_snapshot_verified",
                    "uncommitted_suffix_written"):
            self.audit[key] = True
            self.refuse(key)
            self.audit[key] = False
        self.audit["authenticated_known_order_and_account_audit_completed"] = 1
        self.refuse("authenticated_known_order")

    def test_nonzero_process_status_even_with_valid_json(self):
        for key in ("inspection_exit_code", "audit_exit_code"):
            setattr(self.args, key, 1)
            self.refuse(key)
            setattr(self.args, key, False)
            self.refuse(key)
            setattr(self.args, key, 0)

    def test_terminal_remote_and_complete_order_identity(self):
        self.audit["remote_known_orders"][1]["status"] = "New"
        self.refuse("remote terminal")
        self.audit["remote_known_orders"][1]["status"] = "Filled"
        self.audit["remote_known_orders"][1]["exchange_order_id"] = 100
        self.refuse("remote exchange identity")
        self.audit["remote_known_orders"].pop()
        self.refuse("known order count")

    def test_local_terminal_order_cannot_gain_suffix(self):
        self.audit["remote_known_orders"][0]["uncommitted_suffix"] = [
            copy.deepcopy(self.audit["remote_known_orders"][1]["uncommitted_suffix"][0])]
        self.refuse("terminal durable history")

    def test_limit_price_and_decimal_exactness(self):
        fill = self.local["orders"][0]["fills"][0]
        fill["price"] = "100.00000000000000000000000001"
        self.refuse("limit fill price")
        fill["price"] = "100"
        fill["quantity"] = 2
        self.refuse("fill quantity")
        fill["quantity"] = "2"
        fill["fee_usdt"] = "-0.01"
        self.refuse("fill fee")

    def test_reducing_scope_and_opening_pnl(self):
        self.local["orders"][1]["reduce_only"] = False
        self.refuse("reduce-only order scope")
        self.local["orders"][1]["reduce_only"] = True
        self.local["orders"][1]["quantity"] = "3"
        self.audit["remote_known_orders"][1]["executed_quantity"] = "3"
        self.refuse("reduce-only order scope")
        self.local["orders"][1]["quantity"] = "1"
        self.audit["remote_known_orders"][1]["executed_quantity"] = "1"
        self.local["orders"][0]["fills"][0]["realized_pnl_usdt"] = "0.01"
        self.refuse("opening realized PnL")

    def test_suffix_trade_identity_and_chronology(self):
        trade = self.audit["remote_known_orders"][1]["uncommitted_suffix"][0]
        trade["exchange_trade_id"] = 11
        self.refuse("trade identity order")
        trade["exchange_trade_id"] = 12
        trade["filled_at_ms"] = 2999
        self.refuse("trade chronology")
        trade["filled_at_ms"] = 5001
        self.refuse("fill after observation")

    def test_projection_and_fill_count_recomputed(self):
        for key, value in (("signed_quantity", "0"), ("realized_pnl_usdt", "1.01"),
                           ("fees_usdt", "0.3"), ("uncommitted_fill_count", True),
                           ("uncommitted_fill_count", 2)):
            old = self.audit["remote_projection"][key]
            self.audit["remote_projection"][key] = value
            self.refuse("projection|suffix count")
            self.audit["remote_projection"][key] = old
        self.local["fees_usdt"] = "0.1"
        self.refuse("projection mismatch")

    def test_wallet_and_account_recomputed(self):
        self.audit["observed_account"]["wallet_usdt"] = "250.700"
        self.refuse("wallet baseline mismatch")
        self.audit["observed_account"]["wallet_usdt"] = "250.699"
        self.audit["observed_account"]["position_quantity"] = "0"
        self.refuse("observed position mismatch")
        self.audit["observed_account"]["position_quantity"] = "1"
        self.local["startup_baseline"]["epoch"] = 8
        self.refuse("startup baseline identity")

    def test_bound_and_strict_fields(self):
        self.local["orders"] *= 11
        self.refuse("local order count")
        self.local["orders"] = self.local["orders"][:2]
        self.audit["unexpected"] = False
        self.refuse("audit fields")
        del self.audit["unexpected"]
        self.local["orders"][0]["fills"][0]["realized_pnl_usdt"] = None
        self.refuse("realized PnL")

    def test_private_exact_bytes_cli(self):
        with tempfile.TemporaryDirectory() as directory:
            command = [sys.executable, "-B", str(Path(v.__file__).resolve())]
            for key, content in (("plan", self.plan), ("inspection", encoded(self.local)),
                                 ("audit", encoded(self.audit))):
                path = Path(directory) / key
                path.write_bytes(content)
                path.chmod(0o600)
                command += ["--" + key, str(path), "--" + key + "-sha256", r.sha(content)]
            for key in ("product", "owner_sha256", "runtime_database_sha256", "epoch",
                        "session_id", "inspection_exit_code", "audit_exit_code"):
                command += ["--" + key.replace("_", "-"), str(getattr(self.args, key))]
            success = subprocess.run(command, capture_output=True, check=True)
            self.assertEqual(json.loads(success.stdout)["review_version"], v.VERSION)
            path = Path(directory) / "audit"
            path.chmod(0o644)
            refused = subprocess.run(command, capture_output=True)
            self.assertEqual(refused.returncode, 1)
            self.assertEqual(refused.stdout, b"")
            path.chmod(0o600)
            path.write_bytes(path.read_bytes() + b" ")
            refused = subprocess.run(command, capture_output=True)
            self.assertEqual(refused.returncode, 1)
            self.assertIn(b"SHA-256 mismatch", refused.stderr)

    def test_duplicate_key_and_pinned_bytes(self):
        local = encoded(self.local)
        audit = b'{"epoch":7,' + encoded(self.audit)[1:]
        self.args.inspection_sha256 = r.sha(local)
        self.args.audit_sha256 = r.sha(audit)
        with self.assertRaisesRegex(r.Refusal, "duplicate JSON key"):
            v.review(self.args, self.plan, local, audit)
        with self.assertRaisesRegex(r.Refusal, "selected audit_sha256 bytes"):
            v.review(self.args, self.plan, local, audit + b" ")


if __name__ == "__main__":
    unittest.main()
