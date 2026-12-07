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


def scoped_fixture():
    args, plan, local, known = fixture()
    income = {
        **dict.fromkeys(v.NON_AUTHORITY, False),
        "income_audit_report_version": v.INCOME_VERSION,
        "action": "audit-recovery-income",
        "known_order_audit": known,
        v.INCOME_AGREEMENT: True,
        "income_observation": {
            "start_ms": 1000, "first_end_ms": 6000, "second_end_ms": 6500,
            "commission_usdt": "0.301", "realized_pnl_usdt": "1",
            "rows": [
                {"income_type": "COMMISSION", "transaction_id": 20,
                 "exchange_trade_id": 11, "amount_usdt": "-0.20", "time_ms": 3000},
                {"income_type": "COMMISSION", "transaction_id": 21,
                 "exchange_trade_id": 12, "amount_usdt": "-0.101", "time_ms": 5000},
                # Transaction identity is scoped by income type.
                {"income_type": "REALIZED_PNL", "transaction_id": 21,
                 "exchange_trade_id": 12, "amount_usdt": "1", "time_ms": 5001},
            ],
        },
    }
    history = {
        **dict.fromkeys(v.NON_AUTHORITY, False),
        "history_audit_report_version": v.HISTORY_VERSION,
        "action": "audit-recovery-history", "income_audit": income,
        v.HISTORY_AGREEMENT: True,
        "order_history_observation": {
            "start_ms": 1000, "first_end_ms": 7000, "second_end_ms": 8000,
            **dict.fromkeys(v.HISTORY_SCOPES, True),
            "orders": [
                {"client_order_id": BUY, "exchange_order_id": 100,
                 "status": "Filled", "executed_quantity": "2.0",
                 "created_at_ms": 2000, "updated_at_ms": 3000,
                 "exchange_trade_ids": [11]},
                {"client_order_id": SELL, "exchange_order_id": 101,
                 "status": "Filled", "executed_quantity": "1",
                 "created_at_ms": 4000, "updated_at_ms": 5000,
                 "exchange_trade_ids": [12]},
            ],
        },
    }
    return args, plan, local, income, history


class ScopedRecoveryReviewTests(unittest.TestCase):
    def setUp(self):
        self.args, self.plan, self.local, self.income, self.history = scoped_fixture()

    def review(self, audit=None):
        audit = self.history if audit is None else audit
        local_bytes, audit_bytes = encoded(self.local), encoded(audit)
        self.args.inspection_sha256 = r.sha(local_bytes)
        self.args.audit_sha256 = r.sha(audit_bytes)
        return v.review(self.args, self.plan, local_bytes, audit_bytes)

    def refuse(self, regex, audit=None):
        with self.assertRaisesRegex(r.Refusal, regex):
            self.review(audit)

    def assert_no_authority(self, result):
        self.assertIs(result["local_consistency_only"], True)
        for flag in v.NON_AUTHORITY | {"exchange_provenance_verified"}:
            self.assertIs(result[flag], False, flag)

    def test_income_and_history_use_outer_digest(self):
        for audit in (self.income, self.history):
            with self.subTest(action=audit["action"]):
                result = self.review(audit)
                self.assertEqual(result["review_version"], v.SCOPED_VERSION)
                self.assertEqual(result["audit_sha256"], r.sha(encoded(audit)))
                self.assertEqual(result["audit_scope"], audit["action"])
                self.assertEqual(result["uncommitted_fill_count"], 1)
                self.assert_no_authority(result)
                scope = result["bounded_receipt_consistency"]
                self.assertEqual(scope["income_row_count"], 3)
                self.assertEqual(scope["owned_trade_count"], 2)
                self.assertIs(scope["income_receipt_locally_consistent"], True)
                self.assertEqual(scope["order_history_receipt_locally_consistent"],
                                 audit is self.history)
        self.assertEqual(self.review()["bounded_receipt_consistency"]["history_trade_count"], 2)

    def test_inner_digest_cannot_select_outer_receipt(self):
        self.review()
        self.args.audit_sha256 = r.sha(encoded(self.income))
        with self.assertRaisesRegex(r.Refusal, "selected audit_sha256 bytes"):
            v.review(self.args, self.plan, encoded(self.local), encoded(self.history))

    def test_original_known_scope_unchanged(self):
        known = self.income["known_order_audit"]
        result = self.review(known)
        self.assertEqual(result["review_version"], v.VERSION)
        self.assertNotIn("bounded_receipt_consistency", result)
        self.assert_no_authority(result)

    def test_no_outer_or_inner_authority(self):
        for level in (self.history, self.income, self.income["known_order_audit"]):
            for flag in v.NON_AUTHORITY:
                with self.subTest(action=level["action"], flag=flag):
                    level[flag] = True
                    self.refuse(flag)
                    level[flag] = False

    def test_scope_versions_and_schema_are_exact(self):
        for receipt, version in ((self.history, "history_audit_report_version"),
                                 (self.income, "income_audit_report_version")):
            old = receipt[version]
            receipt[version] = "unsupported"
            self.refuse("version/action")
            receipt[version] = old
            receipt["extra"] = True
            self.refuse("audit fields")
            del receipt["extra"]
        for key in v.HISTORY_SCOPES:
            self.history["order_history_observation"][key] = 1
            self.refuse(key)
            self.history["order_history_observation"][key] = True

    def test_outer_receipt_agreement_not_assumed(self):
        for receipt, flag in ((self.history, v.HISTORY_AGREEMENT),
                              (self.income, v.INCOME_AGREEMENT)):
            receipt[flag] = False
            self.refuse(flag)
            receipt[flag] = True

    def test_nested_snapshot_and_arithmetic_still_checked(self):
        known = self.income["known_order_audit"]
        known["local_snapshot"]["epoch"] = 9
        self.refuse("original snapshot")
        known["local_snapshot"]["epoch"] = 7
        known["observed_account"]["wallet_usdt"] = "999"
        self.refuse("wallet baseline mismatch")

    def test_missing_original_baseline_not_qualified(self):
        self.local["startup_baseline"] = None
        known = self.income["known_order_audit"]
        known["local_snapshot"] = copy.deepcopy(self.local)
        known["expected_wallet_usdt"] = None
        known["wallet_baseline_arithmetic_agrees"] = False
        self.refuse("original wallet baseline")

    def test_income_window_is_original_and_bounded(self):
        obs = self.income["income_observation"]
        for field, value in (("start_ms", 999), ("first_end_ms", 999),
                             ("second_end_ms", 5999), ("second_end_ms", 1000 + v.INCOME_WINDOW),
                             ("first_end_ms", True)):
            with self.subTest(field=field, value=value):
                old = obs[field]
                obs[field] = value
                self.refuse("window|observation end", self.income)
                obs[field] = old

    def test_income_rows_and_fills_must_fit_earliest_observation(self):
        obs = self.income["income_observation"]
        obs["rows"][-1]["time_ms"] = 6001
        self.refuse("income row window")
        obs["rows"][-1]["time_ms"] = 5001
        obs["first_end_ms"] = 4999
        self.refuse("income trade window")

    def test_nonzero_rows_required_even_if_totals_forged(self):
        obs = self.income["income_observation"]
        obs["rows"].pop()
        obs["realized_pnl_usdt"] = "0"
        self.refuse("nonzero income row missing")

    def test_zero_row_optional_but_foreign_zero_not_admitted(self):
        obs = self.income["income_observation"]
        zero = {"income_type": "REALIZED_PNL", "transaction_id": 22,
                "exchange_trade_id": 11, "amount_usdt": "0", "time_ms": 5001}
        obs["rows"].append(zero)
        self.assertEqual(self.review()["bounded_receipt_consistency"]["income_row_count"], 4)
        zero["exchange_trade_id"] = 999
        self.refuse("contradicts owned trades")

    def test_income_duplicate_transactions_and_trade_kinds(self):
        rows = self.income["income_observation"]["rows"]
        rows[1]["transaction_id"] = rows[0]["transaction_id"]
        self.refuse("contradicts owned trades")
        rows[1]["transaction_id"] = 21
        rows.insert(2, {**rows[1], "transaction_id": 22})
        self.refuse("contradicts owned trades")

    def test_income_order_and_unsupported_flows(self):
        rows = self.income["income_observation"]["rows"]
        rows[0], rows[1] = rows[1], rows[0]
        self.refuse("income row order")
        rows[0], rows[1] = rows[1], rows[0]
        rows[0]["income_type"] = "FUNDING_FEE"
        self.refuse("income type")

    def test_income_wrong_sign_amount_types_and_totals(self):
        obs = self.income["income_observation"]
        row = obs["rows"][0]
        for value in ("0.20", "-0.21", -0.20, "-0.20000000000000000000000000001"):
            old = row["amount_usdt"]
            row["amount_usdt"] = value
            self.refuse("income amount|contradicts owned trades")
            row["amount_usdt"] = old
        for field, value in (("commission_usdt", "0.3"), ("realized_pnl_usdt", "2")):
            old = obs[field]
            obs[field] = value
            self.refuse("income totals mismatch")
            obs[field] = old

    def test_full_income_page_refused_before_matching(self):
        obs = self.income["income_observation"]
        obs["rows"] = [obs["rows"][0]] * 1000
        self.refuse("income page bound")

    def test_history_window_order_and_bound(self):
        obs = self.history["order_history_observation"]
        for field, value in (("start_ms", 999), ("first_end_ms", 6499),
                             ("second_end_ms", 6999),
                             ("second_end_ms", 1000 + v.HISTORY_WINDOW)):
            old = obs[field]
            obs[field] = value
            self.refuse("observation window")
            obs[field] = old

    def test_history_missing_foreign_reordered_and_duplicated_orders(self):
        obs = self.history["order_history_observation"]
        original = obs["orders"]
        for orders in (original[:1], original + original[:1], original[::-1],
                       [original[0], original[0]]):
            obs["orders"] = orders
            self.refuse("history order count|identity or state")
        obs["orders"] = original
        obs["orders"][0]["client_order_id"] = SESSION
        self.refuse("identity or state")

    def test_history_terminal_state_exchange_id_and_quantity(self):
        order = self.history["order_history_observation"]["orders"][0]
        for field, value in (("exchange_order_id", 999), ("exchange_order_id", True),
                             ("status", "New"), ("status", "Cancelled"),
                             ("executed_quantity", "1"), ("updated_at_ms", 3001)):
            old = order[field]
            order[field] = value
            self.refuse("history exchange order|history terminal status|identity or state")
            order[field] = old

    def test_history_trade_ids_exact_and_typed(self):
        order = self.history["order_history_observation"]["orders"][0]
        for ids in ([], [12], [11, 11], [True], ["11"], [11, 12]):
            with self.subTest(ids=ids):
                order["exchange_trade_ids"] = ids
                self.refuse("history trade identit")

    def test_history_chronology_reconciled_to_durable_and_venue(self):
        order = self.history["order_history_observation"]["orders"][0]
        for created in (999, 3001):
            order["created_at_ms"] = created
            self.refuse("history order window")
        # Move the local fill earlier than exchange creation but keep the
        # prior known-order reviewer valid: the history extension must refuse.
        self.local["orders"][0]["fills"][0]["filled_at_ms"] = 2500
        self.income["known_order_audit"]["local_snapshot"] = copy.deepcopy(self.local)
        order["created_at_ms"] = 2600
        self.refuse("history order/fill chronology")

    def test_history_zero_fill_terminal_cancellation(self):
        remote = self.income["known_order_audit"]["remote_known_orders"][1]
        remote.update(status="Cancelled", executed_quantity="0", uncommitted_suffix=[])
        known = self.income["known_order_audit"]
        known["remote_projection"].update(signed_quantity="2", realized_pnl_usdt="0",
                                          fees_usdt="0.2", uncommitted_fill_count=0)
        known["observed_account"].update(position_quantity="2", wallet_usdt="249.8")
        known["expected_wallet_usdt"] = "249.8"
        income = self.income["income_observation"]
        income.update(rows=income["rows"][:1], commission_usdt="0.2", realized_pnl_usdt="0")
        history = self.history["order_history_observation"]["orders"][1]
        history.update(status="Cancelled", executed_quantity="0", exchange_trade_ids=[])
        result = self.review()
        self.assertEqual(result["bounded_receipt_consistency"]["history_trade_count"], 1)
        self.assert_no_authority(result)

    def test_empty_history_can_be_consistent_but_grants_no_authority(self):
        known = self.income["known_order_audit"]
        self.local.update(orders=[], pending_order=None, signed_quantity="0",
                          realized_pnl_usdt="0", fees_usdt="0")
        known.update(local_snapshot=copy.deepcopy(self.local), pending_client_order=None,
                     remote_known_orders=[], expected_wallet_usdt="250")
        known["remote_projection"].update(signed_quantity="0", realized_pnl_usdt="0",
                                          fees_usdt="0", uncommitted_fill_count=0)
        known["observed_account"].update(wallet_usdt="250", position_quantity="0",
                                         isolated_wallet="0")
        self.income["income_observation"].update(rows=[], commission_usdt="0",
                                                  realized_pnl_usdt="0")
        self.history["order_history_observation"]["orders"] = []
        result = self.review()
        self.assertEqual(result["bounded_receipt_consistency"]["history_order_count"], 0)
        self.assert_no_authority(result)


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
