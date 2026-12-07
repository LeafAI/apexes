"""Offline rehearsal tests: never contact a venue or database."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import bundle_futures_demo_evidence as storage
import rehearse_futures_demo_recovery as rehearsal
import review_futures_demo_operator as r
import review_futures_demo_recovery as v
from test_review_futures_demo_recovery import scoped_fixture
from test_review_futures_demo_operator import encoded


class RehearsalTests(unittest.TestCase):
    def setUp(self):
        self.args, self.plan, self.local, self.income, self.history = scoped_fixture()

    @property
    def known(self):
        return self.history["income_audit"]["known_order_audit"]

    def sync(self):
        self.known["local_snapshot"] = copy.deepcopy(self.local)

    def replay(self, audit=None):
        audit = self.history if audit is None else audit
        local_bytes, audit_bytes = encoded(self.local), encoded(audit)
        self.args.inspection_sha256 = r.sha(local_bytes)
        self.args.audit_sha256 = r.sha(audit_bytes)
        return rehearsal.replay(self.args, self.plan, local_bytes, audit_bytes)

    def refuse(self, message, audit=None):
        with self.assertRaisesRegex(r.Refusal, message):
            self.replay(audit)

    def assert_denied(self, result):
        for flag in rehearsal.DENIED:
            self.assertIs(result[flag], False, flag)
        self.assertIs(result["offline_rehearsal_only"], True)
        self.assertIs(result["original_owner_inspection_required"], True)
        self.assertIs(result["fresh_authenticated_reconciliation_required"], True)
        self.assertEqual(result["original_phase"], "execution_unresolved")
        self.assertEqual(result["projected_phase"], result["original_phase"])

    def test_missing_suffix_and_pending_transition(self):
        result = self.replay()
        self.assert_denied(result)
        self.assertEqual(result["disposition"], "terminal_nonflat_projection")
        self.assertEqual(result["original_terminal_order_count"], 1)
        self.assertEqual(result["projected_terminal_order_count"], 2)
        self.assertEqual(result["durable_projection"], {
            "signed_quantity": "2", "realized_pnl_usdt": "0",
            "fees_usdt": "0.2", "trade_count": 1,
        })
        self.assertEqual(result["hypothetical_projection"], {
            "signed_quantity": "1", "realized_pnl_usdt": "1",
            "fees_usdt": "0.301", "trade_count": 2,
        })
        self.assertEqual(result["hypothetical_delta"], {
            "signed_quantity": "-1", "realized_pnl_usdt": "1",
            "fees_usdt": "0.101", "trade_count": 1,
        })
        change = result["pending_order_transition"]
        self.assertEqual(change["client_order_id"], self.local["pending_order"])
        self.assertEqual(change["expected_submission"], "Uncertain")
        self.assertIsNone(change["expected_exchange_order_id"])
        self.assertEqual(change["proposed_exchange_order_id"], "101")
        self.assertEqual(change["proposed_status"], "Filled")
        self.assertEqual(change["proposed_submission"], "Accepted")
        self.assertEqual(change["proposed_updated_at_ms"], 5000)
        self.assertEqual(change["committed_prefix_count"], 0)
        self.assertEqual(change["proposed_suffix_count"], 1)
        self.assertIs(change["terminal_sequence_required"], True)
        self.assertEqual(change["expected_order_sha256"],
                         r.sha(storage.encoded(self.local["orders"][1])))
        self.assertEqual(change["proposed_suffix_sha256"], r.sha(storage.encoded(
            self.known["remote_known_orders"][1]["uncommitted_suffix"])))
        self.assertIsNone(result["projected_pending_order"])
        self.assertNotIn("uncommitted_suffix", change)
        self.assertNotIn('"fill_id"', json.dumps(result))

    def test_review_pin_and_repeated_replay(self):
        first = self.replay()
        self.assertEqual(first, self.replay())
        self.assertEqual(first["selection"]["audit_sha256"], self.args.audit_sha256)
        summary = v.review(self.args, self.plan, encoded(self.local), encoded(self.history))
        self.assertEqual(first["review_sha256"], r.sha(storage.encoded(summary)))
        self.history["order_history_observation"]["second_end_ms"] += 1
        other = self.replay()
        self.assertNotEqual(first["selection"]["audit_sha256"], other["selection"]["audit_sha256"])
        self.assertNotEqual(first["review_sha256"], other["review_sha256"])
        self.assertEqual(first["pending_order_transition"], other["pending_order_transition"])

    def test_lower_scope_not_sufficient(self):
        self.refuse("history receipt required", self.known)
        self.refuse("history receipt required", self.income)

    def test_failed_process_or_bad_pin(self):
        self.args.audit_exit_code = 1
        self.refuse("audit_exit_code")
        self.args.audit_exit_code = 0
        self.replay()
        self.args.audit_sha256 = "0" * 64
        with self.assertRaises(r.Refusal):
            rehearsal.replay(self.args, self.plan, encoded(self.local), encoded(self.history))

    def test_nested_authority_never_accepted(self):
        for obj in (self.history, self.history["income_audit"], self.known):
            obj["resume_authorized"] = True
            self.refuse("resume_authorized")
            obj["resume_authorized"] = False
        self.assert_denied(self.replay())

    def test_missing_income_row_and_history_identity(self):
        rows = self.history["income_audit"]["income_observation"]["rows"]
        row = rows.pop()
        self.refuse("required nonzero income")
        rows.append(row)
        self.history["order_history_observation"]["orders"][1]["exchange_trade_ids"] = [99]
        self.refuse("history trade identities")

    def test_original_order_already_terminal_no_rewrite(self):
        order = self.local["orders"][1]
        remote = self.known["remote_known_orders"][1]
        order.update(status="Filled", submission="Accepted", exchange_order_id="101",
                     filled_quantity="1", updated_at_ms=5000,
                     fills=[{**remote["uncommitted_suffix"][0],
                             "fill_id": "03000000-0000-4000-8000-000000000002"}])
        remote["uncommitted_suffix"] = []
        self.local.update(pending_order=None, signed_quantity="1", realized_pnl_usdt="1",
                          fees_usdt="0.301")
        self.known["pending_client_order"] = None
        self.known["remote_projection"]["uncommitted_fill_count"] = 0
        self.sync()
        result = self.replay()
        self.assert_denied(result)
        self.assertIsNone(result["pending_order_transition"])
        self.assertEqual(result["original_terminal_order_count"], 2)
        self.assertEqual(result["hypothetical_projection"], result["durable_projection"])
        self.assertEqual(result["hypothetical_delta"]["trade_count"], 0)

    def test_flat_projection_still_unresolved(self):
        order = self.local["orders"][1]
        order["quantity"] = "2"
        self.sync()
        remote = self.known["remote_known_orders"][1]
        remote["executed_quantity"] = "2"
        remote["uncommitted_suffix"][0]["quantity"] = "2"
        self.known["remote_projection"]["signed_quantity"] = "0"
        self.known["observed_account"]["position_quantity"] = "0"
        self.known["observed_account"]["isolated_wallet"] = "0"
        self.history["order_history_observation"]["orders"][1]["executed_quantity"] = "2"
        result = self.replay()
        self.assertEqual(result["disposition"], "terminal_flat_projection")
        self.assert_denied(result)

    def test_cancel_without_fabricated_fill(self):
        remote = self.known["remote_known_orders"][1]
        remote.update(status="Cancelled", executed_quantity="0", uncommitted_suffix=[])
        self.known["remote_projection"].update(signed_quantity="2", realized_pnl_usdt="0",
                                              fees_usdt="0.2", uncommitted_fill_count=0)
        self.known["observed_account"].update(wallet_usdt="249.8", position_quantity="2")
        self.known["expected_wallet_usdt"] = "249.8"
        income = self.history["income_audit"]["income_observation"]
        income.update(rows=income["rows"][:1], commission_usdt="0.2", realized_pnl_usdt="0")
        self.history["order_history_observation"]["orders"][1].update(
            status="Cancelled", executed_quantity="0", exchange_trade_ids=[])
        result = self.replay()
        self.assert_denied(result)
        change = result["pending_order_transition"]
        self.assertEqual(change["proposed_status"], "Cancelled")
        self.assertEqual(change["proposed_suffix_count"], 0)
        self.assertIs(change["terminal_sequence_required"], True)
        self.assertEqual(result["hypothetical_projection"], result["durable_projection"])

    def test_accepted_partial_fill_prefix_preserved(self):
        order = self.local["orders"][1]
        remote = self.known["remote_known_orders"][1]
        trade = remote["uncommitted_suffix"][0]
        order.update(quantity="2", status="PartiallyFilled", submission="Accepted",
                     exchange_order_id="101", filled_quantity="1", updated_at_ms=5000,
                     fills=[{**trade, "fill_id": "03000000-0000-4000-8000-000000000002"}])
        remote.update(status="Cancelled", uncommitted_suffix=[])
        self.local.update(signed_quantity="1", realized_pnl_usdt="1", fees_usdt="0.301")
        self.known["remote_projection"]["uncommitted_fill_count"] = 0
        self.history["order_history_observation"]["orders"][1]["status"] = "Cancelled"
        self.sync()
        result = self.replay()
        change = result["pending_order_transition"]
        self.assertEqual(change["expected_status"], "PartiallyFilled")
        self.assertEqual(change["committed_prefix_count"], 1)
        self.assertEqual(change["proposed_suffix_count"], 0)
        self.assertEqual(result["hypothetical_projection"], result["durable_projection"])
        self.assert_denied(result)

    def test_exact_database_column_precision(self):
        self.assertEqual(str(rehearsal.db_amount("0.000000000100", "fee")), "1.00E-10")
        for value in ("0.00000000001", "10000000000000000000000000000"):
            with self.subTest(value=value), self.assertRaisesRegex(r.Refusal, "representable"):
                rehearsal.db_amount(value, "fee")
        remote = self.known["remote_known_orders"][1]
        remote["uncommitted_suffix"][0]["price"] = "101.00000000001"
        self.refuse("representable")

    def test_unbounded_timestamp_and_durable_regression(self):
        with self.assertRaises(r.Refusal):
            rehearsal.journal_time(rehearsal.MAX_TIME + 1, "timestamp")
        self.local["orders"][1]["updated_at_ms"] = 7501
        self.sync()
        self.refuse("regresses durable")

    def test_pins_do_not_mutate_original_inputs(self):
        before = copy.deepcopy((self.local, self.history))
        self.replay()
        self.assertEqual(before, (self.local, self.history))


class RehearsalCliTests(unittest.TestCase):
    assert_denied = RehearsalTests.assert_denied

    def setUp(self):
        self.args, self.plan, self.local, self.income, self.history = scoped_fixture()
        tmp = tempfile.TemporaryDirectory(prefix="apexes-recovery-rehearsal-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.script = Path(rehearsal.__file__).resolve()
        self.files = {"plan": self.plan, "inspection": encoded(self.local),
                      "audit": encoded(self.history)}
        self.selection = []
        for key, data in self.files.items():
            path = self.root / key
            path.write_bytes(data)
            path.chmod(0o600)
            self.selection += ["--" + key, str(path), "--" + key + "-sha256", r.sha(data)]
        for key in ("product", "owner_sha256", "runtime_database_sha256", "epoch",
                    "session_id", "inspection_exit_code", "audit_exit_code"):
            self.selection += ["--" + key.replace("_", "-"), str(getattr(self.args, key))]

    def run_cli(self, action, extra=()):
        return subprocess.run([sys.executable, "-B", str(self.script), action,
                               *self.selection, *extra], capture_output=True, check=False, timeout=10)

    def test_cli_independent_verification_and_tamper(self):
        first = self.run_cli("rehearse")
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assert_denied(json.loads(first.stdout))
        path = self.root / "retained"
        path.write_bytes(first.stdout)
        path.chmod(0o600)
        flags = ["--rehearsal", str(path), "--rehearsal-sha256", r.sha(first.stdout)]
        verified = self.run_cli("verify", flags)
        self.assertEqual(verified.returncode, 0, verified.stderr)
        self.assertEqual(first.stdout, verified.stdout)
        tampered = json.loads(first.stdout)
        tampered["resume_authorized"] = True
        data = storage.encoded(tampered)
        path.write_bytes(data)
        flags[-1] = r.sha(data)
        refused = self.run_cli("verify", flags)
        self.assertNotEqual(refused.returncode, 0)
        self.assertFalse(refused.stdout)

    def test_cli_refuses_nonprivate_inputs_and_changed_pin(self):
        path = self.root / "audit"
        path.chmod(0o644)
        refused = self.run_cli("rehearse")
        self.assertNotEqual(refused.returncode, 0)
        self.assertFalse(refused.stdout)
        path.chmod(0o600)
        path.write_bytes(b"{}")
        refused = self.run_cli("rehearse")
        self.assertNotEqual(refused.returncode, 0)
        self.assertFalse(refused.stdout)


if __name__ == "__main__":
    unittest.main()
