"""Independent selection/receipt checks using synthetic evidence only."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import bundle_futures_demo_evidence as storage
import review_futures_demo_operator as r
import review_futures_demo_terminal as t
from test_review_futures_demo_recovery import scoped_fixture


class TerminalTests(unittest.TestCase):
    def setUp(self):
        self.args, self.plan, self.local, _, self.history = scoped_fixture()
        self.local_bytes = storage.encoded(self.local)
        self.audit_bytes = storage.encoded(self.history)
        self.args.inspection_sha256 = r.sha(self.local_bytes)
        self.args.audit_sha256 = r.sha(self.audit_bytes)
        self.args.receipt_exit_code = 0
        self.selection = self.select()
        self.fresh = copy.deepcopy(self.history)
        self.fresh["income_audit"]["income_observation"].update(first_end_ms=9000, second_end_ms=10000)
        self.fresh["order_history_observation"].update(first_end_ms=11000, second_end_ms=12000)
        after = copy.deepcopy(self.local)
        remote = self.fresh["income_audit"]["known_order_audit"]["remote_known_orders"][-1]
        after["orders"][-1].update(exchange_order_id=str(remote["exchange_order_id"]),
                                  status=remote["status"], submission="Accepted",
                                  filled_quantity="1.0000000000",
                                  updated_at_ms=remote["updated_at_ms"],
                                  fills=[{**remote["uncommitted_suffix"][0],
                                          "fill_id": "03000000-0000-4000-8000-000000000002",
                                          "quantity": "1.0000000000", "fee_usdt": "0.1010000000"}])
        after.update(pending_order=None, signed_quantity="1", realized_pnl_usdt="1", fees_usdt="0.301")
        self.receipt = {
            **dict.fromkeys(t.DENIED, False),
            "terminal_reconciliation_version": t.RECEIPT_VERSION,
            "action": "reconcile-terminal", "identity": self.local["identity"],
            **{k: self.selection[k] for k in ("confirmed_inspection_sha256",
                                               "confirmed_history_selection_sha256",
                                               "confirmed_pending_order",
                                               "confirmed_history_not_before_ms")},
            "fresh_history_audit": self.fresh,
            "committed_inspection": after,
            "committed_inspection_sha256": r.sha(storage.encoded(after)),
            "newly_committed_fill_count": 1,
            "terminal_journal_commit_readback_verified": True,
            "original_owner_inspection_required": True,
        }

    def select(self):
        return t.selected(self.args, self.plan, self.local_bytes, self.audit_bytes)

    def verify(self):
        # Re-pin a maliciously altered receipt to make sure semantic
        # validation rejects it independently of the outer digest.
        self.receipt["committed_inspection_sha256"] = r.sha(storage.encoded(
            self.receipt["committed_inspection"]))
        raw = storage.encoded(self.receipt)
        self.args.receipt_sha256 = r.sha(raw)
        return t.verify(self.args, self.plan, self.local_bytes, self.audit_bytes, raw)

    def refuse(self, pattern):
        with self.assertRaisesRegex(r.Refusal, pattern):
            self.verify()

    def test_selection_matches_native_canonical_hash_and_is_not_write_authority(self):
        self.assertEqual(self.selection["confirmed_history_selection_sha256"],
                         t.selection_pin(self.history))
        self.assertEqual(self.selection["confirmed_history_not_before_ms"], 8000)
        self.assertFalse(self.selection["journal_write_authorized"])
        self.assertFalse(self.selection["exchange_provenance_verified"])
        self.assertEqual(t.selection_pin(self.fresh), t.selection_pin(self.history))
        self.assertEqual(self.select(), self.selection)

    def test_success_readback_matches_hypothetical_projection_without_authority(self):
        result = self.verify()
        self.assertTrue(result["local_commit_receipt_consistency_verified"])
        self.assertFalse(result["database_commit_independently_verified"])
        self.assertFalse(result["exchange_provenance_verified"])
        self.assertEqual(result["newly_committed_fill_count"], 1)
        for flag in t.DENIED:
            self.assertIs(result[flag], False)

    def test_scope_and_digest_drift(self):
        self.args.audit_sha256 = "0" * 64
        with self.assertRaises(r.Refusal):
            self.select()
        self.args.audit_sha256 = r.sha(self.audit_bytes)
        self.fresh["income_audit"]["known_order_audit"]["observed_account"]["available_usdt"] = "179"
        self.refuse("fresh terminal selection changed")

    def test_fresh_end_bounds_cannot_precede_original_observation(self):
        self.fresh["income_audit"]["income_observation"]["first_end_ms"] = 7000
        self.refuse("predates original history")

    def test_readback_original_owner_and_terminal_prefix(self):
        after = self.receipt["committed_inspection"]
        for key, value, pattern in (
            ("session_id", "01000000-0000-4000-8000-000000000002", "epoch/session"),
            ("phase", "idle", "unresolved"),
            ("pending_order", self.local["pending_order"], "pending marker"),
            ("signed_quantity", "2", "committed signed_quantity"),
        ):
            with self.subTest(key=key):
                old = after[key]
                after[key] = value
                self.refuse(pattern)
                after[key] = old
        after["orders"][0]["fills"][0]["price"] = "99"
        self.refuse("historical terminal rows changed")

    def test_suffix_exactness_and_no_duplicate_fill_identity(self):
        fill = self.receipt["committed_inspection"]["orders"][-1]["fills"][0]
        for key, value, pattern in (
            ("fill_id", self.local["orders"][0]["fills"][0]["fill_id"], "duplicate durable fill"),
            ("exchange_trade_id", 999, "committed exchange_trade_id"),
            ("price", "102", "committed price"),
            ("realized_pnl_usdt", "0", "committed realized_pnl"),
        ):
            with self.subTest(key=key):
                old = fill[key]
                fill[key] = value
                self.refuse(pattern)
                fill[key] = old
        self.receipt["newly_committed_fill_count"] = 0
        self.refuse("count mismatch")

    def test_receipt_authority_and_nonzero_exit_refused(self):
        for flag in t.DENIED:
            self.receipt[flag] = True
            self.refuse(flag)
            self.receipt[flag] = False
        self.args.receipt_exit_code = 1
        self.refuse("process status")

    def test_exact_input_sha_required_even_when_json_is_equal(self):
        self.local_bytes = json.dumps(self.local).encode()
        self.args.inspection_sha256 = r.sha(self.local_bytes)
        with self.assertRaisesRegex(r.Refusal, "canonical inspection"):
            self.select()

    def test_cli_retains_no_raw_receipt_and_refuses_symlink(self):
        script = Path(t.__file__).resolve()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            flags = []
            for name, raw in (("plan", self.plan), ("inspection", self.local_bytes),
                              ("audit", self.audit_bytes), ("receipt", storage.encoded(self.receipt))):
                path = root / name
                path.write_bytes(raw)
                path.chmod(0o600)
                flags += ["--" + name, str(path), "--" + name + "-sha256", r.sha(raw)]
            for key in ("product", "owner_sha256", "runtime_database_sha256", "epoch",
                        "session_id", "inspection_exit_code", "audit_exit_code", "receipt_exit_code"):
                flags += ["--" + key.replace("_", "-"), str(getattr(self.args, key))]
            cmd = [sys.executable, "-B", str(script), "verify", *flags]
            ok = subprocess.run(cmd, capture_output=True, check=False)
            self.assertEqual(ok.returncode, 0, ok.stderr)
            self.assertNotIn(b'"fresh_history_audit"', ok.stdout)
            self.assertNotIn(b'"committed_inspection"', ok.stdout)
            (root / "receipt").rename(root / "original")
            (root / "receipt").symlink_to(root / "original")
            refused = subprocess.run(cmd, capture_output=True, check=False)
            self.assertNotEqual(refused.returncode, 0)
            self.assertFalse(refused.stdout)


if __name__ == "__main__":
    unittest.main()
