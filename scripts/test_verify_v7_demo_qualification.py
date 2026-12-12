import copy
import hashlib
import tempfile
import unittest
from pathlib import Path
from uuid import UUID

from verify_v7_demo_qualification import load, verify

B = 1_800_000_000_000
SESSION = str(UUID(int=1))
IDENTITY = {"product": "binance-usdm-demo", "schema": "fixture",
            **{k: "a" * 64 for k in ("owner_sha256", "strategy_sha256",
                "runtime_database_sha256", "plan_sha256")}}


def order(n, side, reduce):
    return {"client_order_id": str(UUID(int=n + 10)), "exchange_order_id": str(n),
            "status": "Filled", "submission": "Accepted", "side": side,
            "order_type": "Market", "quantity": "0.001", "filled_quantity": "0.001",
            "reduce_only": reduce,
            "fills": [{"exchange_trade_id": n, "quantity": "0.001", "price": "50000",
                       "fee_usdt": "0.01", "filled_at_ms": B+n*1000}]}


def audit(seq, orders, position):
    wallet = "199.99" if len(orders) == 1 else "199.98"
    snapshot = {"identity": IDENTITY, "epoch": 1, "session_id": SESSION,
                "phase": "execution_unresolved", "pending_order": None,
                "signed_quantity": position, "orders": orders}
    known = {"local_snapshot": snapshot, "epoch": 1, "session_id": SESSION,
             "authenticated_known_order_and_account_audit_completed": True,
             "remote_projection": {"uncommitted_fill_count": 0},
             "remote_known_orders": [
                 {"client_order_id": o["client_order_id"],
                  "exchange_order_id": int(o["exchange_order_id"]), "status": o["status"],
                  "executed_quantity": o["filled_quantity"], "uncommitted_suffix": []}
                 for o in orders]}
    return {"action": "audit-v7-runtime", "latest_checkpoint_verified": True,
            "bounded_current_account_reconciled": True, "resume_authorized": False,
            "automatic_restart_allowed": False, "owner_marker_changed": False,
            "checkpoint_sequence": seq, "checkpoint_sha256": str(seq) * 64,
            "remote_funding_suffix": 0,
            "local": {"checkpoint_prefix_verified": True, "pending_order": False,
                      "resume_authorized": False, "durable_suffix_orders": 0,
                      "durable_suffix_funding": 0, "current_wallet_usdt": wallet,
                      "current_position": position},
            "authenticated": {"known_order_audit": known,
                "bounded_funding_wallet_reconciled": True, "wallet_after_funding_usdt": wallet,
                "signed_position": position, "funding_payments": []},
            "bounded_history": {"start_ms": B, "first_end_ms": B+seq*3000,
                "second_end_ms": B+seq*3000+100, "order_count": len(orders),
                "trade_count": len(orders), "funding_count": 0}}


def fixture():
    orders = [order(1, "Buy", False)]
    before = audit(1, orders, "0.001")
    after = audit(2, orders+[order(2, "Sell", True)], "0")
    restart = {"identity": IDENTITY, "action": "resume-v7",
               "resumed_original_epoch": 1, "resumed_original_session": SESSION,
               "selected_checkpoint_sequence": 1, "selected_checkpoint_sha256": "1"*64,
               "confirmed_signed_position": "0.001", "strategy_execution_enabled": True,
               "callback_error": None, "stop_reason": "duration",
               "last_local_snapshot": {"pending_order": None, "position_quantity": "0"},
               "counts": {"uncertain_acknowledgments": 0, "dispatch_attempts": 1,
                          "terminal_receipts": 1, "terminal_notifications": 1}}
    return tuple(copy.deepcopy(x) for x in (before, restart, after))


class QualificationTest(unittest.TestCase):
    def test_consistent_receipts_do_not_claim_authenticity(self):
        result = verify(*fixture())
        self.assertTrue(result["receipt_consistency_verified"])
        self.assertFalse(result["actual_testnet_qualification_claimed"])
        self.assertFalse(result["authenticated_evidence_provenance_independently_verified"])
        self.assertEqual(result["terminal_order_suffix"], 1)

    def test_refuses_stale_checkpoint_unknown_suffix_and_identity_drift(self):
        mutations = [
            (0, "latest_checkpoint_verified", False),
            (0, "remote_funding_suffix", 1),
            (1, "selected_checkpoint_sha256", "f"*64),
            (1, "confirmed_signed_position", "-0.001"),
            (1, "resumed_original_epoch", 2),
            (2, "checkpoint_sequence", 1),
            (2, "bounded_history", None),
            (2, "bounded_current_account_reconciled", False),
        ]
        for index, key, value in mutations:
            data = fixture()
            data[index][key] = value
            with self.subTest(key=key), self.assertRaises((ValueError, TypeError)):
                verify(*data)

    def test_refuses_missing_or_uncertain_terminal_evidence(self):
        for key in ("dispatch_attempts", "terminal_receipts", "terminal_notifications"):
            data = fixture()
            data[1]["counts"][key] = 0
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify(*data)
        data = fixture()
        data[1]["counts"]["uncertain_acknowledgments"] = 1
        with self.assertRaises(ValueError):
            verify(*data)

    def test_refuses_nonflat_final_state_and_changed_durable_prefix(self):
        data = list(fixture())
        data[2] = audit(2, [order(1, "Buy", False)], "0.001")
        with self.assertRaises(ValueError):
            verify(*data)
        data = fixture()
        data[2]["authenticated"]["known_order_audit"]["local_snapshot"]["orders"][0]["fills"][0]["price"] = "50001"
        with self.assertRaises(ValueError):
            verify(*data)

    def test_digest_pins_and_duplicate_json_refused(self):
        with tempfile.TemporaryDirectory() as temp:
            p = Path(temp) / "receipt.json"
            raw = b'{"action":"audit-v7-runtime"}'
            p.write_bytes(raw)
            self.assertEqual(load(p, hashlib.sha256(raw).hexdigest())["action"], "audit-v7-runtime")
            with self.assertRaises(ValueError):
                load(p, "0"*64)
            raw = b'{"x":1,"x":2}'
            p.write_bytes(raw)
            with self.assertRaises(ValueError):
                load(p, hashlib.sha256(raw).hexdigest())


if __name__ == "__main__":
    unittest.main()
