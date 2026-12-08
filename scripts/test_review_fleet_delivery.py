"""Exact selected fleet delivery inventory tests using real history/outbox DBs."""
import copy
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import unittest
from unittest.mock import patch

import canary_audit as audit
import deliver_fleet_incidents as delivery
import record_fleet_incidents as history
import review_fleet_delivery as review
import test_deliver_fleet_incidents as fixtures


ROOT = Path(__file__).resolve().parent


class ReviewTests(unittest.TestCase):
    def setUp(self):
        f = fixtures.DeliveryTests("test_empty_suffix_binds_baseline_and_does_not_send")
        f.setUp()
        self.addCleanup(f.doCleanups)
        self.f = f
        self.args = copy.copy(f.args)
        self.args.outbox = f.outbox()
        self.args.receipt = f.root / "selected-receipt.json"
        self.args.receipt_sha256 = None
        self.args.output = f.root / "review.json"

    def sync(self):
        self.args.head_sha256 = self.f.args.head_sha256
        self.args.delivery_config_sha256 = self.f.args.delivery_config_sha256

    def retain(self, raw):
        self.args.receipt.write_bytes(raw)
        self.args.receipt_sha256 = history.sha(raw)

    def export(self):
        self.sync()
        raw = review.export(self.args)
        self.retain(raw)
        return audit.parse(raw, review.MAX_RECEIPT)

    def no_authority(self, report):
        for field in ("receiver_acceptance_independently_attested",
                      "latest_outbox_attested", "continuous_coverage",
                      "downstream_notification_attested", "acknowledgement_authorized",
                      "recovery_attested", "trading_authorization"):
            self.assertIs(report[field], False, field)

    def test_empty_selected_suffix_is_valid_but_not_delivery_attestation(self):
        self.f.run_delivery()
        receipt = self.export()
        self.assertEqual(receipt["recorded_events"], [])
        report = review.review(self.args)
        self.assertEqual(report["selected_event_count"], 0)
        self.assertTrue(report["exact_selected_head_covered"])
        self.assertTrue(report["all_selected_events_recorded_accepted"])
        self.no_authority(report)

    def test_exact_accepted_and_pending_are_distinct_without_network(self):
        self.f.halt()
        self.f.run_delivery()
        self.f.fixture.a.status = 503
        self.f.record()
        self.f.receiver.fail = True
        self.f.run_delivery()
        before = self.f.engine_calls(), len(self.f.receiver.calls)
        before_db = self.args.outbox.read_bytes()
        receipt = self.export()
        expected = self.f.preview()["selected_events"]
        self.assertEqual([item["recorded_state"] for item in receipt["recorded_events"]],
                         ["accepted", "pending"])
        for item, exact in zip(receipt["recorded_events"], expected, strict=True):
            self.assertEqual({k: item[k] for k in exact}, exact)
        result = review.review(self.args)
        self.assertEqual(result["recorded_accepted_count"], 1)
        self.assertEqual(result["recorded_pending_count"], 1)
        self.assertEqual(result["first_pending_sequence"], 3)
        self.assertEqual(result["not_yet_enqueued_count"], 0)
        self.assertTrue(result["exact_selected_head_covered"])
        self.assertFalse(result["all_selected_events_recorded_accepted"])
        self.no_authority(result)
        self.assertEqual(before, (self.f.engine_calls(), len(self.f.receiver.calls)))
        self.assertEqual(before_db, self.args.outbox.read_bytes())

    def test_older_outbox_distinguishes_unenqueued_events_from_pending(self):
        self.f.halt()
        self.f.receiver.fail = True
        self.f.run_delivery()
        self.f.record()  # no change
        self.f.fixture.a.status = 503
        self.f.record()
        self.export()
        report = review.review(self.args)
        self.assertEqual(report["selected_event_count"], 2)
        self.assertEqual(report["recorded_pending_count"], 1)
        self.assertEqual(report["not_yet_enqueued_count"], 1)
        self.assertEqual(report["first_pending_sequence"], 2)
        self.assertEqual(report["first_not_yet_enqueued_sequence"], 4)
        self.assertFalse(report["exact_selected_head_covered"])

    def test_no_change_suffix_requires_binding_even_when_all_events_accepted(self):
        self.f.halt()
        self.f.run_delivery()
        self.f.record()
        self.export()
        result = review.review(self.args)
        self.assertEqual(result["recorded_accepted_count"], 1)
        self.assertEqual(result["not_yet_enqueued_count"], 0)
        self.assertFalse(result["exact_selected_head_covered"])
        self.assertFalse(result["all_selected_events_recorded_accepted"])
        self.f.run_delivery()
        self.export()
        self.assertTrue(review.review(self.args)["all_selected_events_recorded_accepted"])

    def test_independent_review_does_not_need_outbox_or_credentials(self):
        self.f.halt()
        self.f.run_delivery()
        self.export()
        self.args.outbox.unlink()
        with patch.dict(os.environ, {}, clear=True):
            result = review.review(self.args)
        self.assertEqual(result["recorded_accepted_count"], 1)
        self.assertFalse(self.args.outbox.exists())
        self.no_authority(result)

    def test_inventory_excludes_urls_body_financial_data_and_credentials(self):
        self.f.halt()
        self.f.run_delivery()
        self.export()
        raw = self.args.receipt.read_text()
        for secret in (self.f.value["webhook"], self.f.fixture.a.token,
                       self.f.fixture.b.token, "100.25", "account_pnl",
                       "strategy_pnl", "observed_changes", str(self.f.root)):
            self.assertNotIn(secret, raw)

    def test_missing_database_refuses_without_creating_state(self):
        self.f.halt()
        self.sync()
        with self.assertRaises((OSError, ValueError, sqlite3.Error)):
            review.export(self.args)
        self.assertFalse(self.args.outbox.exists())
        self.assertFalse(self.f.args.state_dir.exists())

    def test_tampered_outbox_row_and_missing_row_refuse(self):
        self.f.halt()
        self.f.run_delivery()
        self.sync()
        self.f.mutate("UPDATE deliveries SET body=body||x'20'")
        with self.assertRaisesRegex(ValueError, "bytes differ"):
            review.export(self.args)
        self.f.mutate("DELETE FROM deliveries")
        with self.assertRaisesRegex(ValueError, "inventory"):
            review.export(self.args)

    def test_outbox_prefix_and_scope_tampering_refuse(self):
        self.f.halt()
        self.f.run_delivery()
        self.sync()
        for column, value in (("observed_head", "f"*64), ("observed_sequence", 200),
                              ("config_sha256", "e"*64)):
            with self.subTest(column=column):
                with history.database(self.args.outbox, write=False) as db:
                    original = db.execute(f"SELECT {column} FROM delivery_scope").fetchone()[0]
                self.f.mutate(f"UPDATE delivery_scope SET {column}=?", (value,))
                with self.assertRaises(ValueError):
                    review.export(self.args)
                self.f.mutate(f"UPDATE delivery_scope SET {column}=?", (original,))

    def test_noncausal_acceptance_refuses_in_export_and_review(self):
        self.f.halt()
        self.f.fixture.a.status = 503
        self.f.record()
        self.f.receiver.fail = True
        self.f.run_delivery()
        value = self.export()
        value["recorded_events"][1]["recorded_state"] = "accepted"
        self.retain(audit.canonical(value))
        with self.assertRaisesRegex(ValueError, "noncausal"):
            review.review(self.args)
        self.f.mutate("UPDATE deliveries SET state='accepted' WHERE sequence=3")
        with self.assertRaisesRegex(ValueError, "noncausal"):
            review.export(self.args)

    def test_schema_extra_columns_and_objects_refuse(self):
        self.f.halt()
        self.f.run_delivery()
        self.sync()
        self.f.mutate("CREATE TABLE extras(value TEXT)")
        with self.assertRaisesRegex(ValueError, "schema"):
            review.export(self.args)
        self.f.mutate("DROP TABLE extras")
        self.f.mutate("ALTER TABLE deliveries ADD COLUMN extras TEXT")
        with self.assertRaisesRegex(ValueError, "columns"):
            review.export(self.args)

    def test_receipt_fields_sequence_digest_and_state_tampering_refuse_even_repinned(self):
        self.f.halt()
        self.f.run_delivery()
        original = self.export()
        for field, wrong in (("sequence", True), ("sequence", 3),
                             ("body_sha256", "f"*64), ("idempotency_key", "e"*64),
                             ("recorded_state", "sent"), ("recorded_state", [])):
            with self.subTest(field=field, wrong=wrong):
                value = copy.deepcopy(original)
                value["recorded_events"][0][field] = wrong
                self.retain(audit.canonical(value))
                with self.assertRaises(ValueError):
                    review.review(self.args)
        value = copy.deepcopy(original)
        value["recorded_events"] = []
        self.retain(audit.canonical(value))
        with self.assertRaisesRegex(ValueError, "inventory"):
            review.review(self.args)

    def test_independent_receipt_pin_and_canonical_encoding_required(self):
        self.f.halt()
        self.f.run_delivery()
        self.export()
        original = self.args.receipt.read_bytes()
        pin = self.args.receipt_sha256
        self.args.receipt_sha256 = "a"*64
        with self.assertRaises(ValueError):
            review.review(self.args)
        self.args.receipt_sha256 = pin
        self.retain(original + b" ")
        with self.assertRaisesRegex(ValueError, "noncanonical"):
            review.review(self.args)

    def test_different_selected_head_or_delivery_config_refuses_old_receipt(self):
        self.f.halt()
        self.f.run_delivery()
        self.export()
        self.f.record()
        self.sync()
        with self.assertRaisesRegex(ValueError, "selection"):
            review.review(self.args)
        self.f.value["webhook"] = "https://another.example.invalid/fleet"
        self.f.select()
        self.sync()
        with self.assertRaisesRegex(ValueError, "selection"):
            review.review(self.args)

    def test_receipt_size_bound_and_symlinks(self):
        self.f.halt()
        self.f.run_delivery()
        self.export()
        with patch.object(review, "MAX_RECEIPT", 10):
            with self.assertRaises(ValueError):
                review.export(self.args)
            with self.assertRaises(ValueError):
                review.review(self.args)
        old = self.args.receipt
        self.args.receipt = self.f.root / "linked.json"
        self.args.receipt.symlink_to(old)
        with self.assertRaises((ValueError, OSError)):
            review.review(self.args)

    def test_cli_exclusive_private_output_and_credential_free_review(self):
        self.f.halt()
        self.f.run_delivery()
        self.sync()
        common = [sys.executable, str(ROOT / "review_fleet_delivery.py")]
        for option in ("config", "history", "delivery_config", "config_sha256",
                       "head_sha256", "delivery_config_sha256"):
            common.extend(["--" + option.replace("_", "-"), str(getattr(self.args, option))])
        export = common + ["export", "--outbox", str(self.args.outbox),
                           "--output", str(self.args.receipt)]
        completed = subprocess.run(export, capture_output=True, timeout=15, env={})
        self.assertEqual(completed.returncode, 0, completed.stderr)
        pin = audit.parse(completed.stdout)["receipt_sha256"]
        self.assertEqual(pin, history.sha(self.args.receipt.read_bytes()))
        self.assertEqual(self.args.receipt.stat().st_mode & 0o777, 0o600)
        self.assertNotEqual(subprocess.run(export, capture_output=True, timeout=15).returncode, 0)
        self.args.outbox.unlink()
        verify = common + ["review", "--receipt", str(self.args.receipt),
                           "--receipt-sha256", pin, "--output", str(self.args.output)]
        completed = subprocess.run(verify, capture_output=True, timeout=15, env={})
        self.assertEqual(completed.returncode, 0, completed.stderr)
        result = audit.parse(self.args.output.read_bytes())
        self.assertEqual(result["recorded_accepted_count"], 1)
        self.assertEqual(self.args.output.stat().st_mode & 0o777, 0o600)
        self.assertNotEqual(subprocess.run(verify, capture_output=True, timeout=15).returncode, 0)
        self.no_authority(result)


if __name__ == "__main__":
    unittest.main()
