"""Independent receiver retention: exact bytes, pinned history and signed review."""
import copy
import json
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
import retain_fleet_receiver as ledger
import review_fleet_receiver as receiver
import test_review_fleet_receiver as fixtures

ROOT = Path(__file__).resolve().parent


class LedgerTests(unittest.TestCase):
    def setUp(self):
        f = fixtures.ReceiverReviewTests("test_signed_matching_claim_binds_exact_selected_event")
        f.setUp()
        self.addCleanup(f.doCleanups)
        self.f = f
        self.delivery = f.f
        self.args = copy.copy(f.args)
        self.args.ledger = self.delivery.root / "receiver.sqlite"
        self.args.baseline_head_sha256 = self.delivery.value["baseline_head_sha256"]
        self.args.body = self.delivery.root / "wire.json"
        self.args.output = self.delivery.root / "receiver-export.json"
        self.args.receiver_head_sha256 = ledger.genesis(ledger.scope(self.args))

    def init(self):
        value = ledger.initialize(self.args)
        self.assertEqual(value["receiver_ledger_head_sha256"], self.args.receiver_head_sha256)
        self.assertEqual(value["retained_claim_count"], 0)
        self.assertFalse(value["receiver_acceptance_independently_attested"])
        self.assertEqual(self.args.ledger.stat().st_mode & 0o777, 0o600)
        return value

    def received(self):
        return [(key, raw.encode("ascii")) for _, key, raw in self.delivery.receiver.calls]

    def send_one(self):
        self.delivery.halt()
        self.delivery.run_delivery()
        self.sync()
        return self.received()[0]

    def sync(self):
        self.args.head_sha256 = self.delivery.args.head_sha256

    def payload(self, key, raw):
        self.args.body.write_bytes(raw)
        self.args.body_sha256 = history.sha(raw)
        self.args.idempotency_key = key

    def append(self, key, raw, advance=True):
        self.payload(key, raw)
        value = ledger.record(self.args)
        if advance:
            self.args.receiver_head_sha256 = value["receiver_ledger_head_sha256"]
        return value

    def event_key(self, raw):
        return history.sha(ledger.WIRE_DOMAIN + self.args.delivery_config_sha256.encode("ascii")
                           + b"\n" + raw)

    def changed(self, raw, **changes):
        return audit.canonical(json.loads(raw) | changes)

    def export(self):
        report = ledger.export(self.args)
        raw = self.args.output.read_bytes()
        self.assertEqual(report["receiver_inventory_sha256"], history.sha(raw))
        return receiver.inventory(raw)

    def mutate(self, sql, parameters=()):
        with history.database(self.args.ledger, write=True) as db:
            db.execute(sql, parameters)

    def no_authority(self, report):
        for key in ("receiver_ledger_completeness_attested", "http_sender_authenticated",
                    "receiver_acceptance_independently_attested", "external_custody_attested",
                    "downstream_notification_attested", "recovery_attested",
                    "acknowledgement_authorized", "delivery_retry_authorized", "trading_authorization"):
            self.assertIs(report[key], False, key)

    def test_empty_ledger_is_scoped_and_exports_no_claims(self):
        self.init()
        self.no_authority(ledger.inspect(self.args))
        self.assertEqual(self.export()["accepted_events"], [])
        self.assertEqual(self.args.output.stat().st_mode & 0o777, 0o600)
        with self.assertRaises(ValueError):
            ledger.initialize(self.args)

    def test_wire_retention_is_receiver_side_and_exact_retry_is_idempotent(self):
        self.init()
        key, raw = self.send_one()
        calls = self.delivery.engine_calls(), len(self.delivery.receiver.calls)
        with patch.object(ledger.sender, "selected", side_effect=AssertionError("sender access")):
            first = self.append(key, raw)
            second = self.append(key, raw)
            self.assertTrue(first["appended"])
            self.assertFalse(second["appended"])
            self.assertEqual(first["receiver_ledger_head_sha256"], second["receiver_ledger_head_sha256"])
            self.assertEqual(second["retained_claim_count"], 1)
        with history.database(self.args.ledger, write=False) as db:
            self.assertEqual(db.execute("SELECT body FROM receiver_claims").fetchone(), (raw,))
        self.assertEqual(self.export()["accepted_events"], [{
            "sequence": 2, "idempotency_key": key, "body_sha256": history.sha(raw)}])
        self.assertEqual(calls, (self.delivery.engine_calls(), len(self.delivery.receiver.calls)))
        self.no_authority(second)

    def test_sparse_and_out_of_order_receiver_claims_export_in_sweep_order(self):
        self.init()
        self.send_one()
        self.delivery.fixture.b.status = 503
        self.delivery.record()
        self.delivery.run_delivery()
        self.delivery.fixture.b.status = 200
        self.delivery.record()
        self.delivery.run_delivery()
        self.sync()
        rows = self.received()
        self.assertEqual(len(rows), 3)
        self.append(*rows[2])
        self.append(*rows[0])
        before = self.args.ledger.read_bytes()
        value = self.export()
        self.assertEqual([row["sequence"] for row in value["accepted_events"]], [2, 4])
        self.assertEqual(before, self.args.ledger.read_bytes())
        self.args.output.unlink()
        self.append(*rows[1])
        self.assertEqual([row["sequence"] for row in self.export()["accepted_events"]], [2, 3, 4])

    def test_exact_bytes_from_uncertain_response_can_be_signed_and_reviewed(self):
        self.init()
        self.delivery.receiver.fail = True
        key, raw = self.send_one()
        self.append(key, raw)
        value = self.export()
        sender = self.f.select()
        self.assertEqual(sender["recorded_events"][0]["recorded_state"], "pending")
        self.f.sign(value)
        self.assertEqual(self.f.args.receiver_inventory.read_bytes(), self.args.output.read_bytes())
        self.args.ledger.unlink()
        result = self.f.verify()
        self.assertEqual(result["recorded_pending_with_receiver_claim"], 1)
        self.assertTrue(result["receiver_signature_verified"])
        self.f.no_authority(result)

    def test_wrong_body_and_key_refuse_before_ledger_mutation(self):
        self.init()
        key, raw = self.send_one()
        before = self.args.ledger.read_bytes()
        for replacement in (raw + b" ", b'{"schema_version":1,"schema_version":1}\n',
                            self.changed(raw, trading_authorization=True),
                            self.changed(raw, continuous_coverage=0),
                            self.changed(raw, observed_changes=[]),
                            self.changed(raw, schema_version=True),
                            self.changed(raw, sweep_sequence=True),
                            self.changed(raw, fleet_config_sha256="f"*64),
                            self.changed(raw, previous_sweep_sha256=history.GENESIS),
                            self.changed(raw, started_ns=0)):
            with self.subTest(raw=replacement[:80]):
                with self.assertRaises((ValueError, TypeError)):
                    self.append(self.event_key(replacement), replacement)
                self.assertEqual(self.args.ledger.read_bytes(), before)
        with self.assertRaisesRegex(ValueError, "key differs"):
            self.append("0"*64, raw)
        self.payload(key, raw)
        self.args.body_sha256 = "f"*64
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            ledger.record(self.args)
        self.assertEqual(self.args.ledger.read_bytes(), before)

    def test_invalid_change_axis_state_identity_and_order_refused(self):
        self.init()
        key, raw = self.send_one()
        change = json.loads(raw)["observed_changes"][0]
        for rows in (
            [change | {"axis": "other"}],
            [change | {"current": "other"}],
            [change | {"current": change["previous"]}],
            [change | {"previous": None}],
            [change | {"secret": "forbidden"}],
            [change, change],
            [change | {"session_id": "z"}, change | {"session_id": "a"}],
            [change | {"session_id": " " }],
            [change | {"session_id": "bad\nvalue"}],
            [change] * (2 * ledger.fleet.MAX_SESSIONS + 1),
        ):
            with self.subTest(rows=rows[:2]):
                bad = self.changed(raw, observed_changes=rows)
                with self.assertRaises((ValueError, ledger.relay.Refused)):
                    self.append(self.event_key(bad), bad)

    def test_conflicting_same_sequence_with_valid_key_refuses(self):
        self.init()
        key, raw = self.send_one()
        self.append(key, raw)
        other = self.changed(raw, sweep_sha256="a"*64)
        before = self.args.ledger.read_bytes()
        with self.assertRaisesRegex(ValueError, "conflicting acceptance"):
            self.append(self.event_key(other), other)
        self.assertEqual(self.args.ledger.read_bytes(), before)

    def test_head_pin_fences_old_writers_and_rewritten_or_truncated_inventory(self):
        self.init()
        old = self.args.receiver_head_sha256
        self.append(*self.send_one())
        good = self.args.receiver_head_sha256
        bad = copy.copy(self.args)
        bad.receiver_head_sha256 = old
        with self.assertRaisesRegex(ValueError, "receiver head differs"):
            ledger.inspect(bad)
        with self.assertRaisesRegex(ValueError, "receiver head differs"):
            ledger.record(bad)
        self.mutate("DELETE FROM receiver_claims")
        self.args.receiver_head_sha256 = good
        with self.assertRaisesRegex(ValueError, "receiver head differs"):
            ledger.inspect(self.args)
        with self.assertRaisesRegex(ValueError, "receiver head differs"):
            ledger.export(self.args)
        self.assertFalse(self.args.output.exists())

    def test_chain_tampering_and_scope_relabeling_refused(self):
        self.init()
        self.append(*self.send_one())
        self.mutate("UPDATE receiver_claims SET digest=?", ("f"*64,))
        with self.assertRaisesRegex(ValueError, "chain differs"):
            ledger.inspect(self.args)
        self.assertFalse(self.args.output.exists())
        for key in ("config_sha256", "delivery_config_sha256", "baseline_head_sha256"):
            bad = copy.copy(self.args)
            setattr(bad, key, "f"*64)
            with self.assertRaisesRegex(ValueError, "scope differs"):
                ledger.inspect(bad)

    def test_claim_not_in_selected_history_refuses_export_even_when_valid_key(self):
        self.init()
        key, raw = self.send_one()
        fake = self.changed(raw, sweep_sha256="a"*64)
        self.append(self.event_key(fake), fake)
        with self.assertRaisesRegex(ValueError, "outside or differs"):
            ledger.export(self.args)
        self.assertFalse(self.args.output.exists())

    def test_selected_baseline_and_history_head_must_match_export(self):
        self.init()
        self.append(*self.send_one())
        wrong = copy.copy(self.args)
        wrong.head_sha256 = "f"*64
        with self.assertRaises(ValueError):
            ledger.export(wrong)
        self.assertFalse(self.args.output.exists())
        self.delivery.value["baseline_head_sha256"] = self.delivery.args.head_sha256
        self.delivery.select()
        wrong = copy.copy(self.args)
        wrong.delivery_config_sha256 = self.delivery.args.delivery_config_sha256
        with self.assertRaisesRegex(ValueError, "history scope differs"):
            ledger.export(wrong)
        self.assertFalse(self.args.output.exists())

    def test_receipt_file_alias_and_public_ledger_refuse(self):
        self.init()
        key, raw = self.send_one()
        self.payload(key, raw)
        alias = self.delivery.root / "alias"
        for hard in (False, True):
            if hard:
                os.link(self.args.body, alias)
            else:
                alias.symlink_to(self.args.body)
            bad = copy.copy(self.args)
            bad.body = alias
            with self.assertRaises((ValueError, OSError)):
                ledger.record(bad)
            alias.unlink()
        self.args.ledger.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "unsafe history file"):
            ledger.record(self.args)

    def test_schema_modification_refuses_instead_of_using_trigger_or_extra_table(self):
        self.init()
        self.append(*self.send_one())
        self.mutate("CREATE TABLE extra (value TEXT)")
        with self.assertRaisesRegex(ValueError, "schema"):
            ledger.inspect(self.args)
        self.mutate("DROP TABLE extra")
        self.mutate("CREATE TRIGGER extra AFTER INSERT ON receiver_claims BEGIN SELECT 1; END")
        with self.assertRaisesRegex(ValueError, "schema"):
            ledger.inspect(self.args)

    def test_output_never_overwrites_and_ledger_readback_is_read_only(self):
        self.init()
        self.append(*self.send_one())
        self.args.output.write_bytes(b"retained")
        before = self.args.ledger.read_bytes()
        with self.assertRaises(FileExistsError):
            ledger.export(self.args)
        self.assertEqual(self.args.output.read_bytes(), b"retained")
        self.assertEqual(self.args.ledger.read_bytes(), before)

    def test_cli_initialize_record_inspect_export_refusal_and_no_sensitive_output(self):
        def invoke(action, **values):
            fields = ("ledger", "config_sha256", "delivery_config_sha256", "baseline_head_sha256")
            if action != "initialize":
                fields += ("receiver_head_sha256",)
            if action == "record":
                fields += ("body", "body_sha256", "idempotency_key")
            if action == "export":
                fields += ("config", "delivery_config", "history", "output", "head_sha256")
            args = vars(self.args) | values
            command = [sys.executable, "-B", str(ROOT / "retain_fleet_receiver.py"), action]
            for name in fields:
                command += ["--" + name.replace("_", "-"), str(args[name])]
            return subprocess.run(command, capture_output=True, timeout=10)
        first = invoke("initialize")
        self.assertEqual(first.returncode, 0, first.stderr)
        self.payload(*self.send_one())
        recorded = invoke("record")
        self.assertEqual(recorded.returncode, 0, recorded.stderr)
        self.args.receiver_head_sha256 = json.loads(recorded.stdout)["receiver_ledger_head_sha256"]
        self.assertEqual(invoke("inspect").returncode, 0)
        exported = invoke("export")
        self.assertEqual(exported.returncode, 0, exported.stderr)
        self.assertEqual(json.loads(exported.stdout)["retained_claim_count"], 1)
        self.no_authority(json.loads(exported.stdout))
        for secret in (str(self.delivery.root), self.delivery.value["webhook"],
                       self.delivery.fixture.a.token, "observed_changes"):
            self.assertNotIn(secret.encode(), recorded.stdout + exported.stdout)
        old = self.args.output.read_bytes()
        refused = invoke("export", receiver_head_sha256="f"*64)
        self.assertEqual(refused.returncode, 1)
        self.assertEqual(refused.stdout, b"")
        self.assertEqual(old, self.args.output.read_bytes())


if __name__ == "__main__":
    unittest.main()
