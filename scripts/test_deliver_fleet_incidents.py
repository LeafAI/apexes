"""Real fleet observation history, durable delivery and local HTTPS qualification."""
import argparse
import copy
import json
import os
from pathlib import Path
import sqlite3
import ssl
import subprocess
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

import canary_audit as audit
import deliver_fleet_incidents as delivery
import record_fleet_incidents as history
import relay_session_alerts as relay
import test_record_fleet_incidents as fixtures

TOKEN = "disposable-fleet-notification-token-0123456789"
ROOT = Path(__file__).resolve().parent


class Receiver:
    def __init__(self):
        self.calls = []
        self.fail = False
        self.before_send = None

    def send(self, url, key, payload):
        if self.before_send:
            self.before_send()
        self.calls.append((url, key, payload))
        if self.fail:
            raise relay.Refused("uncertain acceptance")


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.HistoryTests("test_real_sweeps_persist_independent_health_and_snapshot_transitions")
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.fixture = fixture
        self.root = fixture.root.resolve(strict=True)
        self.first = fixture.record()
        self.args = argparse.Namespace(**vars(fixture.args),
            delivery_config=self.root / "delivery.json", delivery_config_sha256=None,
            state_dir=self.root / "delivery-state", confirm=delivery.CONFIRM)
        self.args.head_sha256 = self.first["sha256"]
        self.value = {"schema_version": 1, "fleet_config_sha256": self.args.config_sha256,
                      "baseline_head_sha256": self.first["sha256"],
                      "webhook": "https://notifications.example.invalid/fleet"}
        self.select()
        self.receiver = Receiver()

    def select(self):
        raw = audit.canonical(self.value)
        self.args.delivery_config.write_bytes(raw)
        self.args.delivery_config_sha256 = history.sha(raw)

    def record(self):
        result = self.fixture.record()
        self.args.head_sha256 = result["sha256"]
        return result

    def halt(self):
        self.fixture.a.changes.update(halted=True, blocks_submissions=True, health_phase="Halted")
        return self.record()

    def run_delivery(self, receiver=None):
        return delivery.deliver(self.args, transport=self.receiver if receiver is None else receiver)

    def preview(self):
        args = copy.copy(self.args)
        args.confirm = args.state_dir = None
        return delivery.preview(args)

    def outbox(self):
        return self.args.state_dir / "outbox.sqlite3"

    def mutate(self, sql, parameters=()):
        with history.database(self.outbox(), write=True) as db:
            db.execute(sql, parameters)

    def engine_calls(self):
        return len(self.fixture.a.calls), len(self.fixture.b.calls)

    def assert_no_authority(self, report):
        for key in ("continuous_coverage", "recovery_attested",
                    "downstream_notification_attested", "acknowledgement_authorized",
                    "trading_authorization"):
            self.assertIs(report[key], False, key)

    def test_preview_without_state_or_network_after_selected_baseline(self):
        self.halt()
        before = self.engine_calls()
        report = self.preview()
        self.assertEqual(report["selected_sweep_count"], 1)
        self.assertEqual(report["selected_event_count"], 1)
        self.assertEqual(report["selected_events"][0]["sequence"], 2)
        self.assertFalse(report["delivery_attempted"])
        self.assert_no_authority(report)
        self.assertFalse(self.args.state_dir.exists())
        self.assertEqual(self.engine_calls(), before)

    def test_empty_suffix_binds_baseline_and_does_not_send(self):
        result = self.run_delivery()
        self.assertFalse(result["delivery_attempted"])
        self.assertEqual(result["accepted"], 0)
        self.assertEqual(self.receiver.calls, [])
        self.assertEqual(self.outbox().stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.args.state_dir.stat().st_mode & 0o777, 0o700)

    def test_commit_before_send_and_never_repeat_accepted_transition(self):
        next_row = self.halt()
        before = self.engine_calls()
        preview = self.preview()
        def inspect_pending():
            with history.database(self.outbox(), write=False) as db:
                row = db.execute("SELECT state FROM deliveries WHERE sequence=2").fetchone()
                self.assertEqual(row, ("pending",))
        self.receiver.before_send = inspect_pending
        result = self.run_delivery()
        self.assertEqual(result["accepted_this_run"], 1)
        self.assertEqual(result["pending"], 0)
        self.assert_no_authority(result)
        url, key, raw = self.receiver.calls[0]
        self.assertEqual(url, self.value["webhook"])
        self.assertEqual(key, preview["selected_events"][0]["idempotency_key"])
        self.assertEqual(history.sha(raw.encode()), preview["selected_events"][0]["body_sha256"])
        event = json.loads(raw)
        self.assertEqual(event["observed_changes"], next_row["body"]["changes"])
        self.assertEqual(event["sweep_sha256"], next_row["sha256"])
        self.assert_no_authority({**event, "downstream_notification_attested": False})
        self.assertEqual(self.run_delivery()["accepted_this_run"], 0)
        self.assertEqual(len(self.receiver.calls), 1)
        self.assertEqual(self.engine_calls(), before)
        for value in (self.fixture.a.token, self.fixture.b.token, "100.25", "account_pnl",
                      "strategy_pnl", "webhook", str(self.root)):
            self.assertNotIn(value, raw)

    def test_uncertain_acceptance_retries_same_exact_body_and_key_after_extension(self):
        self.halt()
        self.receiver.fail = True
        first = self.run_delivery()
        self.assertFalse(first["delivery_ok"])
        self.assertEqual(first["pending"], 1)
        self.fixture.a.status = 503
        self.record()
        self.receiver.fail = False
        second = self.run_delivery()
        self.assertEqual(second["accepted_this_run"], 2)
        self.assertEqual(self.receiver.calls[0], self.receiver.calls[1])
        self.assertEqual(second["pending"], 0)
        unavailable = json.loads(self.receiver.calls[-1][2])
        self.assertEqual(unavailable["observed_changes"][0]["current"], "unavailable")
        self.assertFalse(unavailable["recovery_attested"])

    def test_no_change_suffix_pinned_and_rollback_refuses(self):
        entry = self.halt()
        self.record()  # unchanged state, but selected head is advanced
        self.run_delivery()
        self.assertEqual(len(self.receiver.calls), 1)
        with history.database(self.args.history, write=True) as db:
            db.execute("DELETE FROM sweeps WHERE seq>2")
        self.args.head_sha256 = entry["sha256"]
        with self.assertRaisesRegex(ValueError, "retained history prefix"):
            self.run_delivery()
        self.assertEqual(len(self.receiver.calls), 1)

    def test_outbox_tampering_or_loss_refuses_before_send(self):
        self.halt()
        self.receiver.fail = True
        self.run_delivery()
        self.receiver.calls.clear()
        with history.database(self.outbox(), write=False) as db:
            exact = db.execute("SELECT body FROM deliveries").fetchone()[0]
        self.mutate("UPDATE deliveries SET body=?", (exact + b" ",))
        with self.assertRaisesRegex(ValueError, "retained delivery changed"):
            self.run_delivery()
        self.assertEqual(self.receiver.calls, [])
        self.mutate("UPDATE deliveries SET body=?", (exact,))
        self.mutate("DELETE FROM deliveries")
        with self.assertRaisesRegex(ValueError, "inventory"):
            self.run_delivery()
        self.assertEqual(self.receiver.calls, [])

    def test_accepted_after_pending_refuses(self):
        self.halt()
        self.fixture.a.status = 503
        self.record()
        self.receiver.fail = True
        self.run_delivery()
        self.receiver.calls.clear()
        self.mutate("UPDATE deliveries SET state='accepted' WHERE sequence=3")
        with self.assertRaisesRegex(ValueError, "noncausal"):
            self.run_delivery()
        self.assertEqual(self.receiver.calls, [])

    def test_wrong_head_baseline_config_and_confirmation_refuse_before_state(self):
        self.halt()
        good = copy.copy(self.args)
        for attr, wrong in (("head_sha256", "f"*64), ("delivery_config_sha256", "f"*64),
                            ("config_sha256", "f"*64), ("confirm", "observe")):
            with self.subTest(attr=attr):
                self.args = copy.copy(good)
                setattr(self.args, attr, wrong)
                with self.assertRaises((ValueError, relay.Refused)):
                    self.run_delivery()
                self.assertFalse(self.args.state_dir.exists())
        self.args = good
        self.value["baseline_head_sha256"] = "e"*64
        self.select()
        with self.assertRaisesRegex(ValueError, "baseline"):
            self.run_delivery()
        self.assertEqual(self.receiver.calls, [])
        self.assertFalse(self.args.state_dir.exists())

    def test_webhook_change_cannot_adopt_existing_outbox(self):
        self.halt()
        self.run_delivery()
        self.receiver.calls.clear()
        self.value["webhook"] = "https://other.example.invalid/fleet"
        self.select()
        with self.assertRaisesRegex(ValueError, "delivery scope"):
            self.run_delivery()
        self.assertEqual(self.receiver.calls, [])

    def test_cleartext_recipient_and_missing_credential_refuse(self):
        self.halt()
        with self.assertRaises(relay.Refused):
            delivery.deliver(self.args, environ={})
        self.value["webhook"] = "http://localhost:1234/fleet"
        self.select()
        with self.assertRaises(relay.Refused):
            self.run_delivery()
        self.assertFalse(self.args.state_dir.exists())

    def test_bounded_batch_persists_all_events_and_order(self):
        for i in range(10):
            self.fixture.a.status = 503 if i % 2 == 0 else 200
            self.record()
        with patch.object(delivery, "MAX_DELIVERIES", 3):
            self.assertEqual(self.run_delivery()["pending"], 7)
            self.assertEqual(self.run_delivery()["pending"], 4)
        result = self.run_delivery()
        self.assertEqual(result["pending"], 0)
        self.assertEqual(result["accepted"], 10)
        self.assertEqual([json.loads(raw)["sweep_sequence"] for _,_,raw in self.receiver.calls],
                         list(range(2,12)))

    def test_parallel_invocation_refuses_without_second_post(self):
        self.halt()
        with delivery.lock_state(self.args.state_dir):
            with self.assertRaisesRegex(relay.Refused, "holds the lock"):
                self.run_delivery()
        self.assertEqual(self.receiver.calls, [])

    def test_actual_https_cli_requires_trusted_recipient_and_retries_exact_bytes(self):
        self.halt()
        calls = []
        status = [307]
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def do_POST(self):
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                calls.append((self.path, self.headers["Authorization"], self.headers["Idempotency-Key"], raw))
                self.send_response(status[0])
                if status[0] == 307:
                    self.send_header("Location", "/unexpected")
                self.end_headers()
        cert, key = self.root/"cert.pem", self.root/"key.pem"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                        "-days", "1", "-subj", "/CN=localhost", "-addext",
                        "subjectAltName=DNS:localhost", "-keyout", str(key), "-out", str(cert)],
                       check=True, capture_output=True, timeout=10)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert,key)
        with ThreadingHTTPServer(("127.0.0.1",0), Handler) as server:
            server.socket = context.wrap_socket(server.socket,server_side=True)
            thread = threading.Thread(target=server.serve_forever,kwargs={"poll_interval":.01})
            thread.start()
            try:
                self.value["webhook"] = f"https://localhost:{server.server_port}/fleet"
                self.select()
                command = [sys.executable, "-B", str(ROOT/"deliver_fleet_incidents.py"), "deliver"]
                for name, value in vars(self.args).items():
                    command.extend(("--"+name.replace("_","-"),str(value)))
                env = {"HOME":str(self.root), "PATH":os.defpath, "LC_ALL":"C",
                       delivery.TOKEN_ENV:TOKEN, "HTTPS_PROXY":"http://invalid.invalid:1234",
                       "APEXES_ALERT_SOURCE_TOKEN":"not-a-source-credential"}
                def invoke(trusted):
                    selected = {**env, **({"SSL_CERT_FILE":str(cert)} if trusted else {})}
                    proc = subprocess.run(command, env=selected, capture_output=True,
                                          timeout=15, check=False)
                    self.assertNotIn(TOKEN.encode(), proc.stdout+proc.stderr)
                    self.assertNotIn(b"not-a-source-credential", proc.stdout+proc.stderr)
                    return proc
                self.assertEqual(invoke(False).returncode, 2)
                self.assertEqual(calls, [])
                self.assertEqual(invoke(True).returncode, 2)
                self.assertEqual(len(calls), 1)
                self.assertEqual(calls[0][0:2], ("/fleet","Bearer "+TOKEN))
                status[0] = 204
                result = invoke(True)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(json.loads(result.stdout)["accepted_this_run"],1)
                self.assertEqual(calls[0],calls[1])
                self.assertEqual(invoke(True).returncode,0)
                self.assertEqual(len(calls),2)
            finally:
                server.shutdown()
                thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
