"""Independent receiver signing and selected sender reconciliation regressions."""
import copy
import hashlib
import json
import os
import ssl
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import subprocess
import sys
import threading
import unittest
from unittest.mock import patch

import canary_audit as audit
import deliver_fleet_incidents as delivery
import review_fleet_receiver as receiver
import test_review_fleet_delivery as fixtures

ROOT = Path(__file__).resolve().parent


class ReceiverReviewTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.ReviewTests("test_exact_accepted_and_pending_are_distinct_without_network")
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.fixture = fixture
        self.f = fixture.f
        self.args = fixture.args
        self.args.sender_inventory = self.args.receipt
        self.args.receiver_inventory = self.f.root / "receiver-inventory.json"
        self.args.public_key = self.f.root / "receiver.pem"
        self.args.signature = self.f.root / "receiver.sig"
        self.args.output = self.f.root / "receiver-review.json"
        self.private = self.f.root / "receiver-private.pem"
        self.message = self.f.root / "receiver-message.bin"
        self.openssl("genpkey", "-algorithm", "ED25519", "-out", self.private)
        self.openssl("pkey", "-in", self.private, "-pubout", "-out", self.args.public_key)
        der = self.openssl("pkey", "-pubin", "-in", self.args.public_key, "-outform", "DER")
        self.args.receiver_key_sha256 = hashlib.sha256(der).hexdigest()

    def openssl(self, *args):
        return subprocess.run(["openssl", *map(str, args)], check=True,
                              capture_output=True, timeout=10).stdout

    def select(self):
        sender = self.fixture.export()
        self.args.sender_inventory_sha256 = self.args.receipt_sha256
        return sender

    def statement(self, accepted=None):
        sender = self.select()
        events = self.f.preview()["selected_events"]
        if accepted is None:
            accepted = [row["sequence"] for row in events]
        return {
            "schema_version": 1, "kind": receiver.KIND,
            **{key: sender[key] for key in (*receiver.PINS, "selected_sequence")},
            "accepted_events": [row for row in events if row["sequence"] in accepted],
        }

    def sign_raw(self, raw):
        self.args.receiver_inventory.write_bytes(raw)
        self.args.receiver_inventory_sha256 = hashlib.sha256(raw).hexdigest()
        self.message.write_bytes(receiver.DOMAIN + raw)
        self.openssl("pkeyutl", "-sign", "-inkey", self.private, "-rawin",
                     "-in", self.message, "-out", self.args.signature)

    def sign(self, value):
        self.sign_raw(audit.canonical(value))

    def verify(self, value=None):
        if value is not None:
            self.sign(value)
        return receiver.verify(self.args)

    def no_authority(self, result):
        for name in (
            "receiver_inventory_completeness_attested",
            "receiver_claims_currently_true_attested",
            "simultaneous_capture_attested", "latest_outbox_attested",
            "downstream_notification_attested", "external_custody_attested",
            "continuous_coverage", "recovery_attested", "acknowledgement_authorized",
            "delivery_retry_authorized", "trading_authorization",
        ):
            self.assertIs(result[name], False, name)

    def two_events(self):
        self.f.halt()
        self.f.run_delivery()
        self.f.fixture.a.status = 503
        self.f.record()
        self.f.receiver.fail = True
        self.f.run_delivery()

    def run_cli(self, command, output=None, **changes):
        args = vars(self.args).copy()
        args.update(changes)
        args["output"] = output or self.args.output
        fields = ["receiver_inventory", "receiver_inventory_sha256", "output"]
        if command == "verify":
            fields += ["config", "config_sha256", "history", "head_sha256",
                       "delivery_config", "delivery_config_sha256", "sender_inventory",
                       "sender_inventory_sha256", "public_key", "receiver_key_sha256", "signature"]
        argv = [sys.executable, "-B", str(ROOT / "review_fleet_receiver.py"), command]
        for field in fields:
            argv += ["--" + field.replace("_", "-"), str(args[field])]
        return subprocess.run(argv, capture_output=True, timeout=15)

    def test_signed_matching_claim_binds_exact_selected_event(self):
        self.f.halt()
        self.f.run_delivery()
        value = self.statement()
        result = self.verify(value)
        self.assertTrue(result["receiver_signature_verified"])
        self.assertTrue(result["selected_history_verified"])
        self.assertTrue(result["sender_inventory_verified"])
        self.assertEqual(result["receiver_inventory_sha256"], self.args.receiver_inventory_sha256)
        self.assertEqual(result["receiver_key_sha256"], self.args.receiver_key_sha256)
        self.assertEqual(result["receiver_signature_sha256"],
                         hashlib.sha256(self.args.signature.read_bytes()).hexdigest())
        self.assertEqual(result["sender_inventory_sha256"], self.args.sender_inventory_sha256)
        self.assertEqual(result["recorded_accepted_with_receiver_claim"], 1)
        self.assertTrue(result["all_selected_events_recorded_and_receiver_claimed"])
        self.assertEqual(result["sender_receiver_disagreement_count"], 0)
        self.assertEqual(result["events"][0], value["accepted_events"][0] | {
            "sender_recorded_state": "accepted", "receiver_acceptance_claim_present": True})
        self.no_authority(result)

    def test_uncertain_sender_delivery_can_have_receiver_claim_without_state_change(self):
        self.two_events()
        value = self.statement()
        before = self.args.outbox.read_bytes()
        calls = self.f.engine_calls(), len(self.f.receiver.calls)
        result = self.verify(value)
        self.assertEqual(result["recorded_accepted_with_receiver_claim"], 1)
        self.assertEqual(result["recorded_pending_with_receiver_claim"], 1)
        self.assertEqual(result["sender_receiver_disagreement_count"], 1)
        self.assertTrue(result["all_selected_events_have_receiver_claim"])
        self.assertFalse(result["all_selected_events_recorded_and_receiver_claimed"])
        self.assertEqual(self.args.outbox.read_bytes(), before)
        self.assertEqual(calls, (self.f.engine_calls(), len(self.f.receiver.calls)))
        self.no_authority(result)

    def test_missing_receiver_claim_is_not_negative_acknowledgement(self):
        self.two_events()
        result = self.verify(self.statement(accepted=[]))
        self.assertEqual(result["recorded_accepted_without_receiver_claim"], 1)
        self.assertEqual(result["recorded_pending_without_receiver_claim"], 1)
        self.assertEqual(result["sender_receiver_disagreement_count"], 1)
        self.assertEqual(result["receiver_claim_count"], 0)
        self.no_authority(result)

    def test_receiver_can_claim_event_missing_from_older_sender_snapshot(self):
        self.f.halt()
        self.f.receiver.fail = True
        self.f.run_delivery()
        self.f.record()
        self.f.fixture.a.status = 503
        self.f.record()
        result = self.verify(self.statement(accepted=[4]))
        self.assertEqual(result["recorded_pending_without_receiver_claim"], 1)
        self.assertEqual(result["not_yet_enqueued_with_receiver_claim"], 1)
        self.assertEqual(result["sender_receiver_disagreement_count"], 1)
        self.assertFalse(result["exact_selected_head_covered_by_sender"])
        self.no_authority(result)

    def test_sparse_claims_are_not_filled_in_or_reordered(self):
        self.two_events()
        result = self.verify(self.statement(accepted=[3]))
        self.assertEqual([row["receiver_acceptance_claim_present"] for row in result["events"]],
                         [False, True])
        self.assertEqual(result["sender_receiver_disagreement_count"], 2)

    def test_empty_suffix_does_not_imply_affirmative_receiver_evidence(self):
        self.f.run_delivery()
        result = self.verify(self.statement())
        self.assertEqual(result["selected_event_count"], 0)
        self.assertEqual(result["receiver_claim_count"], 0)
        self.assertFalse(result["all_selected_events_have_receiver_claim"])
        self.assertFalse(result["all_selected_events_recorded_and_receiver_claimed"])
        self.no_authority(result)

    def test_no_change_suffix_still_binds_selected_history_head(self):
        self.f.halt()
        self.f.run_delivery()
        self.f.record()
        result = self.verify(self.statement())
        self.assertTrue(result["all_selected_events_have_receiver_claim"])
        self.assertFalse(result["exact_selected_head_covered_by_sender"])
        self.assertFalse(result["all_selected_events_recorded_and_receiver_claimed"])
        self.f.run_delivery()
        self.assertTrue(self.verify(self.statement())["all_selected_events_recorded_and_receiver_claimed"])

    def test_every_receiver_scope_pin_and_sequence_must_match(self):
        self.f.halt()
        self.f.run_delivery()
        value = self.statement()
        for name in (*receiver.PINS, "selected_sequence"):
            with self.subTest(name=name):
                bad = copy.deepcopy(value)
                bad[name] = "0" * 64 if name != "selected_sequence" else value[name] + 1
                with self.assertRaisesRegex(ValueError, "receiver selection differs"):
                    self.verify(bad)

    def test_receiver_cannot_claim_non_event_sweep_or_invent_body(self):
        self.f.halt()
        self.f.run_delivery()
        self.f.record()
        value = self.statement()
        for key, replacement in (("sequence", 1), ("sequence", 3),
                                 ("body_sha256", "f" * 64), ("idempotency_key", "f" * 64)):
            with self.subTest(key=key, replacement=replacement):
                bad = copy.deepcopy(value)
                bad["accepted_events"][0][key] = replacement
                with self.assertRaises(ValueError):
                    self.verify(bad)

    def test_duplicate_sequence_key_or_unsorted_inventory_refuses_even_signed(self):
        self.two_events()
        value = self.statement()
        for rows in (
            [value["accepted_events"][0]] * 2,
            list(reversed(value["accepted_events"])),
            [value["accepted_events"][0], value["accepted_events"][1] |
             {"idempotency_key": value["accepted_events"][0]["idempotency_key"]}],
        ):
            with self.subTest(rows=rows):
                with self.assertRaises(ValueError):
                    self.verify(value | {"accepted_events": rows})

    def test_strict_receiver_shape_no_secrets_or_implicit_types(self):
        self.f.halt()
        self.f.run_delivery()
        value = self.statement()
        for key, invalid in (("schema_version", True), ("schema_version", 2),
                             ("kind", "other"), ("selected_sequence", True),
                             ("selected_sequence", 0), ("accepted_events", {}),
                             ("fleet_config_sha256", "F" * 64)):
            with self.subTest(key=key):
                with self.assertRaises(ValueError):
                    self.verify(value | {key: invalid})
        for row in (value["accepted_events"][0] | {"credential": "private"},
                    value["accepted_events"][0] | {"sequence": True},
                    value["accepted_events"][0] | {"body_sha256": "short"}):
            with self.subTest(row=row):
                with self.assertRaises(ValueError):
                    self.verify(value | {"accepted_events": [row]})

    def test_noncanonical_duplicate_and_float_json_refused(self):
        self.f.run_delivery()
        value = self.statement()
        raw = audit.canonical(value)
        for invalid in (json.dumps(value, indent=2).encode(),
                        raw.replace(b'"schema_version":1', b'"schema_version":1.0'),
                        raw.replace(b'"schema_version":1', b'"schema_version":1,"schema_version":1')):
            self.sign_raw(invalid)
            with self.assertRaises(ValueError):
                self.verify()

    def test_receiver_pin_key_and_signature_required_before_replay(self):
        self.f.halt()
        self.f.run_delivery()
        self.sign(self.statement())
        for name in ("receiver_inventory_sha256", "receiver_key_sha256",
                     "sender_inventory_sha256", "config_sha256",
                     "delivery_config_sha256"):
            with self.subTest(name=name):
                bad = copy.copy(self.args)
                setattr(bad, name, "0" * 64)
                with patch.object(receiver.local, "selected") as selected:
                    with self.assertRaises(ValueError):
                        receiver.verify(bad)
                    selected.assert_not_called()
        self.args.signature.write_bytes(b"\x00" * 64)
        with patch.object(receiver.local, "selected") as selected:
            with self.assertRaisesRegex(ValueError, "signature verification failed"):
                self.verify()
            selected.assert_not_called()

    def test_valid_receiver_signature_does_not_admit_changed_sender_inventory(self):
        self.f.halt()
        self.f.run_delivery()
        self.sign(self.statement())
        sender = audit.parse(self.args.sender_inventory.read_bytes(), receiver.local.MAX_RECEIPT)
        sender["recorded_events"][0]["body_sha256"] = "f" * 64
        raw = audit.canonical(sender)
        self.args.sender_inventory.write_bytes(raw)
        self.args.sender_inventory_sha256 = hashlib.sha256(raw).hexdigest()
        with self.assertRaisesRegex(ValueError, "receipt event evidence differs"):
            self.verify()

    def test_selected_history_head_and_sender_selection_remain_mandatory(self):
        self.f.halt()
        self.f.run_delivery()
        self.sign(self.statement())
        self.f.record()
        with self.assertRaisesRegex(ValueError, "selected history head differs"):
            self.verify()

    def test_independent_review_without_outbox_signing_key_or_credentials(self):
        self.f.halt()
        self.f.run_delivery()
        self.sign(self.statement())
        self.args.outbox.unlink()
        self.private.unlink()
        with patch.dict(os.environ, {}, clear=True):
            result = self.verify()
        self.assertTrue(result["receiver_signature_verified"])
        self.assertFalse(self.args.outbox.exists())
        self.assertFalse(self.private.exists())
        raw = audit.canonical(result).decode()
        for secret in (self.f.value["webhook"], self.f.fixture.a.token, self.f.fixture.b.token,
                       "100.25", "account_pnl", "strategy_pnl", str(self.f.root)):
            self.assertNotIn(secret, raw)

    def test_file_symlink_hardlink_and_changed_input_refused(self):
        self.f.halt()
        self.f.run_delivery()
        self.sign(self.statement())
        for field in ("receiver_inventory", "sender_inventory", "public_key", "signature"):
            with self.subTest(field=field):
                source = getattr(self.args, field)
                alias = self.f.root / "alias"
                bad = copy.copy(self.args)
                setattr(bad, field, alias)
                alias.symlink_to(source)
                with self.assertRaises((OSError, ValueError)):
                    receiver.verify(bad)
                alias.unlink()
                os.link(source, alias)
                with self.assertRaises((OSError, ValueError)):
                    receiver.verify(bad)
                alias.unlink()
        original = receiver.local.selected
        def mutate(args):
            result = original(args)
            self.args.receiver_inventory.write_bytes(b"changed")
            return result
        with patch.object(receiver.local, "selected", side_effect=mutate):
            with self.assertRaisesRegex(ValueError, "identity changed"):
                self.verify()

    def test_real_https_receiver_retains_wire_claim_before_uncertain_response(self):
        # The receiver inventory is built from actually received HTTP bytes,
        # not copied from the sender preview. A 503 after receiver retention
        # leaves the sender pending; a retry must use identical key/body.
        import retain_fleet_receiver as ledger
        import review_fleet_receiver_checkpoint as checkpoint
        receiver_args = copy.copy(self.args)
        receiver_args.ledger = self.f.root / "actual-receiver.sqlite"
        receiver_args.body = self.f.root / "actual-wire-body.json"
        receiver_args.output = self.f.root / "actual-receiver-export.json"
        receiver_args.baseline_head_sha256 = self.f.value["baseline_head_sha256"]
        retained = []
        attempts = []
        status = [503]
        token = "synthetic-receiver-token-0123456789012345"

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                if self.headers.get("Authorization") != "Bearer " + token:
                    self.send_response(403)
                    self.end_headers()
                    return
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                key = self.headers["Idempotency-Key"]
                receiver_args.body.write_bytes(raw)
                receiver_args.body_sha256 = hashlib.sha256(raw).hexdigest()
                receiver_args.idempotency_key = key
                receipt = ledger.record(receiver_args)
                receiver_args.receiver_head_sha256 = receipt["receiver_ledger_head_sha256"]
                retained.append(receipt["appended"])
                attempts.append((key, raw))
                self.send_response(status[0])
                self.end_headers()

        cert = self.f.root / "tls-cert.pem"
        key = self.f.root / "tls-key.pem"
        self.openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes",
                     "-days", "1", "-subj", "/CN=localhost",
                     "-addext", "subjectAltName=DNS:localhost",
                     "-keyout", key, "-out", cert)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            server.socket = context.wrap_socket(server.socket, server_side=True)
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01})
            thread.start()
            try:
                self.f.value["webhook"] = f"https://localhost:{server.server_port}/fleet"
                self.f.select()
                receiver_args.delivery_config_sha256 = self.f.args.delivery_config_sha256
                initial = ledger.initialize(receiver_args)
                receiver_args.receiver_head_sha256 = initial["receiver_ledger_head_sha256"]
                receiver_args.prior_receiver_head_sha256 = initial["receiver_ledger_head_sha256"]
                receiver_args.prior_claim_count = 0
                self.f.halt()
                self.f.fixture.b.status = 503
                self.f.record()
                command = [sys.executable, "-B", str(ROOT / "deliver_fleet_incidents.py"), "deliver"]
                for name, value in vars(self.f.args).items():
                    command += ["--" + name.replace("_", "-"), str(value)]
                env = {"PATH": os.defpath, "HOME": str(self.f.root),
                       "LC_ALL": "C", delivery.TOKEN_ENV: token, "SSL_CERT_FILE": str(cert)}

                def deliver():
                    return subprocess.run(command, env=env, capture_output=True, timeout=15)

                def retained_statement():
                    self.select()
                    receiver_args.head_sha256 = self.args.head_sha256
                    if receiver_args.output.exists():
                        receiver_args.output.unlink()
                    report = ledger.export(receiver_args)
                    raw = receiver_args.output.read_bytes()
                    self.assertEqual(report["receiver_inventory_sha256"], hashlib.sha256(raw).hexdigest())
                    return receiver.inventory(raw)

                def signed_checkpoint():
                    args = copy.copy(receiver_args)
                    args.sender_inventory_sha256 = self.args.sender_inventory_sha256
                    args.head_sha256 = self.args.head_sha256
                    args.checkpoint = self.f.root / "actual-checkpoint.json"
                    args.checkpoint.unlink(missing_ok=True)
                    args.output = args.checkpoint
                    exported = checkpoint.export(args)
                    args.checkpoint_sha256 = exported["checkpoint_sha256"]
                    args.output = self.f.root / "actual-checkpoint-message"
                    args.output.unlink(missing_ok=True)
                    checkpoint.prepare(args)
                    self.openssl("pkeyutl", "-sign", "-inkey", self.private, "-rawin",
                                 "-in", args.output, "-out", args.signature)
                    args.output = self.f.root / "actual-checkpoint-review"
                    args.output.unlink(missing_ok=True)
                    verified = checkpoint.verify(args)
                    self.no_authority(verified)
                    return verified

                first = deliver()
                self.assertEqual(first.returncode, 2, first.stderr)
                self.assertEqual(len(attempts), 1)
                review = self.verify(retained_statement())
                self.assertEqual(review["recorded_pending_with_receiver_claim"], 1)
                self.assertEqual(review["recorded_pending_without_receiver_claim"], 1)
                self.assertEqual(review["sender_receiver_disagreement_count"], 1)
                self.no_authority(review)
                prior = signed_checkpoint()
                self.assertEqual(prior["sender_receiver_disagreement_count"], 1)
                self.assertEqual(prior["new_claim_count"], 1)
                receiver_args.prior_receiver_head_sha256 = prior["receiver_ledger_head_sha256"]
                receiver_args.prior_claim_count = prior["receiver_claim_count"]

                status[0] = 204
                second = deliver()
                self.assertEqual(second.returncode, 0, second.stderr)
                self.assertEqual(len(attempts), 3)
                self.assertEqual(attempts[0], attempts[1])
                self.assertEqual(retained, [True, False, True])
                self.assertEqual(ledger.inspect(receiver_args)["retained_claim_count"], 2)
                result = self.verify(retained_statement())
                self.assertEqual(result["recorded_accepted_with_receiver_claim"], 2)
                self.assertTrue(result["all_selected_events_recorded_and_receiver_claimed"])
                self.assertEqual(result["sender_receiver_disagreement_count"], 0)
                self.assertNotIn(token.encode(), audit.canonical(result))
                self.no_authority(result)
                final = signed_checkpoint()
                self.assertTrue(final["prior_prefix_verified"])
                self.assertEqual(final["prior_claim_count"], 1)
                self.assertEqual(final["new_claim_count"], 1)
                self.assertEqual(final["recorded_accepted_with_receiver_claim"], 2)
                self.assertEqual(final["sender_receiver_disagreement_count"], 0)
            finally:
                server.shutdown()
                thread.join(timeout=2)

    def test_prepare_cli_and_signature_roundtrip(self):
        self.f.halt()
        self.f.run_delivery()
        raw = audit.canonical(self.statement())
        self.args.receiver_inventory.write_bytes(raw)
        self.args.receiver_inventory_sha256 = hashlib.sha256(raw).hexdigest()
        prepared = self.run_cli("prepare", output=self.message)
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        self.assertEqual(self.message.read_bytes(), receiver.DOMAIN + raw)
        self.assertEqual(self.message.stat().st_mode & 0o777, 0o600)
        self.assertFalse(json.loads(prepared.stdout)["signature_verified"])
        self.openssl("pkeyutl", "-sign", "-inkey", self.private, "-rawin",
                     "-in", self.message, "-out", self.args.signature)
        result = self.run_cli("verify")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.args.output.read_bytes(), result.stdout)
        self.assertEqual(self.args.output.stat().st_mode & 0o777, 0o600)
        self.assertTrue(json.loads(result.stdout)["receiver_signature_verified"])
        self.assertEqual(self.run_cli("verify").returncode, 1)
        self.assertEqual(self.args.output.read_bytes(), result.stdout)

    def test_cli_disagreement_is_exit_two_and_refusal_has_no_output(self):
        self.two_events()
        self.sign(self.statement())
        result = self.run_cli("verify")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual(self.args.output.read_bytes(), result.stdout)
        self.assertEqual(json.loads(result.stdout)["recorded_pending_with_receiver_claim"], 1)
        self.args.output.unlink()
        self.args.signature.write_bytes(b"\x00" * 64)
        result = self.run_cli("verify")
        self.assertEqual(result.returncode, 1)
        self.assertFalse(self.args.output.exists())
        self.assertEqual(result.stdout, b"")
        self.assertNotIn(str(self.f.root).encode(), result.stderr)


if __name__ == "__main__":
    unittest.main()
