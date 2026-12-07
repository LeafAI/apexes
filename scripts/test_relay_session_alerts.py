"""Exercise the real relay state machine, with an injected webhook receiver."""
import json
import ssl
import subprocess
import urllib.request
from pathlib import Path
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock
import uuid

import relay_session_alerts as relay


def config():
    return {"schema_version": 1, "session_id": "session-A",
            "source": "http://127.0.0.1:12345/session/alerts",
            "webhook": "https://alerts.example.invalid/hook"}


def alert(kind="engine_halted", acknowledged=False):
    return {"kind": kind, "occurrence": str(uuid.uuid4()),
            "first_observed_at": "2026-12-07T10:00:00Z",
            "acknowledgement": {"actor": "alice", "observed_at": "2026-12-07T10:01:00Z"} if acknowledged else None}


def snapshot(*alerts, session="session-A"):
    return json.dumps({"session_id": session, "alerts": list(alerts)}).encode()


class FakeTransport:
    def __init__(self, data):
        self.data = data
        self.fail_source = False
        self.fail_send = False
        self.calls = []

    def fetch(self, url):
        if self.fail_source:
            raise relay.Refused("unavailable")
        return self.data

    def send(self, url, key, payload):
        self.calls.append((url, key, payload))
        if self.fail_send:
            raise relay.Refused("uncertain")


class RelayTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.state = Path(self.tmp.name) / "state"
        self.config = config()

    def run_relay(self, transport):
        with relay.locked_outbox(self.state, self.config) as outbox:
            return relay.relay(self.config, outbox, transport)

    def test_occurrence_persisted_and_repeated_poll_never_resends(self):
        first = alert()
        transport = FakeTransport(snapshot(first))
        result = self.run_relay(transport)
        self.assertEqual(result["accepted"], 1)
        self.assertEqual(result["accepted_this_run"], 1)
        self.assertEqual(self.run_relay(transport)["accepted_this_run"], 0)
        self.assertEqual(len(transport.calls), 1)
        body = json.loads(transport.calls[0][2])
        self.assertEqual(body["occurrence"], first["occurrence"])
        self.assertNotIn("acknowledgement", body)
        self.assertNotIn("actor", body)
        transport.data = snapshot()
        self.run_relay(transport)
        transport.data = snapshot(alert())
        self.assertEqual(self.run_relay(transport)["accepted"], 2)

    def test_uncertain_delivery_retains_same_body_and_key_after_restart(self):
        transport = FakeTransport(snapshot(alert()))
        transport.fail_send = True
        result = self.run_relay(transport)
        self.assertFalse(result["delivery_ok"])
        self.assertEqual(result["pending"], 1)
        transport.fail_send = False
        transport.data = snapshot()  # resolved while delivery was pending
        result = self.run_relay(transport)
        self.assertEqual(result["pending"], 0)
        self.assertEqual(transport.calls[0], transport.calls[1])

    def test_source_failure_still_delivers_pending_and_reports_failure(self):
        transport = FakeTransport(snapshot(alert()))
        transport.fail_send = True
        self.run_relay(transport)
        transport.fail_source = True
        transport.fail_send = False
        result = self.run_relay(transport)
        self.assertFalse(result["source_ok"])
        self.assertEqual(result["accepted"], 1)

    def test_already_acknowledged_is_suppressed_without_actor_export(self):
        first = alert(acknowledged=True)
        transport = FakeTransport(snapshot(first))
        self.assertEqual(self.run_relay(transport)["suppressed"], 1)
        first["acknowledgement"] = None
        transport.data = snapshot(first)
        self.assertEqual(self.run_relay(transport)["suppressed"], 1)
        self.assertEqual(transport.calls, [])
        self.assertNotIn(b"alice", (self.state / "outbox.sqlite3").read_bytes())

    def test_changed_immutable_evidence_refuses_whole_snapshot(self):
        first = alert()
        transport = FakeTransport(snapshot(first))
        self.run_relay(transport)
        first["first_observed_at"] = "2026-12-07T11:00:00Z"
        transport.data = snapshot(alert("snapshot_stale"), first)
        result = self.run_relay(transport)
        self.assertFalse(result["source_ok"])
        self.assertEqual(result["accepted"], 1)
        self.assertEqual(len(transport.calls), 1)

    def test_wrong_session_unknown_schema_and_duplicates_never_enqueue(self):
        first = alert()
        invalid = [snapshot(first, session="other"), snapshot(first, first),
                   snapshot(alert("unknown")), b'{"session_id":"session-A","session_id":"session-A","alerts":[]}',
                   b'{"session_id":"session-A","alerts":[],"extra":1}']
        for data in invalid:
            transport = FakeTransport(data)
            result = self.run_relay(transport)
            self.assertFalse(result["source_ok"])
            self.assertEqual(result["pending"], 0)
            self.assertEqual(transport.calls, [])

    def test_capacity_refuses_atomically_and_retains_tombstones(self):
        transport = FakeTransport(snapshot(alert()))
        with mock.patch.object(relay, "MAX_RETAINED", 1):
            self.run_relay(transport)
            transport.data = snapshot(alert("snapshot_stale"))
            result = self.run_relay(transport)
        self.assertFalse(result["source_ok"])
        self.assertEqual(result["accepted"], 1)

    def test_scope_and_concurrent_invocation_refusal(self):
        with relay.locked_outbox(self.state, self.config):
            with self.assertRaises(relay.Refused):
                with relay.locked_outbox(self.state, self.config):
                    self.fail("second writer")
        changed = dict(self.config, webhook="https://different.invalid/hook")
        with self.assertRaises(relay.Refused):
            with relay.locked_outbox(self.state, changed):
                self.fail("changed scope")

    def test_private_permissions_and_symlink_refused(self):
        self.state.mkdir(mode=0o755)
        with self.assertRaises(relay.Refused):
            with relay.locked_outbox(self.state, self.config):
                self.fail("public state")
        self.state.chmod(0o700)
        (self.state / "relay.lock").symlink_to("/dev/null")
        with self.assertRaises(OSError):
            with relay.locked_outbox(self.state, self.config):
                self.fail("symlink state")

    def test_credentials_and_endpoint_validation(self):
        for source in ("http://localhost:1234/session/alerts",
                       "http://192.0.2.1:1234/session/alerts",
                       "http://127.0.0.1:1234/session/alerts?extra=1",
                       "http://127.0.0.1:1234/session/alerts/acknowledge"):
            with self.assertRaises(relay.Refused):
                relay.endpoint(source, True)
        for dest in ("http://example.invalid/hook", "https://u:p@example.invalid/hook",
                     "https://example.invalid/hook?token=secret", "https://example.invalid/hook#fragment"):
            with self.assertRaises(relay.Refused):
                relay.endpoint(dest, False)
        with self.assertRaises(relay.Refused):
            relay.token({"x": "bad\nheader"}, "x")
        with self.assertRaises(relay.Refused):
            relay.Transport("same-token-12345678", "same-token-12345678")

    def test_config_strict_schema(self):
        path = Path(self.tmp.name) / "config.json"
        path.write_text(json.dumps(self.config))
        self.assertEqual(relay.read_config(path), self.config)
        path.write_text(json.dumps(dict(self.config, schema_version=True)))
        with self.assertRaises(relay.Refused):
            relay.read_config(path)
        path.write_text(json.dumps(dict(self.config, token="should-not-be-here")))
        with self.assertRaises(relay.Refused):
            relay.read_config(path)

    def test_delivery_budget_and_no_loss(self):
        transport = FakeTransport(snapshot(alert("engine_halted"), alert("snapshot_stale")))
        with mock.patch.object(relay, "MAX_DELIVERIES", 1):
            self.assertEqual(self.run_relay(transport)["pending"], 1)
            self.assertEqual(self.run_relay(transport)["pending"], 0)
        self.assertEqual(len(transport.calls), 2)


    def test_invalid_retained_payload_refuses_delivery(self):
        transport = FakeTransport(snapshot(alert()))
        transport.fail_send = True
        self.run_relay(transport)
        with relay.locked_outbox(self.state, self.config) as outbox:
            with outbox.db:
                outbox.db.execute("UPDATE events SET payload = ?", ('{"unexpected":1}',))
        transport.fail_send = False
        transport.data = snapshot()
        with self.assertRaises(relay.Refused):
            self.run_relay(transport)
        self.assertEqual(len(transport.calls), 1)


class HttpTests(unittest.TestCase):
    def test_actual_tls_webhook_auth_key_and_no_redirect(self):
        calls = []
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                size = int(self.headers["Content-Length"])
                calls.append((self.path, self.headers["Authorization"],
                              self.headers["Idempotency-Key"], self.rfile.read(size)))
                if self.path == "/redirect":
                    self.send_response(307)
                    self.send_header("Location", "/unexpected")
                else:
                    self.send_response(204)
                self.end_headers()

        with tempfile.TemporaryDirectory() as directory:
            cert = Path(directory) / "cert.pem"
            key = Path(directory) / "key.pem"
            subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                            "-days", "1", "-subj", "/CN=localhost", "-addext",
                            "subjectAltName=DNS:localhost", "-keyout", str(key), "-out", str(cert)],
                           check=True, capture_output=True, timeout=10)
            server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server_context.load_cert_chain(cert, key)
            with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
                server.socket = server_context.wrap_socket(server.socket, server_side=True)
                thread = threading.Thread(target=server.serve_forever)
                thread.start()
                try:
                    url = f"https://localhost:{server.server_port}"
                    transport = relay.Transport("source-test-token-1234", "destination-test-token-1234")
                    # Default verification must refuse an untrusted test certificate.
                    with self.assertRaises(relay.Refused):
                        transport.send(url + "/hook", "test-key", "body")
                    self.assertEqual(calls, [])
                    context = ssl.create_default_context(cafile=str(cert))
                    transport.opener = urllib.request.build_opener(
                        urllib.request.ProxyHandler({}), relay.NoRedirect(),
                        urllib.request.HTTPSHandler(context=context),
                    )
                    transport.send(url + "/hook", "test-key", "body")
                    with self.assertRaises(relay.Refused):
                        transport.send(url + "/redirect", "test-key", "body")
                    self.assertEqual(calls, [
                        ("/hook", "Bearer destination-test-token-1234", "test-key", b"body"),
                        ("/redirect", "Bearer destination-test-token-1234", "test-key", b"body"),
                    ])
                finally:
                    server.shutdown()
                    thread.join()

    def test_actual_source_http_and_redirect_refusal(self):
        calls = []
        data = snapshot(alert())

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                calls.append((self.path, self.headers.get("Authorization")))
                if self.path == "/redirect":
                    self.send_response(302)
                    self.send_header("Location", "/unexpected")
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(data)

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                url = f"http://127.0.0.1:{server.server_port}"
                transport = relay.Transport("source-test-token-1234", "destination-test-token-1234")
                self.assertEqual(transport.fetch(url + "/session/alerts"), data)
                with self.assertRaises(relay.Refused):
                    transport.fetch(url + "/redirect")
                self.assertEqual(calls, [
                    ("/session/alerts", "Bearer source-test-token-1234"),
                    ("/redirect", "Bearer source-test-token-1234"),
                ])
            finally:
                server.shutdown()
                thread.join()


if __name__ == "__main__":
    unittest.main()
