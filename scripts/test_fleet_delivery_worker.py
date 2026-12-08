"""Real process and TLS qualification of bounded selected fleet delivery."""
import base64
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

import canary_audit as audit
import deliver_fleet_incidents as delivery
import fleet_delivery_worker as workers
import fleet_observation_workers as ipc
import record_fleet_incidents as history
import relay_session_alerts as relay
import test_deliver_fleet_incidents as fixture

KEY = "a" * 64
TOKEN = fixture.TOKEN
URL = "https://localhost:443/fleet"
RAW = audit.canonical({"event": "selected", "sequence": 1})


class WorkerProtocolTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def fake(self, code, *, read=True):
        path = self.root / "worker.py"
        path.write_text(
            "import base64, hashlib, json, os, sys, time\n"
            "from pathlib import Path\n"
            "root = Path(__file__).parent\n"
            "(root / 'pid').write_text(str(os.getpid()))\n"
            "(root / 'environment').write_text(json.dumps(dict(os.environ)))\n"
            "(root / 'argv').write_text(json.dumps(sys.argv))\n"
            + ("request = json.loads(sys.stdin.buffer.readline())\n"
               "raw = base64.b64decode(request['body'])\n"
               "response = {'accepted': True, 'key': request['key'], "
               "'body_sha256': hashlib.sha256(raw).hexdigest()}\n"
               "def send(value):\n"
               "    print(json.dumps(value, sort_keys=True, separators=(',', ':')), flush=True)\n"
               if read else "")
            + code)
        return path

    def transport(self, code, *, read=True):
        return workers.DeadlineTransport(TOKEN, worker_path=self.fake(code, read=read))

    def reaped(self):
        pid = int((self.root / "pid").read_text())
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)

    def send(self, transport):
        transport.send(URL, KEY, RAW.decode("ascii"))

    def test_exact_canonical_request_roundtrip_preserves_wire_bytes(self):
        raw = audit.canonical({"text": "\\ \" \u2603", "data": "x" * 32000})
        frame = workers.request_frame(URL, KEY, raw, TOKEN)
        self.assertLessEqual(len(frame), ipc.MAX_FRAME)
        self.assertEqual(workers.parse_request(frame), (URL, KEY, raw, TOKEN))
        self.assertEqual(workers.acceptance(KEY, raw), {
            "accepted": True, "key": KEY, "body_sha256": history.sha(raw)})

    def test_invalid_request_is_refused_before_transport_creation(self):
        base = json.loads(workers.request_frame(URL, KEY, RAW, TOKEN))
        for field, value in (
            ("url", "http://localhost/fleet"), ("url", "https://user@localhost/fleet"),
            ("key", "A" * 64), ("token", "short"), ("body", 17),
            ("body", "%%%"), ("body", base64.b64encode(b'{"a": 1}').decode()),
            ("body", base64.b64encode(b'{"a":1,"a":2}\n').decode()),
            ("body", base64.b64encode(b'{"a":NaN}\n').decode()),
            ("body", base64.b64encode(b' ' * (history.MAX_ROW + 1)).decode()),
        ):
            with self.subTest(field=field, value=str(value)[:40]):
                with self.assertRaises((ValueError, relay.Refused)):
                    workers.parse_request(ipc.frame(dict(base, **{field: value})))
        with self.assertRaises(ValueError):
            workers.parse_request(ipc.frame(dict(base, unknown=True)))
        with self.assertRaises(ValueError):
            workers.parse_request(b" " + ipc.frame(base))

    def test_maximum_body_bound_applies_before_worker_spawn(self):
        with self.assertRaises(ValueError):
            workers.request_frame(URL, KEY, b"x" * (history.MAX_ROW + 1), TOKEN)
        with self.assertRaises(ValueError):
            workers.request_frame(URL, KEY, b"", TOKEN)

    def test_worker_receives_no_ambient_credentials_or_python_settings(self):
        transport = self.transport("send(response)\n")
        with patch.dict(os.environ, {
            "APEXES_FLEET_INCIDENT_WEBHOOK_TOKEN": TOKEN,
            "APEXES_ALERT_SOURCE_TOKEN": "unrelated-source-secret",
            "HTTPS_PROXY": "http://invalid.invalid",
            "PYTHONPATH": "/untrusted",
            "SSLKEYLOGFILE": "/untrusted-log",
        }):
            self.send(transport)
        self.reaped()
        environment = json.loads((self.root / "environment").read_text())
        argv = json.loads((self.root / "argv").read_text())
        self.assertNotIn(TOKEN, str(environment) + str(argv))
        self.assertNotIn("unrelated-source-secret", str(environment))
        for field in ("HTTPS_PROXY", "PYTHONPATH", "SSLKEYLOGFILE"):
            self.assertNotIn(field, environment)

    def test_valid_frame_requires_clean_exit_and_exact_identity(self):
        for code in (
            "response['key']='b'*64\nsend(response)\n",
            "response['body_sha256']='b'*64\nsend(response)\n",
            "response['accepted']=1\nsend(response)\n",
            "response['accepted']=False\nsend(response)\n",
            "response['extra']=True\nsend(response)\n",
            "send(response)\nsys.exit(3)\n",
            "send(response)\nsend(response)\n",
            "print('not json', flush=True)\n",
            "print('x'*70000, flush=True)\n",
            "sys.stdout.write(json.dumps(response))\n",
            "pass\n",
        ):
            with self.subTest(code=code):
                transport = self.transport(code)
                with self.assertRaisesRegex(relay.Refused, "retain pending"):
                    self.send(transport)
                self.reaped()
                with self.assertRaisesRegex(relay.Refused, "previous"):
                    self.send(transport)

    def test_timeout_reaps_worker_even_after_valid_terminal_frame(self):
        transport = self.transport("send(response)\ntime.sleep(60)\n")
        with patch.object(workers, "ATTEMPT_SECONDS", 1.0):
            start = time.monotonic()
            with self.assertRaises(relay.Refused):
                self.send(transport)
            self.assertLess(time.monotonic() - start, 3.0)
        self.reaped()

    def test_timeout_reaps_worker_that_closes_stdout_without_exit(self):
        transport = self.transport("send(response)\nos.close(1)\ntime.sleep(60)\n")
        with patch.object(workers, "ATTEMPT_SECONDS", 1.0):
            with self.assertRaises(relay.Refused):
                self.send(transport)
        self.reaped()

    def test_stalled_input_reader_is_bounded_even_when_pipe_fills(self):
        transport = self.transport("time.sleep(60)\n", read=False)
        raw = audit.canonical({"body": "x" * 32000})
        with patch.object(workers, "ATTEMPT_SECONDS", 1.0):
            start = time.monotonic()
            with self.assertRaises(relay.Refused):
                transport.send(URL, KEY, raw.decode())
            self.assertLess(time.monotonic() - start, 3.0)
        self.reaped()

    def test_batch_budget_not_reset_between_successful_attempts(self):
        transport = self.transport("send(response)\n")
        self.send(transport)
        first_deadline = transport.batch_deadline
        self.send(transport)
        self.assertEqual(transport.batch_deadline, first_deadline)
        # Admission at an expired deadline must not create another process.
        (self.root / "pid").unlink()
        transport.batch_deadline = time.monotonic() - 1
        with self.assertRaises(relay.Refused):
            self.send(transport)
        self.assertFalse((self.root / "pid").exists())

    def test_remaining_batch_budget_limits_an_in_progress_attempt(self):
        transport = self.transport("time.sleep(60)\n")
        transport.batch_deadline = time.monotonic() + 1.0
        with patch.object(workers, "ATTEMPT_SECONDS", 10.0):
            start = time.monotonic()
            with self.assertRaises(relay.Refused):
                self.send(transport)
            self.assertLess(time.monotonic() - start, 3.0)
        self.reaped()

    def test_worker_spawn_error_is_uncertain_and_no_later_attempt(self):
        transport = workers.DeadlineTransport(TOKEN)
        with patch.object(ipc, "Worker", side_effect=OSError("not started")) as spawn:
            with self.assertRaises(relay.Refused):
                self.send(transport)
            with self.assertRaises(relay.Refused):
                self.send(transport)
            spawn.assert_called_once()


class HttpsRecipient:
    def __init__(self, root):
        self.calls = []
        self.slow = True
        self.stop = threading.Event()
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                owner.calls.append((self.path, self.headers["Authorization"],
                                    self.headers["Idempotency-Key"], raw))
                if owner.slow:
                    # A partial status/header arriving every 100 ms never
                    # reaches the socket inactivity timeout. The recipient
                    # has already received the complete event.
                    try:
                        for byte in b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n":
                            self.wfile.write(bytes([byte]))
                            self.wfile.flush()
                            if owner.stop.wait(0.1):
                                return
                    except OSError:
                        pass
                else:
                    self.send_response(204)
                    self.end_headers()

        self.cert, key = root / "deadline-cert.pem", root / "deadline-key.pem"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                        "-days", "1", "-subj", "/CN=localhost", "-addext",
                        "subjectAltName=DNS:localhost", "-keyout", str(key),
                        "-out", str(self.cert)], check=True, capture_output=True, timeout=10)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.cert, key)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()
        self.url = f"https://localhost:{self.server.server_port}/fleet"

    def close(self):
        self.stop.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)


class DurableDeadlineTests(unittest.TestCase):
    def setUp(self):
        self.f = fixture.DeliveryTests()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)
        self.recipient = HttpsRecipient(self.f.root)
        self.addCleanup(self.recipient.close)
        self.f.value["webhook"] = self.recipient.url
        self.f.select()
        self.f.halt()
        self.f.fixture.a.status = 503
        self.f.record()

    def deliver(self):
        return delivery.deliver(self.f.args, environ={delivery.TOKEN_ENV: TOKEN})

    def test_slow_headers_keep_exact_event_pending_and_block_next_post(self):
        before = self.f.engine_calls()
        with patch.dict(os.environ, {"SSL_CERT_FILE": str(self.recipient.cert)}), \
                patch.object(workers, "ATTEMPT_SECONDS", 1.5):
            start = time.monotonic()
            first = self.deliver()
            self.assertLess(time.monotonic() - start, 3.5)
            self.assertFalse(first["delivery_ok"])
            self.assertEqual(first["accepted_this_run"], 0)
            self.assertEqual(first["pending"], 2)
            self.assertEqual(len(self.recipient.calls), 1)
            with history.database(self.f.outbox(), write=False) as db:
                retained = db.execute("SELECT event_key,body,state FROM deliveries ORDER BY sequence").fetchall()
            self.assertEqual([row[2] for row in retained], ["pending", "pending"])
            self.assertEqual(self.recipient.calls[0][2:], retained[0][:2])
            self.f.assert_no_authority(first)
            # Only an explicit new invocation retries; exact immutable key
            # and body are retained even if the receiver accepted before timeout.
            self.recipient.slow = False
            retry = self.deliver()
            self.assertTrue(retry["delivery_ok"])
            self.assertEqual(retry["accepted_this_run"], 2)
            self.assertEqual(retry["pending"], 0)
            self.assertEqual(len(self.recipient.calls), 3)
            self.assertEqual(self.recipient.calls[0], self.recipient.calls[1])
            self.assertEqual(self.recipient.calls[2][2:], retained[1][:2])
            self.assertEqual(self.deliver()["accepted_this_run"], 0)
            self.assertEqual(len(self.recipient.calls), 3)
        self.assertEqual(self.f.engine_calls(), before)

    def test_zero_batch_budget_retains_complete_outbox_without_network(self):
        with patch.dict(os.environ, {"SSL_CERT_FILE": str(self.recipient.cert)}), \
                patch.object(workers, "BATCH_SECONDS", 0.0):
            result = self.deliver()
        self.assertFalse(result["delivery_ok"])
        self.assertEqual(result["pending"], 2)
        self.assertEqual(result["accepted"], 0)
        self.assertEqual(self.recipient.calls, [])

    def test_untrusted_recipient_refuses_without_advancing_pending(self):
        with patch.dict(os.environ, {"SSL_CERT_FILE": str(self.f.root / "nonexistent") }):
            result = self.deliver()
        self.assertFalse(result["delivery_ok"])
        self.assertEqual(result["pending"], 2)
        self.assertEqual(self.recipient.calls, [])


if __name__ == "__main__":
    unittest.main()
