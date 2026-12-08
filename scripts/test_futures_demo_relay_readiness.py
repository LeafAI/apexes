"""Native relay readiness uses only a single selected, authenticated loopback GET."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import unittest

import run_futures_demo_native as native
import run_futures_demo_relay as relay
import stage_futures_demo_native as stage

ROOT = Path(__file__).resolve().parent
TOKEN = "SyntheticReadinessTokenNeverReal0123456789"
IDENTITY = [("x-apexes-network", "futures-demo"),
            ("x-apexes-product", "binance-usdm-perpetual-v1"),
            ("x-apexes-symbol-scope", "BTCUSDT,ETHUSDT"),
            ("Cache-Control", "no-store"), ("Content-Length", "0")]


@contextmanager
def response_server(status=200, headers=None, raw=None, *, accept=True):
    """Exactly one loopback connection; capture the real request bytes."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(4)
    requests, failures = [], []

    def serve():
        try:
            with listener.accept()[0] as connection:
                connection.settimeout(3)
                received = b""
                while b"\r\n\r\n" not in received and len(received) < 8192:
                    part = connection.recv(1024)
                    if not part:
                        break
                    received += part
                requests.append(received)
                if raw is not None:
                    selected = raw
                else:
                    values = IDENTITY if headers is None else headers
                    selected = (f"HTTP/1.1 {status} Fixture\r\n" +
                                "".join(f"{k}: {v}\r\n" for k, v in values) +
                                "Connection: close\r\n\r\n").encode("ascii")
                connection.sendall(selected)
        except (OSError, TimeoutError) as exc:
            failures.append(exc)

    worker = threading.Thread(target=serve, daemon=True) if accept else None
    if worker:
        worker.start()
    try:
        yield listener.getsockname()[1], requests
    finally:
        if worker:
            worker.join(timeout=6)
        listener.close()
        if worker and (worker.is_alive() or failures):
            raise AssertionError("readiness fixture did not finish")


class ReadinessTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="apexes-relay-readiness-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve(strict=True)
        self.record = self.root / "executed"
        binary = self.root / "fixture"
        binary.write_text("#!/bin/sh\nprintf invoked > '" + str(self.record) + "'\nexit 99\n")
        binary.chmod(0o700)
        self.pin = hashlib.sha256(binary.read_bytes()).hexdigest()
        self.install = self.root / "private relay"
        receipt = stage.stage(binary, self.pin, self.install, ROOT, profile=native.RELAY_PROFILE)
        self.manifest = receipt["manifest_sha256"]
        self.environment = {"HOME": str(self.root), "PATH": os.defpath, "LC_ALL": "C",
                            native.RELAY_TOKEN: TOKEN, native.KEY: "synthetic-key",
                            native.SECRET: "synthetic-secret", native.RUNTIME: "synthetic-db",
                            native.MIGRATION: "synthetic-migration",
                            "HTTP_PROXY": "http://invalid.invalid:65535",
                            "ALL_PROXY": "http://invalid.invalid:65535",
                            "NO_PROXY": "", "PGPASSWORD": "synthetic-password"}

    def invoke(self, port, symbols="ETHUSDT,BTCUSDT", *, trusted=True, env=None, pin=None):
        script = (ROOT if trusted else self.install) / "run_futures_demo_relay.py"
        command = [sys.executable, "-I", "-B", str(script), "readiness",
                   "--binary-sha256", self.pin, "--manifest-sha256", pin or self.manifest,
                   "--port", str(port), "--instruments", symbols]
        if trusted:
            command.extend(["--install", str(self.install)])
        result = subprocess.run(command, cwd=self.root, env=self.environment if env is None else env,
                                capture_output=True, text=True, timeout=10, check=False)
        self.assertFalse(self.record.exists())
        for value in (TOKEN, "synthetic-secret", "synthetic-db", "synthetic-migration",
                      "synthetic-password", "synthetic-key"):
            self.assertNotIn(value, result.stdout + result.stderr)
        return result

    def assert_request(self, requests, port):
        self.assertEqual(len(requests), 1)
        lines = requests[0].decode("ascii").split("\r\n")
        self.assertEqual(lines[0], "GET /futures-demo/readiness HTTP/1.1")
        headers = dict(line.split(": ", 1) for line in lines[1:] if line)
        headers = {k.lower(): v for k, v in headers.items()}
        self.assertEqual(headers["host"], f"127.0.0.1:{port}")
        self.assertEqual(headers["authorization"], "Bearer " + TOKEN)
        for key, value in IDENTITY[:3]:
            self.assertEqual(headers[key], value)
        self.assertEqual(headers["cache-control"], "no-store")
        self.assertEqual(headers["connection"], "close")
        self.assertNotIn("proxy-authorization", headers)
        self.assertNotIn(b"synthetic-secret", requests[0])
        self.assertNotIn(b"synthetic-db", requests[0])

    def assert_refused(self, result):
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertIn("selection refused", result.stderr)

    def test_ready_and_not_ready_distinct_receipts_and_status(self):
        for trusted in (True, False):
            for status in (200, 503):
                with self.subTest(trusted=trusted, status=status), response_server(status) as (port, requests):
                    result = self.invoke(port, trusted=trusted)
                    self.assertEqual(result.returncode, 0 if status == 200 else 3, result.stderr)
                    self.assertEqual(result.stderr, "")
                    report = json.loads(result.stdout)
                    self.assertEqual(report, {
                        "version": relay.READINESS_VERSION, "network": "futures-demo",
                        "product": "binance-usdm-perpetual-v1", "symbols": ["BTCUSDT", "ETHUSDT"],
                        "loopback_port": port, "relay_reported_ready": status == 200,
                        "http_status": status, "binary_sha256": self.pin, "manifest_sha256": self.manifest,
                        "local_installation_verified": True, "stream_coverage_verified": False,
                        "running_binary_identity_verified": False, "execution_authorized": False,
                        "authenticated_demo_qualification_claimed": False})
                    self.assert_request(requests, port)

    def test_foreign_missing_duplicate_or_uncacheable_identity_refuses(self):
        for name, value in IDENTITY:
            for replacement in ([], [(name, "foreign")], [(name, value), (name, value)]):
                with self.subTest(name=name, replacement=replacement):
                    headers = [(k, v) for k, v in IDENTITY if k != name] + replacement
                    with response_server(headers=headers) as (port, requests):
                        self.assert_refused(self.invoke(port))
                        self.assert_request(requests, port)

    def test_nonempty_or_chunked_response_refused(self):
        for headers in (
            [(k, v) for k, v in IDENTITY if k != "Content-Length"] + [("Content-Length", "1")],
            IDENTITY + [("Transfer-Encoding", "chunked")],
            [(k, v) for k, v in IDENTITY if k != "Content-Length"] + [("Transfer-Encoding", "chunked")],
        ):
            with response_server(headers=headers) as (port, requests):
                self.assert_refused(self.invoke(port))
                self.assert_request(requests, port)

    def test_no_redirect_or_retry_or_legacy_fallback(self):
        for status in (301, 302, 307, 308, 400, 401, 404, 429, 500, 502):
            with self.subTest(status=status), response_server(status, IDENTITY +
                    [("Location", "http://invalid.invalid/forbidden")]) as (port, requests):
                self.assert_refused(self.invoke(port))
                self.assert_request(requests, port)

    def test_malformed_response_is_refused(self):
        for raw in (b"", b"unrecognized\r\n", b"HTTP/1.1 200 OK\r\n",
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"):
            with response_server(raw=raw) as (port, requests):
                self.assert_refused(self.invoke(port))
                self.assert_request(requests, port)

    def test_invalid_selection_or_pin_refuses_without_connection(self):
        for symbols, pin, env in (
            ("BTCUSDT,BTCUSDT", None, self.environment),
            ("BTCUSDT", "a" * 64, self.environment),
            ("BTCUSDT", None, {}),
            ("BTCUSDT", None, {**self.environment, native.RELAY_TOKEN: "invalid"}),
        ):
            with response_server(accept=False) as (port, requests):
                self.assert_refused(self.invoke(port, symbols, env=env, pin=pin))
                self.assertFalse(requests)
        # Pending connection would be visible even without a worker.
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)
            self.assert_refused(self.invoke(listener.getsockname()[1], pin="f"*64))
            listener.setblocking(False)
            with self.assertRaises(BlockingIOError):
                listener.accept()

    def test_unreachable_loopback_fails_closed(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as unavailable:
            unavailable.bind(("127.0.0.1", 0))
            self.assert_refused(self.invoke(unavailable.getsockname()[1]))


if __name__ == "__main__":
    unittest.main()
