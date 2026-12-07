"""Offline transport tests, including a real mutual-TLS loopback handshake."""

import hashlib
import os
import shutil
import ssl
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

import canary_health
import canary_health_transport as transport
from canary_release import Journal

HEALTH = (
    b'{"status":"ok","managed":true,"ready":true,"halted":false,'
    b'"health_state":"Running","reconciled":true,"feed_fresh":true}'
)


class MutualTLSFixture:
    def __init__(self, root):
        openssl = shutil.which("openssl")
        if not openssl:
            raise unittest.SkipTest(
                "openssl is required for the local mutual-TLS integration fixture"
            )
        self.root = Path(root)
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.ca = self.root / "ca.pem"
        self.ca_key = self.root / "ca.key"
        self.server_key = self.root / "server.key"
        self.server_csr = self.root / "server.csr"
        self.server_cert = self.root / "server.pem"
        self.client_key = self.root / "client.key"
        self.client_csr = self.root / "client.csr"
        self.client_cert = self.root / "client.pem"
        self.server_ext = self.root / "server.ext"
        self.client_ext = self.root / "client.ext"
        self._run(
            openssl,
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(self.ca_key),
            "-out",
            str(self.ca),
            "-days",
            "2",
            "-subj",
            "/CN=Apexes Health Test CA",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        )
        self._run(
            openssl,
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(self.server_key),
            "-out",
            str(self.server_csr),
            "-subj",
            "/CN=127.0.0.1",
        )
        self.server_ext.write_text(
            "subjectAltName=IP:127.0.0.1\n"
            "extendedKeyUsage=serverAuth\n"
            "keyUsage=digitalSignature,keyEncipherment\n"
        )
        self._run(
            openssl,
            "x509",
            "-req",
            "-in",
            str(self.server_csr),
            "-CA",
            str(self.ca),
            "-CAkey",
            str(self.ca_key),
            "-CAcreateserial",
            "-out",
            str(self.server_cert),
            "-days",
            "2",
            "-sha256",
            "-extfile",
            str(self.server_ext),
        )
        self._run(
            openssl,
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(self.client_key),
            "-out",
            str(self.client_csr),
            "-subj",
            "/CN=apexes-health-client",
        )
        self.client_ext.write_text(
            "subjectAltName=URI:urn:apexes:health-client\n"
            "extendedKeyUsage=clientAuth\n"
            "keyUsage=digitalSignature,keyEncipherment\n"
        )
        self._run(
            openssl,
            "x509",
            "-req",
            "-in",
            str(self.client_csr),
            "-CA",
            str(self.ca),
            "-CAkey",
            str(self.ca_key),
            "-CAcreateserial",
            "-out",
            str(self.client_cert),
            "-days",
            "2",
            "-sha256",
            "-extfile",
            str(self.client_ext),
        )
        for path in (
            self.ca,
            self.ca_key,
            self.server_key,
            self.server_cert,
            self.client_key,
            self.client_cert,
        ):
            path.chmod(0o600)

        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                fixture.peer_certificate = self.connection.getpeercert()
                fixture.authorization = self.headers.get("Authorization")
                body = HEALTH if self.path == "/canary/healthz" else b"{}"
                self.send_response(200 if self.path == "/canary/healthz" else 404)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args):
                return

        self.peer_certificate = None
        self.authorization = None
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_context.minimum_version = ssl.TLSVersion.TLSv1_2
        server_context.load_cert_chain(self.server_cert, self.server_key)
        server_context.load_verify_locations(cafile=self.ca)
        server_context.verify_mode = ssl.CERT_REQUIRED
        self.server.socket = server_context.wrap_socket(
            self.server.socket, server_side=True
        )
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"https://127.0.0.1:{self.server.server_port}/canary/healthz"
        self.hostname_mismatch_url = (
            f"https://localhost:{self.server.server_port}/canary/healthz"
        )

    @staticmethod
    def _run(*args):
        subprocess.run(
            args,
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            timeout=15,
        )

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


class CanaryHealthTransportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.fixture = MutualTLSFixture(self.root / "certificates")
        self.addCleanup(self.fixture.close)

    def tls_transport(self, *, ca_file=None, ca_sha256=None, url=None):
        return transport.prepare_transport(
            url or self.fixture.url,
            ca_file=ca_file or self.fixture.ca,
            ca_sha256=ca_sha256
            or hashlib.sha256(self.fixture.ca.read_bytes()).hexdigest(),
            client_cert_file=self.fixture.client_cert,
            client_key_file=self.fixture.client_key,
        )

    def test_https_requires_ca_pin_and_independent_client_identity(self):
        with self.assertRaisesRegex(ValueError, "pinned CA"):
            transport.prepare_transport(self.fixture.url)
        with self.assertRaisesRegex(ValueError, "digest"):
            self.tls_transport(ca_sha256="0" * 64)
        with self.assertRaisesRegex(ValueError, "mutual TLS"):
            transport.prepare_transport(
                self.fixture.url,
                ca_file=self.fixture.ca,
                ca_sha256=hashlib.sha256(self.fixture.ca.read_bytes()).hexdigest(),
                client_cert_file=self.fixture.client_cert,
            )

    def test_remote_plain_http_is_refused_and_loopback_http_remains_fixture_only(self):
        with self.assertRaisesRegex(ValueError, "non-loopback"):
            transport.prepare_transport("http://example.com:9000/canary/healthz")
        local = transport.prepare_transport("http://127.0.0.1:9000/canary/healthz")
        self.assertIsNone(local.ssl_context)
        self.assertEqual(local.receipt["scheme"], "http")
        with self.assertRaisesRegex(ValueError, "TLS credentials"):
            transport.prepare_transport(
                "http://127.0.0.1:9000/canary/healthz",
                ca_file=self.fixture.ca,
            )

    def test_mtls_handshake_verifies_server_and_presents_client_certificate(self):
        selected = self.tls_transport()
        self.assertTrue(selected.ssl_context.check_hostname)
        self.assertEqual(selected.ssl_context.verify_mode, ssl.CERT_REQUIRED)
        self.assertEqual(selected.ssl_context.minimum_version, ssl.TLSVersion.TLSv1_2)
        healthy, observation, latency = canary_health.sample(
            self.fixture.url,
            "0123456789abcdef0123456789abcdef",
            2,
            ssl_context=selected.ssl_context,
        )
        self.assertTrue(healthy)
        self.assertEqual(observation["health_state"], "Running")
        self.assertGreaterEqual(latency, 0)
        self.assertTrue(self.fixture.peer_certificate)
        self.assertIn("apexes-health-client", str(self.fixture.peer_certificate))
        self.assertEqual(
            selected.receipt["ca_sha256"],
            hashlib.sha256(self.fixture.ca.read_bytes()).hexdigest(),
        )
        self.assertEqual(
            selected.receipt["client_certificate_sha256"],
            hashlib.sha256(self.fixture.client_cert.read_bytes()).hexdigest(),
        )

    def test_missing_client_certificate_wrong_ca_and_hostname_mismatch_fail_closed(
        self,
    ):
        server_trust_only = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        server_trust_only.minimum_version = ssl.TLSVersion.TLSv1_2
        server_trust_only.check_hostname = True
        server_trust_only.verify_mode = ssl.CERT_REQUIRED
        server_trust_only.load_verify_locations(cafile=self.fixture.ca)
        healthy, observation, _ = canary_health.sample(
            self.fixture.url,
            "0123456789abcdef0123456789abcdef",
            2,
            ssl_context=server_trust_only,
        )
        self.assertFalse(healthy)
        self.assertIsNone(observation)

        wrong_ca = self.root / "wrong-ca.pem"
        wrong_ca.write_bytes(self.fixture.server_cert.read_bytes())
        wrong_ca.chmod(0o600)
        wrong_pin = hashlib.sha256(wrong_ca.read_bytes()).hexdigest()
        wrong_trust = self.tls_transport(ca_file=wrong_ca, ca_sha256=wrong_pin)
        healthy, observation, _ = canary_health.sample(
            self.fixture.url,
            "0123456789abcdef0123456789abcdef",
            2,
            ssl_context=wrong_trust.ssl_context,
        )
        self.assertFalse(healthy)
        self.assertIsNone(observation)

        selected = self.tls_transport()
        healthy, observation, _ = canary_health.sample(
            self.fixture.hostname_mismatch_url,
            "0123456789abcdef0123456789abcdef",
            2,
            ssl_context=selected.ssl_context,
        )
        self.assertFalse(healthy)
        self.assertIsNone(observation)

    def test_remote_mtls_collector_emits_transport_bound_health_receipt(self):
        stable = {
            "commit": "a" * 40,
            "artifact_sha256": "a" * 64,
            "config_sha256": "b" * 64,
        }
        candidate = {
            "commit": "b" * 40,
            "artifact_sha256": "c" * 64,
            "config_sha256": "d" * 64,
        }
        database = self.root / "policy.db"
        journal = Journal(database, stable)
        journal.apply(
            "stage",
            {
                "kind": "stage",
                "generation": 0,
                "actor": "operator",
                "release": candidate,
                "basis_points": 100,
            },
            1_800_000_000,
        )
        token = self.root / "health-token"
        token.write_text("0123456789abcdef0123456789abcdef")
        token.chmod(0o600)

        class Clock:
            elapsed = 0.0

            @classmethod
            def monotonic(cls):
                return cls.elapsed

            @classmethod
            def sleep(cls, seconds):
                cls.elapsed += seconds

            @classmethod
            def time(cls):
                return 1_800_000_000 + int(cls.elapsed)

        with (
            patch.object(canary_health.time, "monotonic", Clock.monotonic),
            patch.object(canary_health.time, "time", Clock.time),
            patch.object(canary_health.time, "sleep", Clock.sleep),
        ):
            receipt = canary_health.collect(
                database,
                stable,
                candidate,
                1,
                self.fixture.url,
                token,
                30,
                0.25,
                True,
                ca_file=self.fixture.ca,
                ca_sha256=hashlib.sha256(self.fixture.ca.read_bytes()).hexdigest(),
                client_cert_file=self.fixture.client_cert,
                client_key_file=self.fixture.client_key,
            )
        self.assertEqual(receipt["errors"], 0)
        self.assertGreaterEqual(receipt["samples"], 100)
        self.assertTrue(receipt["feed_fresh"])
        self.assertTrue(receipt["reconciled"])
        self.assertEqual(receipt["transport"]["scheme"], "https")
        self.assertEqual(
            receipt["transport"]["ca_sha256"],
            hashlib.sha256(self.fixture.ca.read_bytes()).hexdigest(),
        )
        self.assertEqual(
            self.fixture.authorization, "Bearer 0123456789abcdef0123456789abcdef"
        )
        self.assertTrue(self.fixture.peer_certificate)
        self.assertEqual(journal.read()["generation"], 1)

    def test_tls_material_requires_private_regular_singly_linked_files(self):
        alias = self.root / "client-key-alias.pem"
        os.link(self.fixture.client_key, alias)
        with self.assertRaisesRegex(ValueError, "singly linked"):
            transport.read_private_file(
                self.fixture.client_key,
                transport.MAX_KEY_BYTES,
                "health client private key",
            )
        alias.unlink()
        symlink = self.root / "client-key-link.pem"
        symlink.symlink_to(self.fixture.client_key)
        with self.assertRaises(OSError):
            transport.read_private_file(
                symlink, transport.MAX_KEY_BYTES, "health client private key"
            )
        self.fixture.client_key.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "permissions"):
            transport.read_private_file(
                self.fixture.client_key,
                transport.MAX_KEY_BYTES,
                "health client private key",
            )

    def test_transport_receipt_binds_pinned_tls_peer_identity(self):
        selected = self.tls_transport()
        self.assertEqual(
            selected.receipt,
            {
                "scheme": "https",
                "hostname": "127.0.0.1",
                "port": self.fixture.server.server_port,
                "ca_sha256": hashlib.sha256(self.fixture.ca.read_bytes()).hexdigest(),
                "client_certificate_sha256": hashlib.sha256(
                    self.fixture.client_cert.read_bytes()
                ).hexdigest(),
                "tls_min_version": "1.2",
            },
        )


if __name__ == "__main__":
    unittest.main()
