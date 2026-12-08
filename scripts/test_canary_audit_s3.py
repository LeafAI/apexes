"""Adversarial tests for signed, immutable remote canary audit retention."""

import base64
import hashlib
import hmac
import json
import os
import shutil
import ssl
import subprocess
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qsl, quote, urlsplit

import canary_audit as audit
import canary_audit_s3 as archive
import canary_release as policy

ACCESS_KEY = "AKIDEXAMPLE000000"
SECRET_KEY = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
REGION = "us-east-1"
BUCKET = "apexes-audit-test-bucket"
NOW = datetime(2026, 12, 8, 0, 0, tzinfo=timezone.utc)


class S3Fixture:
    def __init__(self, root):
        openssl = shutil.which("openssl")
        if not openssl:
            raise unittest.SkipTest(
                "openssl is required for the local HTTPS S3 fixture"
            )
        self.root = Path(root)
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.ca = self.root / "ca.pem"
        self.ca_key = self.root / "ca.key"
        self.server_key = self.root / "server.key"
        self.server_csr = self.root / "server.csr"
        self.server_cert = self.root / "server.pem"
        self.server_ext = self.root / "server.ext"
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
            "/CN=Apexes S3 Test CA",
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
        for path in (self.ca, self.ca_key, self.server_key, self.server_cert):
            path.chmod(0o600)

        fixture = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _verify_sigv4(self, body=b""):
                authorization = self.headers.get("Authorization", "")
                fixture.authorization_headers.append(authorization)
                if not authorization.startswith("AWS4-HMAC-SHA256 "):
                    return False
                try:
                    fields = dict(
                        item.strip().split("=", 1)
                        for item in authorization.removeprefix(
                            "AWS4-HMAC-SHA256 "
                        ).split(",")
                    )
                    credential = fields["Credential"].split("/")
                    if len(credential) != 5 or credential[0] != ACCESS_KEY:
                        return False
                    date_stamp, region, service, terminal = credential[1:]
                    amz_date = self.headers["x-amz-date"]
                    if (
                        region != REGION
                        or service != "s3"
                        or terminal != "aws4_request"
                    ):
                        return False
                    if date_stamp != amz_date[:8]:
                        return False
                    parsed = urlsplit(self.path)
                    encoded_query = sorted(
                        (quote(key, safe="-_.~"), quote(value, safe="-_.~"))
                        for key, value in parse_qsl(
                            parsed.query, keep_blank_values=True
                        )
                    )
                    canonical_query = "&".join(
                        f"{key}={value}" for key, value in encoded_query
                    )
                    signed_names = fields["SignedHeaders"].split(";")
                    if signed_names != sorted(set(signed_names)):
                        return False
                    canonical = {}
                    for name in signed_names:
                        value = self.headers.get(name)
                        if value is None:
                            return False
                        canonical[name] = " ".join(value.strip().split())
                    payload_hash = hashlib.sha256(body).hexdigest()
                    if canonical.get("x-amz-content-sha256") != payload_hash:
                        return False
                    canonical_headers = "".join(
                        f"{name}:{canonical[name]}\n" for name in signed_names
                    )
                    canonical_request = "\n".join(
                        (
                            self.command,
                            parsed.path,
                            canonical_query,
                            canonical_headers,
                            ";".join(signed_names),
                            payload_hash,
                        )
                    )
                    scope = f"{date_stamp}/{region}/{service}/{terminal}"
                    string_to_sign = "\n".join(
                        (
                            "AWS4-HMAC-SHA256",
                            amz_date,
                            scope,
                            hashlib.sha256(
                                canonical_request.encode("utf-8")
                            ).hexdigest(),
                        )
                    )
                    date_key = hmac.new(
                        ("AWS4" + SECRET_KEY).encode("utf-8"),
                        date_stamp.encode("ascii"),
                        hashlib.sha256,
                    ).digest()
                    region_key = hmac.new(
                        date_key, region.encode("ascii"), hashlib.sha256
                    ).digest()
                    service_key = hmac.new(
                        region_key, service.encode("ascii"), hashlib.sha256
                    ).digest()
                    signing_key = hmac.new(
                        service_key, terminal.encode("ascii"), hashlib.sha256
                    ).digest()
                    signature = hmac.new(
                        signing_key, string_to_sign.encode("utf-8"), hashlib.sha256
                    ).hexdigest()
                    return hmac.compare_digest(fields["Signature"], signature)
                except (KeyError, ValueError, IndexError):
                    return False

            def _send(self, status, body=b"", headers=None):
                self.send_response(status)
                for name, value in (headers or {}).items():
                    self.send_header(name, value)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                if self.command != "HEAD" and body:
                    self.wfile.write(body)
                self.close_connection = True

            def do_GET(self):
                if not self._verify_sigv4():
                    return self._send(403, b"bad signature")
                parsed = urlsplit(self.path)
                query = dict(parse_qsl(parsed.query, keep_blank_values=True))
                if parsed.path == f"/{BUCKET}" and "object-lock" in query:
                    if fixture.redirect:
                        return self._send(
                            307, headers={"Location": fixture.url + "/elsewhere"}
                        )
                    if not fixture.lock_enabled:
                        xml = b"<ObjectLockConfiguration><ObjectLockEnabled>Disabled</ObjectLockEnabled></ObjectLockConfiguration>"
                    else:
                        xml = b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>"
                    return self._send(200, xml, {"Content-Type": "application/xml"})
                if parsed.path == f"/{BUCKET}" and "versioning" in query:
                    status = "Enabled" if fixture.versioning_enabled else "Suspended"
                    xml = f"<VersioningConfiguration><Status>{status}</Status></VersioningConfiguration>".encode()
                    return self._send(200, xml, {"Content-Type": "application/xml"})
                if parsed.path != fixture.object_path:
                    return self._send(404)
                if fixture.object_body is None:
                    return self._send(404)
                if "versionId" in query and query["versionId"] != fixture.version_id:
                    return self._send(404)
                return self._send(200, fixture.object_body, fixture.object_headers())

            def do_PUT(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)
                if not self._verify_sigv4(body):
                    return self._send(403, b"bad signature")
                parsed = urlsplit(self.path)
                if parsed.path != fixture.object_path:
                    return self._send(404)
                fixture.put_attempts += 1
                if self.headers.get("If-None-Match") != "*":
                    return self._send(400, b"conditional write required")
                if fixture.object_body is not None:
                    return self._send(412)
                if not fixture.accept_object_lock:
                    return self._send(400, b"object lock header refused")
                content_md5 = base64.b64encode(hashlib.md5(body).digest()).decode(
                    "ascii"
                )
                if self.headers.get("Content-MD5") != content_md5:
                    return self._send(400, b"content md5 mismatch")
                fixture.object_body = body
                fixture.version_id = "version-0001"
                fixture.mode = fixture.mode_override or self.headers.get(
                    "x-amz-object-lock-mode"
                )
                fixture.retention = fixture.retention_override or self.headers.get(
                    "x-amz-object-lock-retain-until-date"
                )
                fixture.metadata_sha = self.headers.get("x-amz-meta-apexes-sha256")
                return self._send(200, headers={"x-amz-version-id": fixture.version_id})

            def do_HEAD(self):
                if not self._verify_sigv4():
                    return self._send(403)
                parsed = urlsplit(self.path)
                if parsed.path != fixture.object_path or fixture.object_body is None:
                    return self._send(404)
                query = dict(parse_qsl(parsed.query, keep_blank_values=True))
                if "versionId" in query and query["versionId"] != fixture.version_id:
                    return self._send(404)
                fixture.head_queries.append(query)
                headers = fixture.object_headers()
                if fixture.omit_version_id:
                    headers.pop("x-amz-version-id", None)
                if fixture.tamper_after_head:
                    fixture.tamper_after_head = False
                    fixture.object_body = b"different bytes"
                return self._send(200, headers=headers)

            def log_message(self, *_args):
                return

        self.authorization_headers = []
        self.head_queries = []
        self.lock_enabled = True
        self.versioning_enabled = True
        self.accept_object_lock = True
        self.redirect = False
        self.omit_version_id = False
        self.tamper_after_head = False
        self.mode_override = None
        self.retention_override = None
        self.object_body = None
        self.version_id = None
        self.mode = None
        self.retention = None
        self.metadata_sha = None
        self.put_attempts = 0
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(self.server_cert, self.server_key)
        self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"https://127.0.0.1:{self.server.server_port}"
        self.object_path = f"/{BUCKET}/apexes-canary-audit/production/{'a' * 64}.json"

    @staticmethod
    def _run(*args):
        subprocess.run(
            args,
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            timeout=15,
        )

    def object_headers(self):
        return {
            "Content-Length": str(len(self.object_body or b"")),
            "x-amz-version-id": self.version_id or "",
            "x-amz-object-lock-mode": self.mode or "",
            "x-amz-object-lock-retain-until-date": self.retention or "",
            "x-amz-meta-apexes-sha256": self.metadata_sha or "",
        }

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


class CanaryAuditS3Tests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.snapshot = self.root / "snapshot.json"
        self.public_key = self.root / "reviewer-public.pem"
        self.private_key = self.root / "reviewer-private.pem"
        self.signature = self.root / "reviewer.sig"
        self.message = self.root / "message.bin"
        self.credentials = self.root / "aws-credentials.json"
        self.ca = self.root / "s3-ca.pem"
        self.receipt = self.root / "retention-receipt.json"
        self.endpoint_fixture = S3Fixture(self.root / "s3-tls")
        self.addCleanup(self.endpoint_fixture.close)
        self._create_snapshot_and_reviewer()
        self.endpoint_fixture.object_path = (
            f"/{BUCKET}/apexes-canary-audit/production/{self.snapshot_sha}.json"
        )
        self._create_credentials()

    def _create_snapshot_and_reviewer(self):
        database = self.root / "policy.db"
        stable = {
            "commit": "a" * 40,
            "artifact_sha256": "a" * 64,
            "config_sha256": "b" * 64,
        }
        candidate = {
            "commit": "c" * 40,
            "artifact_sha256": "c" * 64,
            "config_sha256": "d" * 64,
        }
        journal = policy.Journal(database, stable)
        journal.apply_intent(
            "stage-1",
            {
                "kind": "stage",
                "actor": "operator-a",
                "release": candidate,
                "basis_points": 100,
            },
            100,
        )
        snapshot = audit.audit_snapshot(database, stable, 400)
        data = audit.canonical(snapshot)
        self.snapshot.write_bytes(data)
        self.snapshot.chmod(0o600)
        self.snapshot_sha = hashlib.sha256(data).hexdigest()
        subprocess.run(
            [
                "openssl",
                "genpkey",
                "-algorithm",
                "ED25519",
                "-out",
                str(self.private_key),
            ],
            check=True,
            capture_output=True,
            timeout=5,
        )
        subprocess.run(
            [
                "openssl",
                "pkey",
                "-in",
                str(self.private_key),
                "-pubout",
                "-out",
                str(self.public_key),
            ],
            check=True,
            capture_output=True,
            timeout=5,
        )
        public_der = subprocess.run(
            [
                "openssl",
                "pkey",
                "-pubin",
                "-in",
                str(self.public_key),
                "-outform",
                "DER",
            ],
            check=True,
            capture_output=True,
            timeout=5,
        ).stdout
        self.reviewer_sha = hashlib.sha256(public_der).hexdigest()
        message = audit.signature_message(self.snapshot_sha, 400)
        self.message.write_bytes(message)
        self.message.chmod(0o600)
        subprocess.run(
            [
                "openssl",
                "pkeyutl",
                "-sign",
                "-inkey",
                str(self.private_key),
                "-rawin",
                "-in",
                str(self.message),
                "-out",
                str(self.signature),
            ],
            check=True,
            capture_output=True,
            timeout=5,
        )
        self.signature.chmod(0o600)
        self.public_key.chmod(0o644)

    def _create_credentials(self):
        value = {
            "version": 1,
            "access_key_id": ACCESS_KEY,
            "secret_access_key": SECRET_KEY,
            "session_token": "session-token-0123456789",
        }
        self.credentials.write_bytes(audit.canonical(value))
        self.credentials.chmod(0o600)
        self.ca = self.endpoint_fixture.ca

    def args(self, *, endpoint=None, receipt=None, retention_days=365, **overrides):
        values = {
            "snapshot": self.snapshot,
            "snapshot_sha256": self.snapshot_sha,
            "public_key": self.public_key,
            "reviewer_key_sha256": self.reviewer_sha,
            "signature": self.signature,
            "credentials_file": self.credentials,
            "endpoint": endpoint or self.endpoint_fixture.url,
            "region": REGION,
            "bucket": BUCKET,
            "namespace": "production",
            "retention_days": retention_days,
            "ca_file": self.ca,
            "ca_sha256": hashlib.sha256(self.ca.read_bytes()).hexdigest(),
            "receipt": receipt or self.receipt,
        }
        values.update(overrides)
        return type("Args", (), values)()

    def archive(self, **kwargs):
        return archive.archive_command(self.args(**kwargs), now=NOW)

    def test_archive_uploads_compliance_object_and_verifies_exact_version_readback(
        self,
    ):
        receipt = self.archive()
        self.assertTrue(receipt["external_durability_verified"])
        self.assertTrue(receipt["readback_verified"])
        self.assertTrue(receipt["uploaded"])
        self.assertFalse(receipt["deployment_authorized"])
        self.assertEqual(receipt["object_lock_mode"], "COMPLIANCE")
        self.assertEqual(receipt["version_id"], "version-0001")
        self.assertEqual(self.endpoint_fixture.mode, "COMPLIANCE")
        self.assertEqual(self.endpoint_fixture.put_attempts, 1)
        self.assertTrue(self.endpoint_fixture.authorization_headers)
        self.assertTrue(
            all(
                value.startswith("AWS4-HMAC-SHA256 ")
                for value in self.endpoint_fixture.authorization_headers
            )
        )
        self.assertEqual(json.loads(self.receipt.read_bytes()), receipt)

    def test_repeating_same_archive_is_idempotent_and_never_overwrites(self):
        first = self.archive()
        second = self.archive(receipt=self.root / "retention-receipt-2.json")
        self.assertTrue(first["uploaded"])
        self.assertFalse(second["uploaded"])
        self.assertEqual(first["archive_sha256"], second["archive_sha256"])
        self.assertEqual(first["version_id"], second["version_id"])
        self.assertEqual(self.endpoint_fixture.put_attempts, 2)

    def test_idempotent_archive_must_already_meet_the_requested_retention_period(self):
        first = self.archive(retention_days=365)
        self.assertTrue(first["uploaded"])
        with self.assertRaisesRegex(ValueError, "retention is shorter than requested"):
            self.archive(
                receipt=self.root / "longer-retention.json",
                retention_days=3650,
            )
        self.assertEqual(self.endpoint_fixture.put_attempts, 2)
        self.assertFalse((self.root / "longer-retention.json").exists())

    def test_bucket_must_have_object_lock_and_versioning_before_any_write(self):
        self.endpoint_fixture.lock_enabled = False
        with self.assertRaisesRegex(ValueError, "Object Lock enabled"):
            self.archive()
        self.assertEqual(self.endpoint_fixture.put_attempts, 0)
        self.endpoint_fixture.lock_enabled = True
        self.endpoint_fixture.versioning_enabled = False
        with self.assertRaisesRegex(ValueError, "versioning is not enabled"):
            self.archive(receipt=self.root / "retention-2.json")
        self.assertEqual(self.endpoint_fixture.put_attempts, 0)

    def test_compliance_mode_and_requested_retention_are_verified(self):
        self.endpoint_fixture.mode_override = "GOVERNANCE"
        with self.assertRaisesRegex(ValueError, "COMPLIANCE"):
            self.archive()
        self.endpoint_fixture.object_body = None
        self.endpoint_fixture.version_id = None
        self.endpoint_fixture.mode_override = None
        self.endpoint_fixture.retention_override = "2026-12-08T00:01:00.000Z"
        with self.assertRaisesRegex(ValueError, "shorter than requested"):
            self.archive(receipt=self.root / "retention-2.json", retention_days=3650)

    def test_readback_mismatch_fails_closed(self):
        self.endpoint_fixture.tamper_after_head = True
        with self.assertRaisesRegex(ValueError, "readback"):
            self.archive()

    def test_conditional_write_is_required_and_redirect_is_not_followed(self):
        self.endpoint_fixture.redirect = True
        with self.assertRaisesRegex(ValueError, "HTTP 307"):
            self.archive()
        self.assertEqual(self.endpoint_fixture.put_attempts, 0)

    def test_invalid_endpoint_bucket_and_retention_are_refused(self):
        for endpoint in (
            "http://s3.example.invalid",
            "https://user:secret@s3.example.invalid",
            "https://s3.example.invalid/path",
            "https://s3.example.invalid?region=us-east-1",
        ):
            with self.subTest(endpoint=endpoint), self.assertRaises(ValueError):
                archive.validate_endpoint(endpoint)
        for bucket in ("BadBucket", "ab", "a..b", "192.168.0.1", "bucket.-name"):
            with self.subTest(bucket=bucket), self.assertRaises(ValueError):
                archive.validate_bucket(bucket)
        with self.assertRaisesRegex(ValueError, "retention days"):
            self.archive(retention_days=0)

    def test_put_without_version_id_is_not_reported_as_durable(self):
        self.endpoint_fixture.omit_version_id = True
        with self.assertRaisesRegex(ValueError, "version ID"):
            self.archive()
        self.assertFalse(self.receipt.exists())

    def test_remote_server_hostname_must_match_certificate(self):
        endpoint = self.endpoint_fixture.url.replace("127.0.0.1", "localhost")
        client = archive.S3Client(
            endpoint,
            REGION,
            self.credentials,
            ca_file=self.ca,
            ca_sha256=hashlib.sha256(self.ca.read_bytes()).hexdigest(),
        )
        with self.assertRaisesRegex(ValueError, "S3 GET request failed"):
            client.require_object_lock(BUCKET)

    def test_wrong_reviewer_key_fingerprint_refuses_before_network(self):
        with self.assertRaisesRegex(ValueError, "fingerprint mismatch"):
            self.archive(reviewer_key_sha256="f" * 64)
        self.assertEqual(self.endpoint_fixture.authorization_headers, [])
        self.assertEqual(self.endpoint_fixture.put_attempts, 0)

    def test_custom_ca_requires_exact_pin_and_server_name_verification(self):
        with self.assertRaisesRegex(ValueError, "digest"):
            archive.S3Client(
                self.endpoint_fixture.url,
                REGION,
                self.credentials,
                ca_file=self.ca,
                ca_sha256="0" * 64,
            )
        wrong_ca = self.root / "wrong-ca.pem"
        wrong_ca.write_bytes(self.endpoint_fixture.server_cert.read_bytes())
        wrong_ca.chmod(0o600)
        wrong_pin = hashlib.sha256(wrong_ca.read_bytes()).hexdigest()
        with self.assertRaisesRegex(ValueError, "HTTPError|S3 GET|S3 bucket"):
            client = archive.S3Client(
                self.endpoint_fixture.url.replace("127.0.0.1", "localhost"),
                REGION,
                self.credentials,
                ca_file=wrong_ca,
                ca_sha256=wrong_pin,
            )
            client.require_object_lock(BUCKET)

    def test_credentials_must_be_private_canonical_and_single_linked(self):
        unsafe = self.root / "unsafe-creds.json"
        unsafe.write_bytes(self.credentials.read_bytes())
        unsafe.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "permissions"):
            archive.credentials(unsafe)
        unsafe.chmod(0o600)
        alias = self.root / "creds-alias.json"
        os.link(unsafe, alias)
        with self.assertRaisesRegex(ValueError, "singly linked"):
            archive.credentials(unsafe)
        alias.unlink()
        unsafe.write_text('{"version":1,"version":1}')
        with self.assertRaises(ValueError):
            archive.credentials(unsafe)

    def test_public_key_may_be_public_but_secret_key_and_receipt_remain_private(self):
        data = archive.read_private_file(
            self.public_key, audit.MAX_PUBLIC_KEY, "reviewer public key", private=False
        )
        self.assertTrue(data.startswith(b"-----BEGIN PUBLIC KEY-----"))
        self.assertEqual(self.receipt.exists(), False)


if __name__ == "__main__":
    unittest.main()
