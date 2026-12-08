"""Actual loopback TLS/SigV4 retention and independent retrieval tests."""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import attest_execution_export as attestation
import canary_audit as audit
import canary_audit_s3 as s3
import retain_execution_export as tool
import test_attest_execution_export as evidence_fixture
import test_canary_audit_s3 as s3_fixture


class ExecutionRetentionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.fixture = s3_fixture.S3Fixture(self.root / "tls")
        self.addCleanup(self.fixture.close)
        selection = self.root / "selected.json"
        evidence = self.root / "evidence.json"
        selection.write_bytes(audit.canonical(evidence_fixture.selection()))
        evidence.write_bytes(audit.canonical(evidence_fixture.report()))
        self.private = self.root / "private.pem"
        public = self.root / "public.pem"
        signature = self.root / "signature.bin"
        subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", str(self.private)],
                       check=True, capture_output=True, timeout=5)
        public.write_bytes(subprocess.check_output(
            ["openssl", "pkey", "-in", str(self.private), "-pubout"], timeout=5))
        der = subprocess.check_output(
            ["openssl", "pkey", "-in", str(self.private), "-pubout", "-outform", "DER"], timeout=5)
        message = self.root / "message"
        message.write_bytes(attestation.message(attestation.validate_export(
            selection.read_bytes(), evidence.read_bytes())))
        subprocess.run(["openssl", "pkeyutl", "-sign", "-inkey", str(self.private),
                        "-rawin", "-in", str(message), "-out", str(signature)],
                       check=True, capture_output=True, timeout=5)
        credentials = self.root / "credentials"
        credentials.write_bytes(audit.canonical({
            "version": 1, "access_key_id": s3_fixture.ACCESS_KEY,
            "secret_access_key": s3_fixture.SECRET_KEY,
            "session_token": "session-token-0123456789",
        }))
        credentials.chmod(0o600)
        self.args = argparse.Namespace(
            endpoint=self.fixture.url, region=s3_fixture.REGION, bucket=s3_fixture.BUCKET,
            namespace="test", credentials_file=credentials, ca_file=self.fixture.ca,
            ca_sha256=self.sha(self.fixture.ca.read_bytes()),
            receipt=self.root / "receipt", selection=selection, report=evidence,
            public_key=public, signature=signature,
            selection_sha256=self.sha(selection.read_bytes()),
            report_sha256=self.sha(evidence.read_bytes()), signer_key_sha256=self.sha(der),
            retain_until=(datetime.now(timezone.utc)+timedelta(days=3)).replace(microsecond=0).isoformat(),
        )
        self.raw = tool.build_archive(self.args)
        self.digest = self.sha(self.raw)
        self.args.archive_sha256 = self.digest
        self.fixture.object_path = "/" + self.args.bucket + "/" + tool.object_key(self.args, self.digest)

    def select_report(self, window=None, reconciled=True, *, journal_pin=True):
        selected = evidence_fixture.selection(window)
        if not journal_pin:
            selected.pop("expected_journal_sha256")
        self.args.selection.write_bytes(audit.canonical(selected))
        self.args.report.write_bytes(audit.canonical(evidence_fixture.report(window, reconciled)))
        self.args.selection_sha256 = self.sha(self.args.selection.read_bytes())
        self.args.report_sha256 = self.sha(self.args.report.read_bytes())
        message = self.root / "message"
        message.write_bytes(attestation.message(attestation.validate_export(
            self.args.selection.read_bytes(), self.args.report.read_bytes())))
        subprocess.run(["openssl", "pkeyutl", "-sign", "-inkey", str(self.private),
                        "-rawin", "-in", str(message), "-out", str(self.args.signature)],
                       check=True, capture_output=True, timeout=5)

    def refresh_archive(self):
        self.raw = tool.build_archive(self.args)
        self.digest = self.sha(self.raw)
        self.args.archive_sha256 = self.digest
        self.fixture.object_path = "/" + self.args.bucket + "/" + tool.object_key(self.args, self.digest)

    def test_window_exception_retains_exact_nanoseconds_and_nonzero_status(self):
        self.select_report(evidence_fixture.WINDOW, False)
        self.refresh_archive()
        uploaded = self.archive()
        self.assertEqual(uploaded["report_kind"], "window")
        self.assertEqual(uploaded["window"], evidence_fixture.WINDOW)
        self.assertEqual(uploaded["reported_exit_code"], 2)
        self.assertEqual(uploaded["producer_schema_version"], 1)
        for source in (self.args.selection, self.args.report, self.args.public_key,
                       self.args.signature, self.private):
            source.unlink()
        retrieved = tool.retrieve(self.receiver())
        self.assertEqual(retrieved["window"], uploaded["window"])
        self.assertEqual(retrieved["reported_exit_code"], 2)
        self.assertFalse(retrieved["exchange_reconciliation_verified"])
        self.assertFalse(retrieved["deployment_authorized"])

    def test_complete_exception_does_not_become_reconciled(self):
        self.select_report(reconciled=False)
        self.refresh_archive()
        result = self.archive()
        self.assertEqual(result["report_kind"], "complete")
        self.assertIsNone(result["window"])
        self.assertEqual(result["reported_exit_code"], 2)

    def test_missing_independent_journal_pin_refuses_before_network(self):
        self.select_report(journal_pin=False)
        with self.assertRaisesRegex(ValueError, "selected journal digest"):
            tool.archive(self.args)
        self.assertFalse(self.args.receipt.exists())
        self.assertEqual(self.fixture.put_attempts, 0)

    def test_refusal_archive_domain_cannot_substitute_for_execution_report(self):
        value = audit.parse(self.raw, tool.MAX_ARCHIVE)
        value["kind"] = "signed_submission_refusal_archive"
        altered = audit.canonical(value)
        with self.assertRaises(ValueError):
            tool.verify_archive(altered, self.receiver(archive_sha256=self.sha(altered)))

    @staticmethod
    def sha(raw):
        return hashlib.sha256(raw).hexdigest()

    def archive(self):
        result = tool.archive(self.args)
        self.assertEqual(result["archive_sha256"], self.digest)
        self.assertEqual(self.fixture.object_body, self.raw)
        self.args.version_id = result["version_id"]
        return result

    def receiver(self, **changes):
        values = {k: v for k, v in vars(self.args).items()
                  if k not in ("selection", "report", "public_key", "signature", "receipt")}
        return argparse.Namespace(**(values | {"receipt": self.root / "retrieved"} | changes))

    def test_real_https_archive_and_exact_version_retrieval_without_source(self):
        uploaded = self.archive()
        self.assertTrue(uploaded["uploaded"])
        self.assertTrue(uploaded["signature_verified"])
        self.assertEqual(uploaded["snapshot_order_count"], 2)
        self.assertEqual(uploaded["report_kind"], "complete")
        self.assertEqual(uploaded["reported_exit_code"], 0)
        for path in (self.args.selection, self.args.report, self.args.public_key,
                     self.args.signature, self.private):
            path.unlink()
        remote = self.receiver()
        checked = tool.retrieve(remote)
        self.assertEqual(checked["archive_sha256"], uploaded["archive_sha256"])
        self.assertEqual(checked["version_id"], uploaded["version_id"])
        self.assertEqual(checked["snapshot_fill_count"], uploaded["snapshot_fill_count"])
        self.assertEqual(checked["signed_message_sha256"], uploaded["signed_message_sha256"])
        self.assertTrue(checked["exact_version_readback_verified"])
        for name in ("uploaded", "independent_custody_attested", "database_replayed",
                     "exchange_reconciliation_verified", "production_qualified", "trading_authorized"):
            self.assertFalse(checked[name])
        self.assertEqual(self.fixture.put_attempts, 1)
        self.assertEqual(self.fixture.head_queries, [{"versionId": uploaded["version_id"]}] * 2)
        self.assertEqual(remote.receipt.stat().st_mode & 0o777, 0o600)
        self.assertNotIn(b"PRIVATE KEY", self.raw)

    def test_archive_is_conditional_and_idempotent(self):
        first = self.archive()
        self.args.receipt = self.root / "retry"
        second = self.archive()
        self.assertFalse(second["uploaded"])
        self.assertEqual(second["version_id"], first["version_id"])
        self.assertEqual(self.fixture.put_attempts, 2)

    def test_pin_and_signature_refusal_precede_network(self):
        for field in ("selection_sha256", "report_sha256", "signer_key_sha256"):
            original = getattr(self.args, field)
            setattr(self.args, field, "f" * 64)
            with self.subTest(field=field), self.assertRaises(ValueError):
                tool.archive(self.args)
            setattr(self.args, field, original)
        self.args.signature.write_bytes(bytes(64))
        with self.assertRaises(ValueError):
            tool.archive(self.args)
        self.assertEqual(self.fixture.put_attempts, 0)
        self.assertFalse(self.args.receipt.exists())

    def test_object_lock_and_versioning_mandatory_before_write(self):
        for flag in ("lock_enabled", "versioning_enabled"):
            setattr(self.fixture, flag, False)
            with self.subTest(flag=flag), self.assertRaises(ValueError):
                tool.archive(self.args)
            setattr(self.fixture, flag, True)
        self.assertEqual(self.fixture.put_attempts, 0)

    def test_governance_or_short_retention_refuse(self):
        self.fixture.mode_override = "GOVERNANCE"
        with self.assertRaises(ValueError):
            tool.archive(self.args)
        self.assertFalse(self.args.receipt.exists())
        self.fixture.object_body = None
        self.fixture.mode_override = None
        self.fixture.retention_override = datetime.now(timezone.utc).isoformat()
        with self.assertRaises(ValueError):
            tool.archive(self.args)
        self.assertFalse(self.args.receipt.exists())

    def test_version_pin_mandatory_and_exact(self):
        self.archive()
        for version in ("", "null", "version-other", "x" * 1025, "x\n"):
            remote = self.receiver(version_id=version)
            with self.subTest(version=version), self.assertRaises(ValueError):
                tool.retrieve(remote)
            self.assertFalse(remote.receipt.exists())
        self.assertEqual(self.fixture.put_attempts, 1)

    def test_retrieval_detects_bad_readback_and_metadata(self):
        self.archive()
        remote = self.receiver()
        old = self.fixture.metadata_sha
        self.fixture.metadata_sha = "f" * 64
        with self.assertRaises(ValueError):
            tool.retrieve(remote)
        self.fixture.metadata_sha = old
        self.fixture.tamper_after_head = True
        with self.assertRaises(ValueError):
            tool.retrieve(remote)
        self.assertFalse(remote.receipt.exists())

    def test_retrieval_verifies_independent_selection_and_signer_pins(self):
        self.archive()
        for field in ("selection_sha256", "report_sha256", "signer_key_sha256"):
            remote = self.receiver(**{field: "f" * 64})
            with self.subTest(field=field), self.assertRaises(ValueError):
                tool.retrieve(remote)
            self.assertFalse(remote.receipt.exists())

    def test_archive_parser_refuses_malformed_or_rehashed_tampered_signature(self):
        value = audit.parse(self.raw, tool.MAX_ARCHIVE)
        for altered in (
            self.raw + b" ",
            audit.canonical(value | {"extra": True}),
            audit.canonical(value | {"schema_version": True}),
            audit.canonical(value | {"signature_base64": tool.encoded(bytes(64))}),
            audit.canonical(value | {"report_base64": "!!!!"}),
            audit.canonical(value | {"selection_base64": ""}),
        ):
            with self.assertRaises(ValueError):
                tool.verify_archive(altered, self.receiver(archive_sha256=self.sha(altered)))

    def test_expired_deadline_and_naive_clock_refuse_before_write(self):
        self.args.retain_until = datetime.now(timezone.utc).isoformat()
        with self.assertRaises(ValueError):
            tool.archive(self.args)
        with self.assertRaises(ValueError):
            tool.archive(self.args, now=datetime.now())
        self.args.retain_until = (datetime.now(timezone.utc) + timedelta(days=2)).replace(microsecond=1).isoformat()
        with self.assertRaises(ValueError):
            tool.archive(self.args)
        self.assertEqual(self.fixture.put_attempts, 0)

    def test_expiry_during_review_refuses_receipt(self):
        self.archive()
        original = s3.S3Client
        def factory(*args, **kwargs):
            client = original(*args, **kwargs)
            # Advance only the final review clock after signed requests.
            method = client.read_locked_version
            def read(*a, **kw):
                raw, retained = method(*a, **kw)
                client.clock = lambda: retained
                return raw, retained
            client.read_locked_version = read
            return client
        remote = self.receiver()
        with self.assertRaises(ValueError):
            tool.retrieve(remote, client_factory=factory)
        self.assertFalse(remote.receipt.exists())

    def test_archive_size_and_exclusive_output(self):
        with patch.object(tool, "MAX_ARCHIVE", len(self.raw)-1):
            with self.assertRaises(ValueError):
                tool.archive(self.args)
        self.assertEqual(self.fixture.put_attempts, 0)
        self.archive()
        before = self.args.receipt.read_bytes()
        with self.assertRaises(FileExistsError):
            tool.archive(self.args)
        self.assertEqual(self.args.receipt.read_bytes(), before)

    def test_cli_archive_and_retrieve(self):
        common = [sys.executable, "-B", str(Path(tool.__file__).resolve())]
        for name in ("endpoint", "region", "bucket", "namespace", "retain_until",
                     "selection_sha256", "report_sha256", "signer_key_sha256",
                     "credentials_file", "ca_file", "ca_sha256"):
            common += ["--" + name.replace("_", "-"), str(getattr(self.args, name))]
        cmd = common + ["--receipt", str(self.args.receipt), "archive"]
        for name in ("selection", "report", "public_key", "signature"):
            cmd += ["--" + name.replace("_", "-"), str(getattr(self.args, name))]
        subprocess.run(cmd, check=True, capture_output=True, timeout=20)
        result = json.loads(self.args.receipt.read_bytes())
        path = self.root / "cli-review"
        subprocess.run(common + ["--receipt", str(path), "retrieve",
                       "--archive-sha256", result["archive_sha256"],
                       "--version-id", result["version_id"]],
                       check=True, capture_output=True, timeout=20)
        self.assertEqual(json.loads(path.read_bytes())["signature_verified"], True)


if __name__ == "__main__":
    unittest.main()
