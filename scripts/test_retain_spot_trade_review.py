"""Independent selected archive replay and real disposable TLS/SigV4 tests."""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import attest_spot_trade_review as signed
import canary_audit as audit
import retain_spot_trade_review as tool
import retain_submission_refusals as refusal_retention
import review_spot_trade_identities as identity
from test_review_spot_trade_identities import Fixture
from test_spot_partitioned_capture import partition_fixture
import test_canary_audit_s3 as s3_fixture


class RetentionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.captures = self.root / "captures"
        self.captures.mkdir()
        self.remote = s3_fixture.S3Fixture(self.root / "tls")
        self.addCleanup(self.remote.close)
        credentials = self.root / "credentials"
        credentials.write_bytes(audit.canonical({
            "version": 1, "access_key_id": s3_fixture.ACCESS_KEY,
            "secret_access_key": s3_fixture.SECRET_KEY,
            "session_token": "session-token-0123456789",
        }))
        credentials.chmod(0o600)
        self.private = self.root / "private.pem"
        self.public = self.root / "public.pem"
        self.signature = self.root / "signature.bin"
        self.message = self.root / "message.bin"
        self.openssl("genpkey", "-algorithm", "ED25519", "-out", self.private)
        self.openssl("pkey", "-in", self.private, "-pubout", "-out", self.public)
        der = self.openssl("pkey", "-pubin", "-in", self.public, "-outform", "DER")
        self.args = argparse.Namespace(
            endpoint=self.remote.url, region=s3_fixture.REGION, bucket=s3_fixture.BUCKET,
            namespace="test", credentials_file=credentials, ca_file=self.remote.ca,
            ca_sha256=self.sha(self.remote.ca.read_bytes()),
            retain_until=(datetime.now(timezone.utc) + timedelta(days=3)).replace(microsecond=0).isoformat(),
            capture_dir=self.captures, public_key=self.public, signature=self.signature,
            signer_key_sha256=self.sha(der), receipt=self.root / "retained.json",
        )
        fixture = Fixture()
        fixture.pages["BTCUSDT"][0]["price"] = "101"
        fixture.report["report"]["value"]["snapshot_reconciled"] = False
        fixture.report["report"]["value"]["snapshot_exceptions"] = [
            {"code": "persisted_reservation_breach"}]
        self.select(*fixture.encode_all())

    @staticmethod
    def sha(raw):
        return hashlib.sha256(raw).hexdigest()

    @staticmethod
    def openssl(*args):
        return subprocess.run(["openssl", *map(str, args)], check=True,
                              capture_output=True, timeout=5).stdout

    def select(self, selection, report, evidence, manifest, pages):
        for path in self.captures.iterdir():
            path.unlink()
        receipt = audit.canonical(identity.compare(
            selection, report, evidence, manifest, lambda key, _: pages[key]))
        for name, data in zip(tool.PINNED, (selection, report, evidence, manifest, receipt)):
            path = self.root / (name + ".json")
            path.write_bytes(data)
            setattr(self.args, name, path)
            setattr(self.args, name + "_sha256", self.sha(data))
        for key, data in pages.items():
            (self.captures / (key + ".json")).write_bytes(data)
        statement = signed.statement(selection, report, evidence, manifest, receipt,
                                     lambda key, _: pages[key])
        self.message.write_bytes(signed.message(statement))
        self.openssl("pkeyutl", "-sign", "-rawin", "-inkey", self.private,
                     "-in", self.message, "-out", self.signature)
        self.raw = tool.build_archive(self.args)
        self.args.archive_sha256 = self.sha(self.raw)
        self.remote.object_path = "/" + self.args.bucket + "/" + tool.object_key(
            self.args, self.args.archive_sha256)

    def upload(self):
        result = tool.archive(self.args)
        self.assertEqual(self.remote.object_body, self.raw)
        self.assertEqual(result["archive_sha256"], self.args.archive_sha256)
        self.args.version_id = result["version_id"]
        return result

    def receiver(self, **changes):
        values = {k: v for k, v in vars(self.args).items()
                  if k not in (*tool.PARTS, "capture_dir", "receipt")}
        return argparse.Namespace(**(values | {"receipt": self.root / "received.json"} | changes))

    def forget_sources(self):
        for name in tool.PARTS:
            getattr(self.args, name).unlink()
        self.private.unlink()
        self.message.unlink()
        shutil.rmtree(self.captures)

    def assert_limits(self, result):
        for key in ("independent_custody_attested", "cross_account_replication_attested",
                    "database_replayed", "venue_source_authenticity_verified",
                    "venue_coverage_verified", "external_exchange_reconciled",
                    "regulatory_certification", "production_qualified", "trading_authorized"):
            self.assertIs(result[key], False)
        self.assertTrue(result["signature_verified"])
        self.assertTrue(result["exact_version_readback_verified"])
        self.assertTrue(result["statement"]["review_replayed"])

    def test_actual_https_retrieval_without_source_preserves_difference_and_exception(self):
        uploaded = self.upload()
        self.assertTrue(uploaded["uploaded"])
        self.assertEqual(uploaded["statement"]["changed_count"], 1)
        self.assertEqual(uploaded["statement"]["oms_reported_exit_code"], 2)
        self.assertFalse(uploaded["statement"]["selected_trade_identity_match"])
        self.forget_sources()
        received = tool.retrieve(self.receiver())
        self.assertEqual(received["statement"], uploaded["statement"])
        self.assertEqual(received["version_id"], uploaded["version_id"])
        self.assertFalse(received["uploaded"])
        self.assertEqual(self.remote.head_queries, [{"versionId": uploaded["version_id"]}] * 2)
        self.assertEqual(self.remote.put_attempts, 1)
        self.assertEqual(self.receiver().receipt.stat().st_mode & 0o777, 0o600)
        self.assert_limits(received)

    def test_actual_partitioned_capture_roundtrip_and_exact_pages(self):
        a, b, e, m, pages, _ = partition_fixture()
        self.select(a, b, e, audit.canonical(m), pages)
        archive = audit.parse(self.raw, tool.MAX_ARCHIVE)
        self.assertEqual(set(archive["captures"]), set(pages))
        self.assertEqual(len(pages), 3)
        for key, data in pages.items():
            self.assertEqual(refusal_retention.decoded(archive["captures"][key], len(data)), data)
        uploaded = self.upload()
        self.assertTrue(uploaded["statement"]["selected_trade_identity_match"])
        self.forget_sources()
        result = tool.retrieve(self.receiver())
        self.assertEqual(result["statement"]["captures"], uploaded["statement"]["captures"])
        self.assertEqual(result["statement"]["matched_count"], 3)
        self.assert_limits(result)

    def test_conditional_collision_accepts_only_exact_retained_version(self):
        first = self.upload()
        self.args.receipt = self.root / "retry.json"
        second = self.upload()
        self.assertFalse(second["uploaded"])
        self.assertEqual(second["version_id"], first["version_id"])
        self.assertEqual(self.remote.put_attempts, 2)

    def test_each_independent_pin_is_checked_before_network(self):
        for name in (*[part + "_sha256" for part in tool.PINNED], "signer_key_sha256"):
            original = getattr(self.args, name)
            setattr(self.args, name, "f" * 64)
            with self.subTest(name=name), self.assertRaises(ValueError):
                tool.archive(self.args)
            setattr(self.args, name, original)
        self.signature.write_bytes(bytes(64))
        with self.assertRaises(ValueError):
            tool.archive(self.args)
        self.assertEqual(self.remote.put_attempts, 0)
        self.assertFalse(self.args.receipt.exists())

    def test_selected_capture_changed_missing_or_symlink_refuses_before_write(self):
        page = next(iter(self.captures.iterdir()))
        original = page.read_bytes()
        page.write_bytes(original + b" ")
        with self.assertRaises(ValueError):
            tool.archive(self.args)
        page.unlink()
        with self.assertRaises(OSError):
            tool.archive(self.args)
        other = self.root / "page.json"
        other.write_bytes(original)
        page.symlink_to(other)
        with self.assertRaises((ValueError, OSError)):
            tool.archive(self.args)
        self.assertEqual(self.remote.put_attempts, 0)

    def test_parser_refuses_rehashed_tampered_or_unselected_preimages(self):
        original = audit.parse(self.raw, tool.MAX_ARCHIVE)
        key = next(iter(original["captures"]))
        alternatives = [
            original | {"schema_version": True},
            original | {"kind": refusal_retention.KIND},
            original | {"extra": True},
            original | {"captures": {}},
            original | {"captures": {k: v for k, v in original["captures"].items() if k != key}},
            original | {"captures": original["captures"] | {"UNSELECTED": original["captures"][key]}},
            original | {"captures": original["captures"] | {"../outside": original["captures"][key]}},
            original | {"captures": original["captures"] | {key: refusal_retention.encoded(b"[]")}},
            original | {"preimages": original["preimages"] | {"signature": refusal_retention.encoded(bytes(64))}},
            original | {"preimages": original["preimages"] | {"review": "!!!!"}},
            original | {"preimages": original["preimages"] | {"report": ""}},
        ]
        for index, value in enumerate(alternatives):
            raw = audit.canonical(value)
            with self.subTest(index=index), self.assertRaises(ValueError):
                tool.verify_archive(raw, self.receiver(archive_sha256=self.sha(raw)))
        for raw in (self.raw + b" ", b'{"schema_version":1,"schema_version":1}'):
            with self.assertRaises(ValueError):
                tool.verify_archive(raw, self.receiver(archive_sha256=self.sha(raw)))

    def test_reformatted_receipt_even_with_new_independent_pin_needs_new_signature(self):
        value = audit.parse(self.raw, tool.MAX_ARCHIVE)
        revised = self.args.review.read_bytes() + b"\n"
        value["preimages"]["review"] = refusal_retention.encoded(revised)
        raw = audit.canonical(value)
        with self.assertRaisesRegex(ValueError, "signature verification failed"):
            tool.verify_archive(raw, self.receiver(archive_sha256=self.sha(raw),
                                                  review_sha256=self.sha(revised)))

    def test_combined_budget_refuses_both_producer_and_receiver(self):
        with patch.object(tool, "MAX_PREIMAGES", 1):
            with self.assertRaisesRegex(ValueError, "combined archive"):
                tool.archive(self.args)
            with self.assertRaisesRegex(ValueError, "combined archive"):
                tool.verify_archive(self.raw, self.receiver())
        self.assertEqual(self.remote.put_attempts, 0)

    def test_wrong_version_pin_and_remote_body_tampering(self):
        self.upload()
        for version in ("", "null", "version-other", "x" * 1025, "x\n"):
            with self.subTest(version=version), self.assertRaises(ValueError):
                tool.retrieve(self.receiver(version_id=version))
        self.remote.tamper_after_head = True
        with self.assertRaises(ValueError):
            tool.retrieve(self.receiver())
        self.assertFalse(self.receiver().receipt.exists())

    def test_object_lock_versioning_and_retention_mandatory(self):
        for attr in ("lock_enabled", "versioning_enabled"):
            setattr(self.remote, attr, False)
            with self.subTest(attr=attr), self.assertRaises(ValueError):
                tool.archive(self.args)
            setattr(self.remote, attr, True)
        self.assertEqual(self.remote.put_attempts, 0)
        self.remote.mode_override = "GOVERNANCE"
        with self.assertRaises(ValueError):
            tool.archive(self.args)
        self.assertFalse(self.args.receipt.exists())

    def test_receiver_rechecks_all_independent_pins(self):
        self.upload()
        for name in (*[part + "_sha256" for part in tool.PINNED], "signer_key_sha256"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                tool.retrieve(self.receiver(**{name: "f" * 64}))
        self.assertFalse(self.receiver().receipt.exists())

    def test_cli_archive_and_retrieve_exact_version_exclusive_output(self):
        def command(args):
            result = [sys.executable, "-B", str(Path(tool.__file__))]
            for name in ("endpoint", "region", "bucket", "namespace", "retain_until",
                         "credentials_file", "receipt", "ca_file", "ca_sha256",
                         *[part + "_sha256" for part in tool.PINNED], "signer_key_sha256"):
                result.extend(["--" + name.replace("_", "-"), str(getattr(args, name))])
            return result
        create = command(self.args) + ["archive"]
        for name in (*tool.PARTS, "capture_dir"):
            create.extend(["--" + name.replace("_", "-"), str(getattr(self.args, name))])
        response = subprocess.run(create, capture_output=True, timeout=20)
        self.assertEqual(response.returncode, 0, response.stderr)
        uploaded = audit.parse(self.args.receipt.read_bytes(), tool.MAX_ARCHIVE)
        self.args.version_id = uploaded["version_id"]
        receiver = self.receiver()
        retrieve = command(receiver) + ["retrieve", "--archive-sha256",
                                        receiver.archive_sha256, "--version-id", receiver.version_id]
        self.forget_sources()
        response = subprocess.run(retrieve, capture_output=True, timeout=20)
        self.assertEqual(response.returncode, 0, response.stderr)
        before = receiver.receipt.read_bytes()
        response = subprocess.run(retrieve, capture_output=True, timeout=20)
        self.assertEqual(response.returncode, 1)
        self.assertEqual(receiver.receipt.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
