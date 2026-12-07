"""Recovery evidence retention does not turn process success into authority."""
import copy
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import bundle_futures_demo_evidence as storage
import bundle_futures_demo_recovery as b
import review_futures_demo_operator as r
import review_futures_demo_recovery as v
from test_review_futures_demo_operator import encoded
from test_review_futures_demo_recovery import fixture, scoped_fixture


class RecoveryBundleTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.args, self.plan, self.local, self.audit = fixture()
        self.args.output = self.root / "private recovery evidence"
        self.args.bundle = self.args.output
        self.args.plan = self.write("plan", self.plan)
        self.args.inspection = self.write("inspection", encoded(self.local))
        self.args.audit = self.write("audit", encoded(self.audit))
        for key in b.RECEIPTS:
            setattr(self.args, key + "_missing", False)
            setattr(self.args, key + "_sha256", r.sha(getattr(self.args, key).read_bytes()))

    def write(self, name, data):
        path = self.root / name
        path.write_bytes(data)
        path.chmod(0o600)
        return path

    def set_bytes(self, name, data):
        path = getattr(self.args, name)
        path.write_bytes(data)
        setattr(self.args, name + "_sha256", r.sha(data))

    def missing(self, name, status=1):
        setattr(self.args, name + "_missing", True)
        setattr(self.args, name + "_sha256", None)
        setattr(self.args, name + "_exit_code", status)
        setattr(self.args, name, None)

    def capture(self):
        result = b.capture(self.args)
        self.args.manifest_sha256 = result["manifest_sha256"]
        return result

    def assert_no_authority(self, value):
        for key in b.FIELDS - {"bundle_version", "selection", "local_review",
                              "local_evidence_status", "original_owner_inspection_required"}:
            self.assertIs(value[key], False)
        self.assertIs(value["original_owner_inspection_required"], True)

    def test_complete_success_roundtrip_with_exact_private_bytes(self):
        captured = self.capture()
        self.assertEqual(captured["local_evidence_status"], "local_consistent")
        self.assertEqual(captured, b.verify(self.args))
        self.assert_no_authority(captured)
        self.assertEqual(captured["local_review"]["uncommitted_fill_count"], 1)
        self.assertEqual(set(os.listdir(self.args.output)), {
            b.PLAN, b.INSPECTION, b.AUDIT, b.MANIFEST})
        self.assertEqual(stat.S_IMODE(self.args.output.stat().st_mode), 0o700)
        for name, file in (("plan", b.PLAN), *b.RECEIPTS.items()):
            path = self.args.output / file
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertEqual(path.read_bytes(), getattr(self.args, name).read_bytes())
        self.assertNotIn("observed_account", captured["local_review"])

    def test_nested_history_receipt_bundle_roundtrip(self):
        _, _, _, _, history = scoped_fixture()
        self.set_bytes("audit", encoded(history))
        result = self.capture()
        self.assertEqual(result["local_evidence_status"], "local_consistent")
        self.assertEqual(result, b.verify(self.args))
        self.assert_no_authority(result)
        review = result["local_review"]
        self.assertEqual(review["review_version"], v.SCOPED_VERSION)
        self.assertEqual(review["audit_scope"], "audit-recovery-history")
        self.assertEqual(review["audit_sha256"], self.args.audit_sha256)
        self.assertIs(review["bounded_receipt_consistency"][
            "order_history_receipt_locally_consistent"], True)
        self.assertEqual((self.args.output / b.AUDIT).read_bytes(), encoded(history))

    def test_nested_income_receipt_bundle_roundtrip(self):
        _, _, _, income, _ = scoped_fixture()
        self.set_bytes("audit", encoded(income))
        result = self.capture()
        self.assertEqual(result["local_evidence_status"], "local_consistent")
        self.assertEqual(result, b.verify(self.args))
        self.assert_no_authority(result)
        review = result["local_review"]
        self.assertEqual(review["audit_scope"], "audit-recovery-income")
        self.assertIs(review["bounded_receipt_consistency"][
            "order_history_receipt_locally_consistent"], False)

    def test_nested_inconsistent_history_preserved_without_positive_review(self):
        _, _, _, _, history = scoped_fixture()
        history["order_history_observation"]["orders"][0]["exchange_trade_ids"] = [999]
        self.set_bytes("audit", encoded(history))
        result = self.capture()
        self.assertEqual(result["local_evidence_status"], "receipt_unusable")
        self.assertIsNone(result["local_review"])
        self.assertEqual(result, b.verify(self.args))
        self.assert_no_authority(result)
        self.assertEqual((self.args.output / b.AUDIT).read_bytes(), encoded(history))

    def test_nested_success_receipt_with_failed_exit_not_admitted(self):
        _, _, _, _, history = scoped_fixture()
        self.set_bytes("audit", encoded(history))
        self.args.audit_exit_code = 1
        result = self.capture()
        self.assertEqual(result["local_evidence_status"], "process_failed")
        self.assertIsNone(result["local_review"])
        self.assertEqual(result, b.verify(self.args))
        self.assert_no_authority(result)

    def test_each_receipt_can_be_explicitly_missing(self):
        for missing in b.RECEIPTS:
            with self.subTest(missing=missing):
                args = copy.copy(self.args)
                self.missing(missing)
                self.args.output = self.root / ("bundle-" + missing)
                self.args.bundle = self.args.output
                value = self.capture()
                self.assertEqual(value["local_evidence_status"], "receipt_missing")
                self.assertIsNone(value["local_review"])
                self.assertFalse((self.args.output / b.RECEIPTS[missing]).exists())
                self.assertEqual(value, b.verify(self.args))
                self.assert_no_authority(value)
                self.args = args

    def test_both_missing_and_zero_exit_still_not_consistent(self):
        self.missing("inspection", 0)
        self.missing("audit", 0)
        value = self.capture()
        self.assertEqual(value["local_evidence_status"], "receipt_missing")
        self.assertEqual(set(os.listdir(self.args.output)), {b.PLAN, b.MANIFEST})
        self.assertEqual(b.verify(self.args), value)

    def test_failed_process_retains_exact_output(self):
        self.args.audit_exit_code = 7
        value = self.capture()
        self.assertEqual(value["local_evidence_status"], "process_failed")
        self.assertEqual(value["selection"]["audit"]["observed_exit_code"], 7)
        self.assertIsNone(value["local_review"])
        self.assertEqual(b.verify(self.args), value)
        self.assert_no_authority(value)

    def test_empty_receipt_distinct_from_missing(self):
        self.set_bytes("audit", b"")
        value = self.capture()
        self.assertEqual(value["local_evidence_status"], "receipt_unusable")
        self.assertEqual(value["selection"]["audit"]["bytes"], 0)
        self.assertIs(value["selection"]["audit"]["missing"], False)
        self.assertEqual((self.args.output / b.AUDIT).read_bytes(), b"")
        self.assertEqual(b.verify(self.args), value)

    def test_invalid_report_retained_without_positive_review(self):
        self.audit["resume_authorized"] = True
        self.set_bytes("audit", encoded(self.audit))
        value = self.capture()
        self.assertEqual(value["local_evidence_status"], "receipt_unusable")
        self.assertEqual(b.verify(self.args), value)
        self.assert_no_authority(value)

    def test_invalid_selected_plan_never_creates_directory(self):
        for key in ("owner_sha256", "runtime_database_sha256", "plan_sha256"):
            old = getattr(self.args, key)
            setattr(self.args, key, "f" * 64)
            with self.assertRaises(r.Refusal):
                self.capture()
            self.assertFalse(self.args.output.exists())
            setattr(self.args, key, old)

    def test_receipt_selection_requires_explicit_path_pin_and_status(self):
        original = copy.copy(self.args)
        for key, value in (("audit_missing", True), ("audit_sha256", None),
                           ("audit", None), ("audit_exit_code", True),
                           ("audit_exit_code", 256)):
            with self.subTest(key=key):
                self.args = copy.copy(original)
                setattr(self.args, key, value)
                with self.assertRaises(r.Refusal):
                    self.capture()
                self.assertFalse(self.args.output.exists())

    def test_pin_mismatch_before_destination_creation(self):
        self.args.audit.write_bytes(b"foreign bytes")
        with self.assertRaisesRegex(r.Refusal, "SHA-256 mismatch"):
            self.capture()
        self.assertFalse(self.args.output.exists())

    def test_unprivate_and_linked_receipts_refused(self):
        self.args.audit.chmod(0o644)
        with self.assertRaises(r.Refusal):
            self.capture()
        self.args.audit.chmod(0o600)
        link = self.root / "hard"
        os.link(self.args.audit, link)
        with self.assertRaises(r.Refusal):
            self.capture()
        link.unlink()
        link.symlink_to(self.args.audit)
        self.args.audit = link
        with self.assertRaises(r.Refusal):
            self.capture()
        self.assertFalse(self.args.output.exists())

    def test_no_existing_bundle_overwrite(self):
        value = self.capture()
        before = (self.args.output / b.MANIFEST).read_bytes()
        with self.assertRaises(FileExistsError):
            self.capture()
        self.assertEqual((self.args.output / b.MANIFEST).read_bytes(), before)
        self.assertEqual(b.verify(self.args), value)

    def test_interrupted_capture_has_no_completion_manifest(self):
        original = storage.write_member

        def interrupted(directory, name, data):
            if name == b.AUDIT:
                raise OSError("fixture interruption")
            original(directory, name, data)

        with patch.object(storage, "write_member", side_effect=interrupted):
            with self.assertRaises(OSError):
                self.capture()
        self.assertFalse((self.args.output / b.MANIFEST).exists())
        self.args.manifest_sha256 = "f" * 64
        with self.assertRaises(r.Refusal):
            b.verify(self.args)

    def test_extra_and_absent_members_refused(self):
        self.capture()
        extra = self.args.output / "foreign"
        extra.write_bytes(b"")
        with self.assertRaisesRegex(r.Refusal, "bundle member"):
            b.verify(self.args)
        extra.unlink()
        (self.args.output / b.AUDIT).unlink()
        with self.assertRaisesRegex(r.Refusal, "bundle member"):
            b.verify(self.args)

    def test_bundle_member_and_directory_permissions(self):
        self.capture()
        member = self.args.output / b.AUDIT
        member.chmod(0o644)
        with self.assertRaises(r.Refusal):
            b.verify(self.args)
        member.chmod(0o600)
        self.args.output.chmod(0o755)
        with self.assertRaises(r.Refusal):
            b.verify(self.args)

    def test_external_pins_and_status_are_not_adopted(self):
        self.capture()
        for key, value in (("audit_exit_code", 2), ("epoch", 8),
                           ("session_id", self.local["orders"][0]["client_order_id"]),
                           ("manifest_sha256", "f" * 64),
                           ("audit_sha256", "f" * 64)):
            old = getattr(self.args, key)
            setattr(self.args, key, value)
            with self.assertRaises(r.Refusal):
                b.verify(self.args)
            setattr(self.args, key, old)

    def test_rewritten_manifest_never_selects_its_own_authority(self):
        self.capture()
        path = self.args.output / b.MANIFEST
        original = path.read_bytes()
        manifest = json.loads(original)
        manifest["resume_authorized"] = True
        path.write_bytes(storage.encoded(manifest))
        self.args.manifest_sha256 = r.sha(path.read_bytes())
        with self.assertRaisesRegex(r.Refusal, "manifest review mismatch"):
            b.verify(self.args)
        path.write_bytes(original + b" ")
        self.args.manifest_sha256 = r.sha(path.read_bytes())
        with self.assertRaisesRegex(r.Refusal, "noncanonical"):
            b.verify(self.args)

    def test_cli_capture_and_independent_verify(self):
        common = []
        for key in ("product", "plan_sha256", "owner_sha256", "runtime_database_sha256",
                    "epoch", "session_id", "inspection_sha256", "audit_sha256",
                    "inspection_exit_code", "audit_exit_code"):
            common += ["--" + key.replace("_", "-"), str(getattr(self.args, key))]
        prefix = [sys.executable, "-B", str(Path(b.__file__).resolve())]
        result = subprocess.run(prefix + ["capture", "--plan", str(self.args.plan),
            "--inspection", str(self.args.inspection), "--audit", str(self.args.audit),
            "--output", str(self.args.output), *common], capture_output=True, check=True)
        value = json.loads(result.stdout)
        verified = subprocess.run(prefix + ["verify", "--bundle", str(self.args.output),
            "--manifest-sha256", value["manifest_sha256"], *common],
            capture_output=True, check=True)
        self.assertEqual(result.stdout, verified.stdout)


if __name__ == "__main__":
    unittest.main()
