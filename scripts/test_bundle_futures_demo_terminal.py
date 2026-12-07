"""Terminal custody tests: exact private inputs and conservative outcomes."""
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
import bundle_futures_demo_terminal as custody
import review_futures_demo_operator as r
import test_review_futures_demo_terminal as fixture


class CustodyTests(unittest.TestCase):
    def setUp(self):
        original = fixture.TerminalTests()
        original.setUp()
        self.args = original.args
        self.plan = original.plan
        self.local = original.local_bytes
        self.audit = original.audit_bytes
        self.receipt = storage.encoded(original.receipt)
        self.post = storage.encoded(original.receipt["committed_inspection"])
        self.args.receipt_missing = False
        self.args.receipt_exit_unknown = False
        self.args.post_inspection_missing = False
        self.args.post_inspection_exit_unknown = False
        self.args.post_inspection_exit_code = 0
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.args.output = self.root / "bundle"
        self.args.bundle = self.args.output

    def sync(self):
        for name in ("receipt", "post_inspection"):
            data = self.receipt if name == "receipt" else self.post
            setattr(self.args, name + "_missing", data is None)
            setattr(self.args, name + "_sha256", None if data is None else r.sha(data))

    def summary(self):
        self.sync()
        return custody.summarize(self.args, self.plan, self.local, self.audit, self.receipt, self.post)

    def prepare(self):
        self.sync()
        inputs = {"plan": self.plan, "inspection": self.local, "audit": self.audit,
                  "receipt": self.receipt, "post_inspection": self.post}
        for name, raw in inputs.items():
            if raw is None:
                setattr(self.args, name, None)
            else:
                path = self.root / name
                path.write_bytes(raw)
                path.chmod(0o600)
                setattr(self.args, name, path)

    def capture(self):
        self.prepare()
        captured = custody.capture(self.args)
        self.args.manifest_sha256 = captured["manifest_sha256"]
        return captured

    def assert_denied(self, result):
        for key in custody.DENIED:
            self.assertIs(result[key], False, key)
        self.assertIs(result["original_owner_inspection_required"], True)
        self.assertIs(result["offline_custody_only"], True)

    def test_complete_exact_round_trip(self):
        captured = self.capture()
        self.assertEqual(captured["local_evidence_status"],
                         "receipt_and_post_inspection_locally_agree")
        self.assertEqual(captured["receipt_status"], "locally_consistent")
        self.assertEqual(captured["post_inspection_status"], "selected_terminal_projection_observed")
        self.assertEqual(captured, custody.verify(self.args))
        self.assert_denied(captured)
        self.assertEqual(stat.S_IMODE(self.args.bundle.stat().st_mode), 0o700)
        self.assertEqual(set(os.listdir(self.args.bundle)), custody.members(self.args))
        for name in custody.members(self.args):
            self.assertEqual(stat.S_IMODE((self.args.bundle / name).stat().st_mode), 0o600)
        self.assertEqual((self.args.bundle / custody.OPTIONAL["receipt"]).read_bytes(), self.receipt)
        self.assertEqual((self.args.bundle / custody.OPTIONAL["post_inspection"]).read_bytes(), self.post)
        with self.assertRaises(FileExistsError):
            custody.capture(self.args)

    def test_consistent_receipt_does_not_substitute_for_post_inspection(self):
        for raw, code, unknown, status in (
            (None, 1, False, "missing"), (b"", 0, False, "unusable"),
            (self.post, 1, False, "process_failed"), (self.post, None, True, "exit_unknown"),
        ):
            with self.subTest(status=status):
                self.post = raw
                self.args.post_inspection_exit_code = code
                self.args.post_inspection_exit_unknown = unknown
                result = self.summary()
                self.assertEqual(result["receipt_status"], "locally_consistent")
                self.assertEqual(result["post_inspection_status"], status)
                self.assertEqual(result["local_evidence_status"],
                                 "consistent_receipt_post_inspection_required")
                self.assert_denied(result)

    def test_failed_receipt_does_not_make_matching_post_inspection_commit_proof(self):
        for raw, code, unknown, status in (
            (None, 1, False, "missing"), (b"", 0, False, "unusable"),
            (self.receipt, 7, False, "process_failed"), (self.receipt, None, True, "exit_unknown"),
        ):
            with self.subTest(status=status):
                self.receipt = raw
                self.args.receipt_exit_code = code
                self.args.receipt_exit_unknown = unknown
                result = self.summary()
                self.assertEqual(result["receipt_status"], status)
                self.assertIsNone(result["receipt_review"])
                self.assertEqual(result["local_evidence_status"],
                                 "selected_projection_observed_receipt_unverified")
                self.assert_denied(result)

    def test_original_snapshot_does_not_authorize_retry(self):
        self.post = self.local
        result = self.summary()
        self.assertEqual(result["local_evidence_status"], "receipt_and_post_inspection_disagree")
        self.receipt = None
        self.args.receipt_exit_code = None
        self.args.receipt_exit_unknown = True
        result = self.summary()
        self.assertEqual(result["local_evidence_status"], "original_snapshot_observed_receipt_unverified")
        self.assert_denied(result)

    def test_same_semantic_suffix_with_other_fill_id_disagrees_with_receipt(self):
        after = r.decode_artifact(self.post)
        after["orders"][-1]["fills"][0]["fill_id"] = "03000000-0000-4000-8000-000000000099"
        self.post = storage.encoded(after)
        result = self.summary()
        self.assertEqual(result["post_inspection_status"], "selected_terminal_projection_observed")
        self.assertEqual(result["local_evidence_status"], "receipt_and_post_inspection_disagree")
        self.assert_denied(result)

    def test_foreign_marker_and_divergent_journal(self):
        original = r.decode_artifact(self.post)
        for mutation, status in (
            (lambda a: a.update(epoch=99), "unusable"),
            (lambda a: a.update(phase="idle"), "unusable"),
            (lambda a: a.update(pending_order="03000000-0000-4000-8000-000000000010"),
             "divergent_snapshot_observed"),
            (lambda a: a["orders"][0]["fills"][0].update(price="999"), "divergent_snapshot_observed"),
        ):
            with self.subTest(status=status):
                after = copy.deepcopy(original)
                mutation(after)
                self.post = storage.encoded(after)
                result = self.summary()
                self.assertEqual(result["post_inspection_status"], status)
                self.assert_denied(result)
        self.receipt = None
        self.args.receipt_exit_code = 1
        self.assertEqual(self.summary()["local_evidence_status"], "attempt_outcome_unresolved")

    def test_missing_both_and_empty_receipts_are_distinct_and_retained(self):
        self.receipt = None
        self.post = b""
        self.args.receipt_exit_code = None
        self.args.receipt_exit_unknown = True
        captured = self.capture()
        self.assertEqual(captured["receipt_status"], "missing")
        self.assertTrue(captured["attempt"]["exit_status_unknown"])
        self.assertEqual(captured["post_inspection_status"], "unusable")
        self.assertFalse((self.args.bundle / custody.OPTIONAL["receipt"]).exists())
        self.assertEqual((self.args.bundle / custody.OPTIONAL["post_inspection"]).read_bytes(), b"")
        self.assertEqual(captured, custody.verify(self.args))
        self.assert_denied(captured)

    def test_bad_original_pin_refuses_before_creating_directory(self):
        self.prepare()
        self.args.audit_sha256 = "0" * 64
        with self.assertRaises(r.Refusal):
            custody.capture(self.args)
        self.assertFalse(self.args.output.exists())

    def test_failed_original_review_refuses_before_capture(self):
        self.args.audit_exit_code = 1
        self.prepare()
        with self.assertRaises(r.Refusal):
            custody.capture(self.args)
        self.assertFalse(self.args.output.exists())

    def test_independent_status_and_membership_cannot_be_adopted_from_manifest(self):
        self.capture()
        self.args.receipt_exit_code = 9
        with self.assertRaisesRegex(r.Refusal, "manifest review mismatch"):
            custody.verify(self.args)
        self.args.receipt_exit_code = 0
        self.args.receipt_missing = True
        self.args.receipt_sha256 = None
        with self.assertRaisesRegex(r.Refusal, "unexpected or absent"):
            custody.verify(self.args)

    def test_independent_pins_refuse_even_self_consistent_manifest_replacement(self):
        self.capture()
        manifest = self.args.bundle / custody.MANIFEST
        forged = r.decode_artifact(manifest.read_bytes())
        forged["automatic_retry_allowed"] = True
        raw = storage.encoded(forged)
        manifest.write_bytes(raw)
        self.args.manifest_sha256 = r.sha(raw)
        with self.assertRaisesRegex(r.Refusal, "manifest review mismatch"):
            custody.verify(self.args)

    def test_private_input_and_membership_constraints(self):
        self.prepare()
        self.args.receipt.chmod(0o644)
        with self.assertRaises(r.Refusal):
            custody.capture(self.args)
        self.assertFalse(self.args.output.exists())
        self.args.receipt.chmod(0o600)
        captured = custody.capture(self.args)
        self.args.manifest_sha256 = captured["manifest_sha256"]
        unexpected = self.args.bundle / "extra"
        unexpected.touch()
        with self.assertRaisesRegex(r.Refusal, "unexpected or absent"):
            custody.verify(self.args)
        unexpected.unlink()
        member = self.args.bundle / custody.OPTIONAL["receipt"]
        member.unlink()
        member.symlink_to(self.args.receipt)
        with self.assertRaises(r.Refusal):
            custody.verify(self.args)

    def test_ambiguous_process_status_refused(self):
        self.args.receipt_exit_code = 1
        self.args.receipt_exit_unknown = True
        with self.assertRaisesRegex(r.Refusal, "process status selection"):
            self.summary()
        self.args.receipt_exit_code = None
        self.args.receipt_exit_unknown = False
        with self.assertRaisesRegex(r.Refusal, "process status selection"):
            self.summary()


    def test_interrupted_capture_cannot_be_adopted_or_overwritten(self):
        self.prepare()
        with patch.object(storage, "write_member", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                custody.capture(self.args)
        self.assertTrue(self.args.output.is_dir())
        self.assertFalse((self.args.output / custody.MANIFEST).exists())
        with self.assertRaises(FileExistsError):
            custody.capture(self.args)
        self.args.manifest_sha256 = "a" * 64
        with self.assertRaises(r.Refusal):
            custody.verify(self.args)

    def test_failed_receipt_retained_exactly_and_no_raw_data_in_summary(self):
        self.args.receipt_exit_code = 7
        captured = self.capture()
        self.assertEqual(captured["receipt_status"], "process_failed")
        self.assertIsNone(captured["receipt_review"])
        self.assertEqual((self.args.bundle / custody.OPTIONAL["receipt"]).read_bytes(),
                         self.receipt)
        self.assertEqual(captured, custody.verify(self.args))
        for field in (b'"remote_known_orders"', b'"committed_inspection"', b'"fresh_history_audit"'):
            self.assertNotIn(field, storage.encoded(captured))
        self.assert_denied(captured)

    def test_tampered_receipt_authority_and_noncanonical_post_never_credited(self):
        altered = r.decode_artifact(self.receipt)
        altered["ownership_release_authorized"] = True
        self.receipt = storage.encoded(altered)
        self.post = json.dumps(r.decode_artifact(self.post)).encode()
        captured = self.capture()
        self.assertEqual(captured["receipt_status"], "unusable")
        self.assertEqual(captured["post_inspection_status"], "unusable")
        self.assertEqual(captured["local_evidence_status"], "attempt_outcome_unresolved")
        self.assertEqual(captured, custody.verify(self.args))
        self.assert_denied(captured)

    def test_both_missing_with_zero_exit_still_unresolved(self):
        self.receipt = None
        self.post = None
        captured = self.capture()
        self.assertEqual(captured["local_evidence_status"], "attempt_outcome_unresolved")
        self.assertEqual(set(os.listdir(self.args.bundle)),
                         set(custody.REQUIRED.values()) | {custody.MANIFEST})
        self.assertEqual(captured, custody.verify(self.args))
        self.assert_denied(captured)

class CustodyCliTest(unittest.TestCase):
    def test_capture_verify_cli_missing_attempt_unknown_status(self):
        case = CustodyTests()
        case.setUp()
        self.addCleanup(case.doCleanups)
        case.receipt = None
        case.args.receipt_exit_code = None
        case.args.receipt_exit_unknown = True
        case.prepare()
        script = Path(custody.__file__).resolve()
        selection = ["--receipt-missing", "--receipt-exit-unknown",
                     "--post-inspection-sha256", case.args.post_inspection_sha256,
                     "--post-inspection-exit-code", "0"]
        paths = ["--post-inspection", str(case.args.post_inspection)]
        for name in ("plan", "inspection", "audit"):
            selection += ["--" + name + "-sha256", getattr(case.args, name + "_sha256")]
            paths += ["--" + name, str(getattr(case.args, name))]
        for key in ("product", "owner_sha256", "runtime_database_sha256", "epoch", "session_id",
                    "inspection_exit_code", "audit_exit_code"):
            selection += ["--" + key.replace("_", "-"), str(getattr(case.args, key))]
        command = [sys.executable, "-B", str(script)]
        captured = subprocess.run([*command, "capture", *paths, *selection,
                                   "--output", str(case.args.output)], capture_output=True, check=False)
        self.assertEqual(captured.returncode, 0, captured.stderr)
        result = json.loads(captured.stdout)
        self.assertEqual(result["local_evidence_status"], "selected_projection_observed_receipt_unverified")
        checked = subprocess.run([*command, "verify", *selection, "--bundle", str(case.args.output),
                                  "--manifest-sha256", result["manifest_sha256"]],
                                 capture_output=True, check=False)
        self.assertEqual(checked.returncode, 0, checked.stderr)
        self.assertEqual(checked.stdout, captured.stdout)
        self.assertFalse(result["automatic_retry_allowed"])
        self.assertFalse(result["database_commit_independently_verified"])


if __name__ == "__main__":
    unittest.main()
