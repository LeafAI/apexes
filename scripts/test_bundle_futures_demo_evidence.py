"""Regression tests for offline evidence retention, not venue qualification."""
import argparse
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

import bundle_futures_demo_evidence as b
import review_futures_demo_operator as r
from test_review_futures_demo_operator import plan_fixture


class BundleTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.plan = plan_fixture()
        self.plan_path = self.root / "selected plan.json"
        self.plan_path.write_bytes(b.encoded(self.plan))
        self.report_path = self.root / "selected report.stdout"
        self.output = self.root / "retained"
        self.args = argparse.Namespace(
            plan=self.plan_path, plan_sha256=r.sha(self.plan_path.read_bytes()),
            report=self.report_path, report_missing=False, report_sha256=None,
            output=self.output, observed_exit_code=1, duration_seconds=60,
            drain_seconds=20, max_orders=2, max_market_events=100,
            market_source="direct", drain_policy="observe-only", relay_port=None,
        )
        self.report = {
            "report_version": r.VERSION,
            "identity": {
                **{k: self.plan[k] for k in (
                    "product", "schema", "owner_sha256",
                    "runtime_database_sha256", "strategy_sha256")},
                "plan_sha256": self.args.plan_sha256,
                "market_source": "direct", "execution_contract": r.contract(self.args),
            },
            "strategy_execution_enabled": False,
            "stop_reason": "ownership_claim_refused", "stop_detail": "typed refusal",
            "ownership_claimed": None, "read_only_lease_released": False,
            "operator_recovery_required": True, "automatic_restart_allowed": False,
            "authenticated_demo_qualification_claimed": False,
        }
        self.write_report(b.encoded(self.report))

    def write_report(self, data):
        self.report_path.write_bytes(data)
        self.args.report_sha256 = r.sha(data)

    def capture(self):
        result = b.capture(self.args)
        self.args.bundle = self.output
        self.args.manifest_sha256 = result["manifest_sha256"]
        return result

    def manifest(self):
        return json.loads((self.output / b.MANIFEST).read_bytes())

    def rewrite_manifest(self, value):
        data = b.encoded(value)
        (self.output / b.MANIFEST).write_bytes(data)
        self.args.manifest_sha256 = r.sha(data)

    def authority(self, result):
        for key in ("authenticated_demo_qualification_claimed",
                    "ownership_release_authorized", "automatic_restart_allowed"):
            self.assertIs(result[key], False)

    def test_exact_byte_preservation_private_members_and_reconstruction(self):
        # Noncanonical but valid source formatting must not be rewritten.
        self.write_report(json.dumps(self.report).encode() + b"\n \n")
        plan, report = self.plan_path.read_bytes(), self.report_path.read_bytes()
        result = self.capture()
        self.assertEqual(result["local_evidence_status"], "local_consistent")
        self.assertTrue(result["operator_inspection_required"])
        self.authority(result)
        self.assertEqual(set(os.listdir(self.output)), {b.PLAN, b.REPORT, b.MANIFEST})
        self.assertEqual(stat.S_IMODE(self.output.stat().st_mode), 0o700)
        for name in (b.PLAN, b.REPORT, b.MANIFEST):
            self.assertEqual(stat.S_IMODE((self.output / name).stat().st_mode), 0o600)
        self.assertEqual((self.output / b.PLAN).read_bytes(), plan)
        self.assertEqual((self.output / b.REPORT).read_bytes(), report)
        self.assertEqual(result["manifest_sha256"], r.sha((self.output / b.MANIFEST).read_bytes()))
        self.assertEqual(self.manifest()["local_review"]["startup_ownership_claim_as_reported"], "unknown")
        self.assertEqual(b.verify(self.args), result)
        # Verification does not depend on original mutable input paths.
        self.plan_path.unlink()
        self.report_path.unlink()
        self.assertEqual(b.verify(self.args), result)

    def test_explicit_missing_report_and_external_signal_status(self):
        self.args.report = None
        self.args.report_sha256 = None
        self.args.report_missing = True
        self.args.observed_exit_code = 137
        result = self.capture()
        self.assertEqual(result["local_evidence_status"], "report_missing")
        self.assertEqual(result["observed_exit_code"], 137)
        self.assertTrue(result["operator_inspection_required"])
        self.assertIsNone(self.manifest()["report_bytes"])
        self.assertIsNone(self.manifest()["local_review"])
        self.assertFalse((self.output / b.REPORT).exists())
        self.authority(result)
        self.assertEqual(b.verify(self.args), result)

    def test_empty_truncated_duplicate_and_nonfinite_outputs_are_retained_not_qualified(self):
        for i, payload in enumerate([b"", b'{"incomplete":', b'{"a":1,"a":2}',
                                     b'{"x":NaN}', b'\xff', b'[]']):
            with self.subTest(payload=payload):
                self.output = self.root / f"case-{i}"
                self.args.output = self.output
                self.write_report(payload)
                result = self.capture()
                self.assertEqual(result["local_evidence_status"], "report_unusable")
                self.assertTrue(result["operator_inspection_required"])
                self.assertEqual(self.manifest()["report_bytes"], len(payload))
                self.assertIsNone(self.manifest()["local_review"])
                self.assertEqual((self.output / b.REPORT).read_bytes(), payload)
                self.authority(result)
                self.assertEqual(b.verify(self.args), result)

    def test_process_status_mismatch_and_unrecognized_exit_never_clean(self):
        for code in (0, 2, 3, 124, 255):
            with self.subTest(code=code):
                self.output = self.root / f"exit-{code}"
                self.args.output = self.output
                self.args.observed_exit_code = code
                result = self.capture()
                self.assertEqual(result["local_evidence_status"], "report_unusable")
                self.assertTrue(result["operator_inspection_required"])
                self.assertEqual(b.verify(self.args), result)

    def test_clean_local_release_still_has_no_release_or_restart_authority(self):
        self.report.update(stop_reason="requested_after_claim", stop_detail=None,
                           ownership_claimed=True, read_only_lease_released=True,
                           operator_recovery_required=False)
        self.args.observed_exit_code = 0
        self.write_report(b.encoded(self.report))
        result = self.capture()
        self.assertEqual(result["local_evidence_status"], "local_consistent")
        self.assertFalse(result["operator_inspection_required"])
        self.authority(result)
        self.assertEqual(b.verify(self.args), result)

    def test_explicit_selection_invalid_pins_and_bounds_refused_before_writes(self):
        cases = [
            ("plan_sha256", "a" * 64), ("report_sha256", "b" * 64),
            ("report_sha256", None), ("report", None), ("report_missing", True),
            ("duration_seconds", 0), ("max_orders", 101),
            ("relay_port", 1234), ("observed_exit_code", -1),
            ("observed_exit_code", 256), ("observed_exit_code", True),
        ]
        for field, value in cases:
            with self.subTest(field=field, value=value):
                args = copy.copy(self.args)
                setattr(args, field, value)
                with self.assertRaises(r.Refusal):
                    b.capture(args)
                self.assertFalse(self.output.exists())

    def test_plan_must_be_valid_even_for_missing_report(self):
        self.plan["strategy_execution_enabled"] = True
        self.plan_path.write_bytes(b.encoded(self.plan))
        self.args.plan_sha256 = r.sha(self.plan_path.read_bytes())
        self.args.report = None
        self.args.report_missing = True
        self.args.report_sha256 = None
        with self.assertRaisesRegex(r.Refusal, "nontrading demo plan"):
            b.capture(self.args)
        self.assertFalse(self.output.exists())

    def test_existing_destination_and_symlink_never_overwritten(self):
        self.output.mkdir()
        sentinel = self.output / "sentinel"
        sentinel.write_text("unchanged")
        with self.assertRaises(FileExistsError):
            b.capture(self.args)
        self.assertEqual(sentinel.read_text(), "unchanged")
        self.args.output = self.root / "alias"
        self.args.output.symlink_to(self.output, target_is_directory=True)
        with self.assertRaises(FileExistsError):
            b.capture(self.args)
        self.assertEqual(set(os.listdir(self.output)), {"sentinel"})

    def test_input_symlinks_fifo_and_oversized_report_refused(self):
        alias = self.root / "alias"
        alias.symlink_to(self.report_path)
        self.args.report = alias
        with self.assertRaises(r.Refusal):
            b.capture(self.args)
        self.assertFalse(self.output.exists())
        alias.unlink()
        os.mkfifo(alias)
        with self.assertRaisesRegex(r.Refusal, "regular artifact"):
            b.capture(self.args)
        self.args.report = self.report_path
        self.write_report(b"x" * (r.MAX_BYTES + 1))
        with self.assertRaisesRegex(r.Refusal, "artifact size"):
            b.capture(self.args)
        self.assertFalse(self.output.exists())

    def test_interrupted_retention_does_not_create_manifest_or_retry(self):
        original = b.write_member

        def fail_report(directory, name, data):
            if name == b.REPORT:
                raise OSError("synthetic write failure")
            original(directory, name, data)

        with patch.object(b, "write_member", side_effect=fail_report):
            with self.assertRaises(OSError):
                b.capture(self.args)
        self.assertEqual(set(os.listdir(self.output)), {b.PLAN})
        self.args.bundle = self.output
        self.args.manifest_sha256 = "a" * 64
        with self.assertRaises(r.Refusal):
            b.verify(self.args)
        with self.assertRaises(FileExistsError):
            b.capture(self.args)

    def test_digest_changes_and_extra_or_missing_members_refused(self):
        self.capture()
        report = self.output / b.REPORT
        original = report.read_bytes()
        report.write_bytes(original + b" ")
        with self.assertRaisesRegex(r.Refusal, "SHA-256"):
            b.verify(self.args)
        report.write_bytes(original)
        extra = self.output / "stderr.log"
        extra.write_text("not retained")
        with self.assertRaisesRegex(r.Refusal, "bundle member"):
            b.verify(self.args)
        extra.unlink()
        report.unlink()
        with self.assertRaisesRegex(r.Refusal, "bundle member"):
            b.verify(self.args)

    def test_forged_manifest_even_with_new_digest_is_refused(self):
        self.capture()
        original = self.manifest()
        for field, value in [
            ("authenticated_demo_qualification_claimed", True),
            ("ownership_release_authorized", True), ("automatic_restart_allowed", True),
            ("operator_inspection_required", False), ("local_evidence_status", "report_missing"),
            ("report_bytes", True), ("local_review", None),
            ("owner_sha256", "a" * 64),
        ]:
            with self.subTest(field=field):
                self.rewrite_manifest({**original, field: value})
                with self.assertRaisesRegex(r.Refusal, "manifest review mismatch"):
                    b.verify(self.args)
        self.rewrite_manifest(original)
        path = self.output / b.MANIFEST
        path.write_bytes(path.read_bytes() + b" ")
        self.args.manifest_sha256 = r.sha(path.read_bytes())
        with self.assertRaisesRegex(r.Refusal, "noncanonical manifest"):
            b.verify(self.args)

    def test_independent_selected_contract_status_and_digest_are_required(self):
        self.capture()
        for field, value in [("plan_sha256", "a" * 64), ("report_sha256", None),
                             ("observed_exit_code", 3), ("duration_seconds", 61),
                             ("drain_policy", "cancel-owned-order")]:
            with self.subTest(field=field):
                args = copy.copy(self.args)
                setattr(args, field, value)
                with self.assertRaisesRegex(r.Refusal, "selected"):
                    b.verify(args)

    def test_private_modes_symlink_and_hardlink_bundle_members_refused(self):
        self.capture()
        report = self.output / b.REPORT
        report.chmod(0o644)
        with self.assertRaisesRegex(r.Refusal, "private regular"):
            b.verify(self.args)
        report.chmod(0o600)
        alias = self.root / "outside-hardlink"
        os.link(report, alias)
        with self.assertRaisesRegex(r.Refusal, "private regular"):
            b.verify(self.args)
        alias.unlink()
        report.rename(alias)
        report.symlink_to(alias)
        with self.assertRaises(r.Refusal):
            b.verify(self.args)
        report.unlink()
        alias.rename(report)
        self.output.chmod(0o755)
        with self.assertRaisesRegex(r.Refusal, "private owner-only"):
            b.verify(self.args)

    def test_relay_contract_is_pinned_and_verified(self):
        self.args.market_source = "loopback-relay"
        self.args.relay_port = 15432
        self.args.drain_policy = "cancel-owned-order"
        self.report["identity"]["market_source"] = self.args.market_source
        self.report["identity"]["execution_contract"] = r.contract(self.args)
        self.write_report(b.encoded(self.report))
        result = self.capture()
        self.assertEqual(result["local_evidence_status"], "local_consistent")
        self.assertEqual(b.verify(self.args), result)
        self.args.relay_port += 1
        with self.assertRaisesRegex(r.Refusal, "selected run mismatch"):
            b.verify(self.args)

    def test_cli_capture_and_verify_preserve_observed_failure_status(self):
        program = Path(b.__file__)
        common = [
            "--plan-sha256", self.args.plan_sha256,
            "--report-sha256", self.args.report_sha256,
            "--observed-exit-code", "1", "--duration-seconds", "60",
            "--drain-seconds", "20", "--max-orders", "2",
            "--max-market-events", "100", "--market-source", "direct",
            "--drain-policy", "observe-only",
        ]
        def run(*arguments):
            return subprocess.run([sys.executable, "-B", str(program), *arguments],
                                  capture_output=True, timeout=5, check=False)
        collected = run("capture", "--plan", str(self.plan_path), "--report",
                        str(self.report_path), "--output", str(self.output), *common)
        self.assertEqual(collected.returncode, 0, collected.stderr)
        result = json.loads(collected.stdout)
        self.assertEqual(result["observed_exit_code"], 1)
        checked = run("verify", "--bundle", str(self.output), "--manifest-sha256",
                      result["manifest_sha256"], *common)
        self.assertEqual(checked.returncode, 0, checked.stderr)
        self.assertEqual(json.loads(checked.stdout), result)
        rejected = run("verify", "--bundle", str(self.output), "--manifest-sha256",
                       "f" * 64, *common)
        self.assertEqual(rejected.returncode, 1)
        self.assertFalse(rejected.stdout)
        self.assertNotIn(str(self.output).encode(), rejected.stderr)


if __name__ == "__main__":
    unittest.main()
