"""Adversarial offline tests of pinned non-execution evidence retention."""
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

import bundle_futures_demo_evidence as storage
import bundle_futures_demo_setup as b
import review_futures_demo_operator as r
import review_futures_demo_setup as s
from test_review_futures_demo_operator import plan_fixture, encoded


class SetupBundleTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.plan = plan_fixture()
        self.plan_path = self.root / "selected plan.stdout"
        self.plan_bytes = encoded(self.plan)
        self.plan_path.write_bytes(self.plan_bytes)
        self.receipt_path = self.root / "selected receipt.stdout"
        self.output = self.root / "retained"

    def selection(self, action="observe", relay=False):
        args = argparse.Namespace(
            action=action, product=r.PRODUCT, plan=self.plan_path,
            plan_sha256=r.sha(self.plan_bytes), receipt=self.receipt_path,
            receipt_sha256=None, receipt_missing=False, observed_exit_code=0,
            owner_sha256=self.plan["owner_sha256"],
            runtime_database_sha256=self.plan["runtime_database_sha256"],
            migration_database_sha256=(self.plan["migration_database_sha256"]
                                       if action == "provision" else None),
            output=self.output, **dict.fromkeys(s.CONTRACT_ARGS),
        )
        if action in s.CONTRACT:
            args.duration_seconds = 60
            args.drain_seconds = 10
            args.max_orders = 2
            args.max_market_events = 100
            args.market_source = "loopback-relay" if relay else "direct"
            args.relay_port = 9001 if relay else None
            args.drain_policy = "cancel-owned-order" if relay else "observe-only"
        return args

    def positive(self, args):
        identity = {key: self.plan[key] for key in s.IDENTITY}
        identity["plan_sha256"] = args.plan_sha256
        value = {"identity": identity, **dict.fromkeys(s.AUTHORITY, False)}
        if args.action in s.SETUP:
            value.update(setup_report_version=s.SETUP_VERSION, action=args.action,
                         schema=self.plan["schema"], owner_sha256=self.plan["owner_sha256"])
            if args.action == "provision":
                value.update(provisioned=True, runtime_grants_required=True)
            else:
                value.update(flat_start_verified=True, read_only_lease_released=True)
        else:
            del identity["migration_database_sha256"]
            identity.update(market_source=args.market_source, execution_contract=r.contract(args))
            if args.action == "prepare-execute":
                value.update(preparation_version=r.VERSION, offline_preparation_only=True)
            else:
                value.update(runtime_preflight_version=r.VERSION, observed_idle_epoch=9,
                             runtime_claim_prerequisites_observed=True,
                             read_only_database_inspection=True, ownership_reserved=False,
                             exchange_state_verified=False)
        return value

    def select_bytes(self, args, data):
        self.receipt_path.write_bytes(data)
        args.receipt_sha256 = r.sha(data)

    def select_positive(self, args):
        self.select_bytes(args, encoded(self.positive(args)))
        return args

    def capture(self, args):
        result = b.capture(args)
        args.bundle = args.output
        args.manifest_sha256 = result["manifest_sha256"]
        return result

    def manifest(self, args):
        return json.loads((args.output / b.MANIFEST).read_bytes())

    def rewrite(self, args, manifest, canonical=True):
        raw = (storage.encoded(manifest) if canonical else json.dumps(manifest).encode())
        (args.output / b.MANIFEST).write_bytes(raw)
        args.manifest_sha256 = r.sha(raw)

    def no_authority(self, result):
        for field in s.AUTHORITY | {"runtime_ownership_reserved",
                                    "database_state_independently_verified",
                                    "exchange_state_independently_verified"}:
            self.assertIs(result[field], False, field)

    def test_positive_all_families_and_both_contracts(self):
        for action in sorted(s.ACTIONS):
            for relay in ([False, True] if action in s.CONTRACT else [False]):
                with self.subTest(action=action, relay=relay):
                    args = self.selection(action, relay)
                    args.output = self.root / f"{action}-{relay}"
                    raw = json.dumps(self.positive(args)).encode() + b"\n \n"
                    self.select_bytes(args, raw)
                    result = self.capture(args)
                    self.assertEqual(result["local_evidence_status"], "local_consistent")
                    self.assertEqual(result["action"], action)
                    self.assertEqual(result["receipt_sha256"], r.sha(raw))
                    self.assertEqual((args.output / b.RECEIPT).read_bytes(), raw)
                    self.assertEqual((args.output / b.PLAN).read_bytes(), self.plan_bytes)
                    self.assertEqual(stat.S_IMODE(args.output.stat().st_mode), 0o700)
                    for member in b.expected_members(args):
                        self.assertEqual(stat.S_IMODE((args.output / member).stat().st_mode),
                                         0o600)
                    self.assertEqual(b.verify(args), result)
                    self.no_authority(result)

    def test_exact_original_pins_survive_input_removal(self):
        args = self.select_positive(self.selection("provision"))
        result = self.capture(args)
        args.plan.unlink()
        args.receipt.unlink()
        self.assertEqual(b.verify(args), result)

    def test_empty_malformed_and_failed_outputs_preserved(self):
        for i, (raw, code, expected) in enumerate([
            (b"", 0, "receipt_unusable"), (b'{"bad":', 0, "receipt_unusable"),
            (b'{"x":1,"x":2}', 0, "receipt_unusable"), (b"\xff", 0, "receipt_unusable"),
            (b"", 1, "process_failed"), (b"not-json", 137, "process_failed"),
        ]):
            args = self.selection("observe")
            args.output = self.root / str(i)
            args.observed_exit_code = code
            self.select_bytes(args, raw)
            result = self.capture(args)
            self.assertEqual(result["local_evidence_status"], expected)
            self.assertTrue(result["inspect_original_owner_required"])
            self.assertEqual(result["receipt_bytes"], len(raw))
            self.assertEqual((args.output / b.RECEIPT).read_bytes(), raw)
            self.assertEqual(b.verify(args), result)
            self.no_authority(result)

    def test_missing_explicitly_distinct_from_empty(self):
        for action in sorted(s.ACTIONS):
            args = self.selection(action)
            args.output = self.root / action
            args.receipt_missing = True
            args.receipt = args.receipt_sha256 = None
            args.observed_exit_code = 137
            result = self.capture(args)
            self.assertEqual(result["local_evidence_status"], "receipt_missing")
            self.assertIsNone(result["receipt_bytes"])
            self.assertEqual(result["inspect_original_owner_required"], action in s.SETUP)
            self.assertEqual(set(os.listdir(args.output)), {b.PLAN, b.MANIFEST})
            self.assertEqual(b.verify(args), result)
            self.no_authority(result)

    def test_nonzero_status_cannot_be_overridden_by_positive_receipt(self):
        args = self.select_positive(self.selection("provision"))
        args.observed_exit_code = 130
        result = self.capture(args)
        self.assertEqual(result["local_evidence_status"], "process_failed")
        self.assertTrue(result["inspect_original_owner_required"])
        self.assertIsNone(result["local_outcome"])
        self.assertEqual(b.verify(args), result)

    def test_invalid_selection_before_any_writes(self):
        args = self.select_positive(self.selection("provision"))
        cases = [("plan_sha256", "a" * 64), ("receipt_sha256", "b" * 64),
                 ("receipt_sha256", None), ("receipt", None),
                 ("receipt_missing", True), ("receipt_missing", 0),
                 ("product", "binance-spot-testnet"), ("owner_sha256", "a" * 64),
                 ("runtime_database_sha256", "a" * 64),
                 ("migration_database_sha256", None),
                 ("migration_database_sha256", "a" * 64),
                 ("duration_seconds", 10), ("observed_exit_code", -1),
                 ("observed_exit_code", 256), ("observed_exit_code", True)]
        for field, value in cases:
            changed = copy.copy(args)
            setattr(changed, field, value)
            with self.subTest(field=field, value=value), self.assertRaises(r.Refusal):
                b.capture(changed)
            self.assertFalse(args.output.exists())

    def test_existing_destination_and_symlink_never_adopted(self):
        args = self.select_positive(self.selection())
        args.output.mkdir()
        marker = args.output / "marker"
        marker.write_text("retain")
        with self.assertRaises(FileExistsError):
            b.capture(args)
        alias = self.root / "alias"
        alias.symlink_to(args.output, target_is_directory=True)
        args.output = alias
        with self.assertRaises(FileExistsError):
            b.capture(args)
        self.assertEqual(marker.read_text(), "retain")
        self.assertEqual(set(os.listdir(alias)), {"marker"})

    def test_interrupted_write_has_no_manifest_and_no_overwrite(self):
        args = self.select_positive(self.selection())
        original = storage.write_member

        def fail_receipt(directory, name, data):
            if name == b.RECEIPT:
                raise OSError("injected storage failure")
            original(directory, name, data)

        with patch.object(storage, "write_member", side_effect=fail_receipt):
            with self.assertRaises(OSError):
                b.capture(args)
        self.assertEqual(set(os.listdir(args.output)), {b.PLAN})
        args.bundle = args.output
        args.manifest_sha256 = "a" * 64
        with self.assertRaises(r.Refusal):
            b.verify(args)
        with self.assertRaises(FileExistsError):
            b.capture(args)

    def test_forged_manifest_review_and_type_confusion(self):
        args = self.select_positive(self.selection("check-runtime", True))
        self.capture(args)
        original = self.manifest(args)
        for key, val in [
            ("observed_exit_code", False), ("observed_idle_epoch_as_reported", 10),
            ("receipt_bytes", True), ("runtime_ownership_reserved", True),
            ("database_state_independently_verified", True),
            ("ownership_release_authorized", True), ("automatic_restart_allowed", True),
            ("local_evidence_status", "process_failed"), ("schema", "wrong"),
            ("action", "prepare-execute"), ("market_source", "direct"),
            ("execution_contract", None),
        ]:
            with self.subTest(field=key):
                changed = copy.deepcopy(original)
                changed["review"][key] = val
                self.rewrite(args, changed)
                with self.assertRaisesRegex(r.Refusal, "manifest review mismatch"):
                    b.verify(args)
        self.rewrite(args, original, canonical=False)
        with self.assertRaisesRegex(r.Refusal, "noncanonical manifest"):
            b.verify(args)
        self.rewrite(args, {**original, "extra": False})
        with self.assertRaisesRegex(r.Refusal, "manifest fields"):
            b.verify(args)

    def test_verification_uses_external_action_contract_and_status(self):
        args = self.select_positive(self.selection("check-runtime", True))
        self.capture(args)
        for field, value in [
            ("action", "prepare-execute"), ("observed_exit_code", 1),
            ("duration_seconds", 61), ("drain_seconds", 11), ("max_orders", 3),
            ("max_market_events", 101), ("relay_port", 9002),
            ("drain_policy", "observe-only"), ("receipt_sha256", "a" * 64),
            ("plan_sha256", "a" * 64), ("manifest_sha256", "a" * 64),
            ("owner_sha256", "a" * 64), ("runtime_database_sha256", "a" * 64),
        ]:
            changed = copy.copy(args)
            setattr(changed, field, value)
            with self.subTest(field=field), self.assertRaises(r.Refusal):
                b.verify(changed)

    def test_independently_reselected_manifest_cannot_replace_receipt(self):
        args = self.select_positive(self.selection("observe"))
        self.capture(args)
        raw = (args.output / b.RECEIPT).read_bytes() + b" "
        (args.output / b.RECEIPT).write_bytes(raw)
        changed = copy.copy(args)
        changed.receipt_sha256 = r.sha(raw)
        forged = b.manifest_for(changed, self.plan_bytes, raw)
        self.rewrite(args, forged)
        with self.assertRaisesRegex(r.Refusal, "SHA-256 mismatch"):
            b.verify(args)

    def test_modified_extra_missing_members_and_nonregular_files(self):
        args = self.select_positive(self.selection())
        self.capture(args)
        member = args.output / b.RECEIPT
        raw = member.read_bytes()
        member.write_bytes(raw + b" ")
        with self.assertRaisesRegex(r.Refusal, "SHA-256 mismatch"):
            b.verify(args)
        member.write_bytes(raw)
        extra = args.output / "stderr.txt"
        extra.write_text("not captured")
        with self.assertRaisesRegex(r.Refusal, "bundle member"):
            b.verify(args)
        extra.unlink()
        member.unlink()
        with self.assertRaisesRegex(r.Refusal, "bundle member"):
            b.verify(args)
        member.symlink_to(args.receipt)
        with self.assertRaises(r.Refusal):
            b.verify(args)
        member.unlink()
        os.mkfifo(member, 0o600)
        with self.assertRaises(r.Refusal):
            b.verify(args)
        member.unlink()
        os.link(args.receipt, member)
        with self.assertRaisesRegex(r.Refusal, "private regular"):
            b.verify(args)
        member.unlink()

    def test_private_directory_and_file_permissions(self):
        args = self.select_positive(self.selection())
        self.capture(args)
        args.output.chmod(0o755)
        with self.assertRaisesRegex(r.Refusal, "private owner-only"):
            b.verify(args)
        args.output.chmod(0o700)
        member = args.output / b.PLAN
        member.chmod(0o644)
        with self.assertRaisesRegex(r.Refusal, "private regular"):
            b.verify(args)
        member.chmod(0o600)
        alias = self.root / "alias"
        alias.symlink_to(args.output, target_is_directory=True)
        args.bundle = alias
        with self.assertRaises(OSError):
            b.verify(args)

    def test_cli_capture_verify_and_failure_evidence_exit_semantics(self):
        args = self.select_positive(self.selection("provision"))
        common = [
            "--action", args.action, "--plan-sha256", args.plan_sha256,
            "--product", args.product, "--owner-sha256", args.owner_sha256,
            "--runtime-database-sha256", args.runtime_database_sha256,
            "--migration-database-sha256", args.migration_database_sha256,
            "--receipt-sha256", args.receipt_sha256, "--observed-exit-code", "137",
        ]
        cmd = [sys.executable, "-B", str(Path(b.__file__))]
        collected = subprocess.run(cmd + ["capture", "--plan", str(args.plan),
                                   "--receipt", str(args.receipt), "--output",
                                   str(args.output)] + common, capture_output=True,
                                   text=True, timeout=5, check=False)
        self.assertEqual(collected.returncode, 0, collected.stderr)
        result = json.loads(collected.stdout)
        self.assertEqual(result["local_evidence_status"], "process_failed")
        verified = subprocess.run(cmd + ["verify", "--bundle", str(args.output),
                                  "--manifest-sha256", result["manifest_sha256"]] + common,
                                  capture_output=True, text=True, timeout=5, check=False)
        self.assertEqual(verified.returncode, 0, verified.stderr)
        self.assertEqual(json.loads(verified.stdout), result)
        denied = subprocess.run(cmd + ["verify", "--bundle", str(args.output),
                                "--manifest-sha256", "a" * 64] + common,
                                capture_output=True, text=True, timeout=5, check=False)
        self.assertEqual(denied.returncode, 1)
        self.assertEqual(denied.stdout, "")
        self.assertNotIn(str(args.output), denied.stderr)


if __name__ == "__main__":
    unittest.main()
