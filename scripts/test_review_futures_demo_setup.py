"""Offline regression tests for all non-execution process receipt families."""
import argparse
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import review_futures_demo_operator as r
import review_futures_demo_setup as s
from test_review_futures_demo_operator import encoded, plan_fixture


class SetupReviewTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.plan = plan_fixture()
        self.plan_bytes = encoded(self.plan)
        self.plan_path = self.root / "selected-plan.stdout"
        self.plan_path.write_bytes(self.plan_bytes)
        self.receipt_path = self.root / "selected-receipt.stdout"

    def selection(self, action, relay=False):
        args = argparse.Namespace(
            action=action, product=r.PRODUCT, plan=self.plan_path,
            plan_sha256=r.sha(self.plan_bytes), receipt=self.receipt_path,
            receipt_sha256=None, receipt_missing=False, observed_exit_code=0,
            owner_sha256=self.plan["owner_sha256"],
            runtime_database_sha256=self.plan["runtime_database_sha256"],
            migration_database_sha256=(self.plan["migration_database_sha256"]
                                       if action == "provision" else None),
            **dict.fromkeys(s.CONTRACT_ARGS),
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

    def receipt(self, args, epoch=0):
        identity = {key: self.plan[key] for key in s.IDENTITY}
        identity["plan_sha256"] = args.plan_sha256
        receipt = {"identity": identity, **dict.fromkeys(s.AUTHORITY, False)}
        if args.action in s.SETUP:
            receipt.update(setup_report_version=s.SETUP_VERSION, action=args.action,
                           owner_sha256=self.plan["owner_sha256"], schema=self.plan["schema"])
            if args.action == "provision":
                receipt.update(provisioned=True, runtime_grants_required=True)
            else:
                receipt.update(flat_start_verified=True, read_only_lease_released=True)
        else:
            del identity["migration_database_sha256"]
            identity.update(market_source=args.market_source, execution_contract=r.contract(args))
            if args.action == "prepare-execute":
                receipt.update(preparation_version=r.VERSION, offline_preparation_only=True)
            else:
                receipt.update(runtime_preflight_version=r.VERSION, observed_idle_epoch=epoch,
                               runtime_claim_prerequisites_observed=True,
                               read_only_database_inspection=True, ownership_reserved=False,
                               exchange_state_verified=False)
        return receipt

    def review_bytes(self, args, raw):
        self.receipt_path.write_bytes(raw)
        args.receipt_sha256 = r.sha(raw)
        return s.review(args)

    def review_value(self, args, value):
        return self.review_bytes(args, encoded(value))

    def assert_no_authority(self, result):
        for field in s.AUTHORITY | {"database_state_independently_verified",
                                    "exchange_state_independently_verified",
                                    "runtime_ownership_reserved"}:
            self.assertIs(result[field], False, field)

    def test_positive_receipts_all_actions_both_feed_modes(self):
        expected = {
            "provision": "local_provision_report",
            "observe": "local_observation_report",
            "prepare-execute": "local_preparation_report",
            "check-runtime": "local_runtime_preflight_report",
        }
        for action in sorted(s.ACTIONS):
            for relay in ([False, True] if action in s.CONTRACT else [False]):
                with self.subTest(action=action, relay=relay):
                    args = self.selection(action, relay)
                    result = self.review_value(args, self.receipt(args, epoch=19))
                    self.assertEqual(result["local_evidence_status"], "local_consistent")
                    self.assertEqual(result["local_outcome"], expected[action])
                    self.assertEqual(result["observed_idle_epoch_as_reported"],
                                     19 if action == "check-runtime" else None)
                    self.assertEqual(result["receipt_sha256"], args.receipt_sha256)
                    self.assertEqual(result["plan_sha256"], args.plan_sha256)
                    self.assertEqual(result["migration_database_sha256"],
                                     self.plan["migration_database_sha256"])
                    self.assertIs(result["inspect_original_owner_required"], False)
                    self.assert_no_authority(result)

    def test_exact_field_sets_and_versions(self):
        for action in sorted(s.ACTIONS):
            args = self.selection(action)
            valid = self.receipt(args)
            for key in valid:
                with self.subTest(action=action, missing=key):
                    modified = copy.deepcopy(valid)
                    del modified[key]
                    self.assertEqual(self.review_value(args, modified)["local_evidence_status"],
                                     "receipt_unusable")
            for name in ("unrecognized", "exit_code", "report_version"):
                modified = {**valid, name: False}
                self.assertEqual(self.review_value(args, modified)["local_evidence_status"],
                                 "receipt_unusable")
            for key in valid:
                if key.endswith("_version"):
                    modified = {**valid, key: "unknown-version"}
                    self.assertEqual(self.review_value(args, modified)["local_evidence_status"],
                                     "receipt_unusable")

    def test_action_substitution_refused(self):
        for action in sorted(s.ACTIONS):
            for other in sorted(s.ACTIONS - {action}):
                args = self.selection(action)
                receipt = self.receipt(self.selection(other))
                with self.subTest(action=action, other=other):
                    self.assertEqual(self.review_value(args, receipt)["local_evidence_status"],
                                     "receipt_unusable")

    def test_identity_and_duplicated_fields_cannot_drift(self):
        for action in sorted(s.ACTIONS):
            args = self.selection(action, action in s.CONTRACT)
            valid = self.receipt(args)
            for key in valid["identity"]:
                with self.subTest(action=action, field=key):
                    modified = copy.deepcopy(valid)
                    modified["identity"][key] = "wrong"
                    self.assertEqual(self.review_value(args, modified)["local_evidence_status"],
                                     "receipt_unusable")
            for key in ("schema", "owner_sha256"):
                if action in s.SETUP:
                    modified = {**valid, key: "wrong"}
                    self.assertEqual(self.review_value(args, modified)["local_evidence_status"],
                                     "receipt_unusable")
            modified = copy.deepcopy(valid)
            modified["identity"]["additional"] = False
            self.assertEqual(self.review_value(args, modified)["local_evidence_status"],
                             "receipt_unusable")

    def test_strict_contract_and_no_cross_feed_substitution(self):
        for action in sorted(s.CONTRACT):
            args = self.selection(action, True)
            valid = self.receipt(args)
            for key, value in (("duration_seconds", True), ("max_orders", 3),
                               ("relay_port", None), ("max_market_events", 101),
                               ("drain_seconds", 11), ("drain_policy", "observe-only")):
                with self.subTest(action=action, field=key):
                    modified = copy.deepcopy(valid)
                    modified["identity"]["execution_contract"][key] = value
                    self.assertEqual(self.review_value(args, modified)["local_evidence_status"],
                                     "receipt_unusable")
            self.assertEqual(self.review_value(args, self.receipt(self.selection(action)))
                             ["local_evidence_status"], "receipt_unusable")

    def test_all_boolean_flags_are_exact_and_authority_false(self):
        for action in sorted(s.ACTIONS):
            args = self.selection(action)
            valid = self.receipt(args)
            for key, value in valid.items():
                if type(value) is bool:
                    for mutation in (not value, int(value), str(value), None):
                        with self.subTest(action=action, flag=key, mutation=mutation):
                            result = self.review_value(args, {**valid, key: mutation})
                            self.assertEqual(result["local_evidence_status"], "receipt_unusable")
                            self.assert_no_authority(result)

    def test_runtime_epoch_strict_i64_and_no_exhaustion(self):
        args = self.selection("check-runtime")
        for epoch in (0, 1, 2**63 - 2):
            self.assertEqual(self.review_value(args, self.receipt(args, epoch))
                             ["observed_idle_epoch_as_reported"], epoch)
        for epoch in (True, False, -1, 2**63 - 1, 2**63, "0", None, 0.0):
            with self.subTest(epoch=epoch):
                result = self.review_value(args, self.receipt(args, epoch))
                self.assertEqual(result["local_evidence_status"], "receipt_unusable")
                self.assertIsNone(result["observed_idle_epoch_as_reported"])
                self.assert_no_authority(result)

    def test_nonzero_external_exit_overrides_positive_receipt(self):
        for action in sorted(s.ACTIONS):
            args = self.selection(action)
            for code in (1, 2, 3, 130, 137, 255):
                args.observed_exit_code = code
                result = self.review_value(args, self.receipt(args))
                self.assertEqual(result["local_evidence_status"], "process_failed")
                self.assertIsNone(result["local_outcome"])
                self.assertEqual(result["inspect_original_owner_required"], action in s.SETUP)
                self.assert_no_authority(result)
            for invalid in (-1, 256, False, "0"):
                args.observed_exit_code = invalid
                with self.assertRaisesRegex(r.Refusal, "observed process status"):
                    self.review_value(args, self.receipt(args))

    def test_empty_malformed_duplicate_and_explicit_missing_receipts(self):
        for action in sorted(s.ACTIONS):
            args = self.selection(action)
            for data in (b"", b"not-json", b"[]", b"null", b'{"a":1,"a":2}',
                         b'{"a":NaN}', b"\xff"):
                result = self.review_bytes(args, data)
                self.assertEqual(result["local_evidence_status"], "receipt_unusable")
                self.assertEqual(result["inspect_original_owner_required"], action in s.SETUP)
            args.receipt = args.receipt_sha256 = None
            args.receipt_missing = True
            for code in (0, 1, 137):
                args.observed_exit_code = code
                result = s.review(args)
                self.assertEqual(result["local_evidence_status"], "receipt_missing")
                self.assertIsNone(result["receipt_bytes"])
                self.assertEqual(result["inspect_original_owner_required"], action in s.SETUP)
                self.assert_no_authority(result)

    def test_external_selection_is_independent_even_on_missing_report(self):
        for action in sorted(s.ACTIONS):
            args = self.selection(action)
            args.receipt = args.receipt_sha256 = None
            args.receipt_missing = True
            for key, val in (("product", "binance-spot-testnet"),
                             ("owner_sha256", "0" * 64),
                             ("runtime_database_sha256", "0" * 64),
                             ("plan_sha256", "0" * 64),
                             ("migration_database_sha256", "0" * 64)):
                changed = copy.copy(args)
                setattr(changed, key, val)
                with self.subTest(action=action, field=key), self.assertRaises(r.Refusal):
                    s.review(changed)

    def test_reformatted_plan_and_changed_receipt_pins_are_rejected(self):
        args = self.selection("observe")
        valid = self.receipt(args)
        self.review_value(args, valid)
        self.plan_path.write_text(json.dumps(self.plan), encoding="utf-8")
        with self.assertRaisesRegex(r.Refusal, "SHA-256 mismatch"):
            s.review(args)
        self.plan_path.write_bytes(self.plan_bytes)
        self.receipt_path.write_bytes(encoded({**valid, "flat_start_verified": False}))
        with self.assertRaisesRegex(r.Refusal, "SHA-256 mismatch"):
            s.review(args)

    def test_setup_contract_forbidden_and_execution_contract_required(self):
        for action in sorted(s.SETUP):
            args = self.selection(action)
            args.duration_seconds = 60
            with self.assertRaisesRegex(r.Refusal, "setup forbids"):
                s.summarize(args, self.plan_bytes, b"")
        for action in sorted(s.CONTRACT):
            for name in s.CONTRACT_ARGS[:-1]:
                args = self.selection(action)
                setattr(args, name, None)
                with self.subTest(action=action, name=name), self.assertRaises(r.Refusal):
                    s.summarize(args, self.plan_bytes, b"")
            args = self.selection(action)
            args.relay_port = 9001
            with self.assertRaisesRegex(r.Refusal, "direct mode forbids"):
                s.summarize(args, self.plan_bytes, b"")

    def test_receipt_selection_requires_explicit_matching_path_and_digest(self):
        args = self.selection("observe")
        args.receipt_sha256 = r.sha(b"")
        args.receipt_missing = True
        with self.assertRaisesRegex(r.Refusal, "explicit receipt path"):
            s.review(args)
        args.receipt = None
        with self.assertRaisesRegex(r.Refusal, "explicit receipt digest"):
            s.review(args)
        args.receipt_missing = False
        args.receipt_sha256 = None
        with self.assertRaisesRegex(r.Refusal, "explicit receipt path"):
            s.review(args)

    def test_unsafe_file_types_and_oversize_rejected(self):
        args = self.selection("observe")
        data = encoded(self.receipt(args))
        target = self.root / "other"
        target.write_bytes(data)
        self.receipt_path.symlink_to(target)
        args.receipt_sha256 = r.sha(data)
        with self.assertRaises(r.Refusal):
            s.review(args)
        self.receipt_path.unlink()
        os.mkfifo(self.receipt_path)
        with self.assertRaises(r.Refusal):
            s.review(args)
        self.receipt_path.unlink()
        large = b" " * (r.MAX_BYTES + 1)
        with self.assertRaises(r.Refusal):
            self.review_bytes(args, large)

    def test_cli_exit_codes_and_refusal_diagnostics(self):
        args = self.selection("provision")
        value = self.receipt(args)
        raw = encoded(value)
        self.receipt_path.write_bytes(raw)
        command = [
            sys.executable, "-B", str(Path(s.__file__)),
            "--action", args.action, "--plan", str(args.plan),
            "--plan-sha256", args.plan_sha256, "--product", args.product,
            "--owner-sha256", args.owner_sha256,
            "--runtime-database-sha256", args.runtime_database_sha256,
            "--migration-database-sha256", args.migration_database_sha256,
            "--receipt", str(args.receipt), "--receipt-sha256", r.sha(raw),
        ]
        for exit_code, expected in ((0, 0), (1, 2)):
            run = subprocess.run(command + ["--observed-exit-code", str(exit_code)],
                                 capture_output=True, text=True, timeout=5, check=False)
            self.assertEqual(run.returncode, expected, run.stderr)
            self.assertEqual(json.loads(run.stdout)["observed_exit_code"], exit_code)
            self.assertEqual(run.stderr, "")
        bad = subprocess.run(command + ["--observed-exit-code", "-1"],
                             capture_output=True, text=True, timeout=5, check=False)
        self.assertEqual(bad.returncode, 1)
        self.assertEqual(bad.stdout, "")
        self.assertIn("observed process status", bad.stderr)
        self.assertNotIn(args.owner_sha256, bad.stderr)


if __name__ == "__main__":
    unittest.main()
