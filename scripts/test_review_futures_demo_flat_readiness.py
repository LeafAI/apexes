"""Offline flat readiness requires two independently pinned full audits."""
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
import review_futures_demo_flat_readiness as flat
import review_futures_demo_operator as r
from test_review_futures_demo_recovery import scoped_fixture


def flat_fixture(empty=False):
    args, plan, local, _, history = scoped_fixture()
    known = history["income_audit"]["known_order_audit"]
    income = history["income_audit"]["income_observation"]
    orders = history["order_history_observation"]
    if empty:
        local.update(orders=[], pending_order=None, signed_quantity="0",
                     fees_usdt="0", realized_pnl_usdt="0")
        known.update(remote_known_orders=[], pending_client_order=None, expected_wallet_usdt="250")
        known["remote_projection"].update(signed_quantity="0", fees_usdt="0",
                                          realized_pnl_usdt="0", uncommitted_fill_count=0)
        known["observed_account"].update(wallet_usdt="250", available_usdt="250",
                                         position_quantity="0", isolated_wallet="0")
        income.update(rows=[], commission_usdt="0", realized_pnl_usdt="0")
        orders["orders"] = []
    else:
        sell = local["orders"][-1]
        remote = known["remote_known_orders"][-1]
        trade = remote["uncommitted_suffix"][0]
        trade["quantity"] = "2"
        sell.update(quantity="2", filled_quantity="2", status="Filled",
                    submission="Accepted", exchange_order_id="101", updated_at_ms=5000,
                    fills=[{**trade, "fill_id": "03000000-0000-4000-8000-000000000002"}])
        local.update(pending_order=None, signed_quantity="0", fees_usdt="0.301",
                     realized_pnl_usdt="1")
        remote.update(executed_quantity="2", uncommitted_suffix=[])
        known.update(pending_client_order=None)
        known["remote_projection"].update(signed_quantity="0", uncommitted_fill_count=0)
        known["observed_account"].update(available_usdt="250.699", position_quantity="0",
                                         isolated_wallet="0")
        orders["orders"][-1]["executed_quantity"] = "2"
    known["local_snapshot"] = copy.deepcopy(local)
    repeat = copy.deepcopy(history)
    repeat["income_audit"]["income_observation"].update(first_end_ms=9000, second_end_ms=9500)
    repeat["order_history_observation"].update(first_end_ms=10000, second_end_ms=11000)
    return args, plan, local, history, repeat


class FlatTests(unittest.TestCase):
    def setUp(self):
        self.args, self.plan, self.local, self.history, self.repeat = flat_fixture()
        self.repeat_local = copy.deepcopy(self.local)
        tmp = tempfile.TemporaryDirectory(prefix="apexes-flat-review-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.args.output = self.root / "bundle"
        self.args.bundle = self.args.output
        self.args.repeat_inspection_exit_code = 0
        self.args.repeat_audit_exit_code = 0

    def inputs(self):
        inputs = {"plan": self.plan, "inspection": storage.encoded(self.local),
                  "audit": storage.encoded(self.history),
                  "repeat_inspection": storage.encoded(self.repeat_local),
                  "repeat_audit": storage.encoded(self.repeat)}
        for key, raw in inputs.items():
            setattr(self.args, key + "_sha256", r.sha(raw))
        return inputs

    def review(self):
        return flat.review(self.args, self.inputs())

    def refuse(self, pattern):
        with self.assertRaisesRegex(r.Refusal, pattern):
            self.review()

    def assert_denied(self, report):
        for flag in flat.DENIED:
            self.assertIs(report[flag], False, flag)
        self.assertIs(report["original_owner_inspection_required"], True)

    def test_complete_flat_terminal_candidate(self):
        result = self.review()
        self.assert_denied(result)
        self.assertEqual(result["disposition"], "flat_terminal_history_candidate")
        self.assertEqual(result["original_phase"], "execution_unresolved")
        self.assertEqual(result["terminal_order_count"], 2)
        self.assertEqual(result["durable_projection"],
                         {"signed_quantity": "0", "realized_pnl_usdt": "1",
                          "fees_usdt": "0.301", "trade_count": 2})
        self.assertEqual(result["observed_wallet_usdt"], "250.699")
        self.assertEqual(result["first_observation"]["history_second_end_ms"], 8000)
        self.assertEqual(result["repeat_observation"]["income_first_end_ms"], 9000)
        self.assertEqual(result, self.review())
        self.assertNotIn("remote_known_orders", json.dumps(result))
        self.assertNotIn("fill_id", json.dumps(result))

    def test_empty_journal_candidate_not_proof_of_no_external_activity(self):
        self.args, self.plan, self.local, self.history, self.repeat = flat_fixture(empty=True)
        self.args.repeat_inspection_exit_code = self.args.repeat_audit_exit_code = 0
        self.repeat_local = copy.deepcopy(self.local)
        result = self.review()
        self.assertEqual(result["disposition"], "flat_empty_journal_candidate")
        self.assertEqual(result["terminal_order_count"], 0)
        self.assertEqual(result["durable_projection"]["trade_count"], 0)
        self.assert_denied(result)

    def test_pending_order_rejected_even_if_projected_flat(self):
        self.args, self.plan, self.local, _, self.history = scoped_fixture()
        self.args.repeat_inspection_exit_code = self.args.repeat_audit_exit_code = 0
        self.local["orders"][-1]["quantity"] = "2"
        known = self.history["income_audit"]["known_order_audit"]
        known["local_snapshot"] = copy.deepcopy(self.local)
        remote = known["remote_known_orders"][-1]
        remote["executed_quantity"] = remote["uncommitted_suffix"][0]["quantity"] = "2"
        known["remote_projection"]["signed_quantity"] = "0"
        known["observed_account"].update(position_quantity="0", isolated_wallet="0",
                                         available_usdt="250.699")
        self.history["order_history_observation"]["orders"][-1]["executed_quantity"] = "2"
        self.refuse("no original pending")

    def test_nonflat_terminal_journal_rejected(self):
        self.local["orders"][-1].update(quantity="1", filled_quantity="1")
        self.local["orders"][-1]["fills"][0]["quantity"] = "1"
        self.local["signed_quantity"] = "1"
        known = self.history["income_audit"]["known_order_audit"]
        known["local_snapshot"] = copy.deepcopy(self.local)
        known["remote_known_orders"][-1]["executed_quantity"] = "1"
        known["remote_projection"]["signed_quantity"] = "1"
        known["observed_account"]["position_quantity"] = "1"
        self.history["order_history_observation"]["orders"][-1]["executed_quantity"] = "1"
        self.refuse("flat terminal account")

    def test_wallet_and_baseline_require_full_availability(self):
        known = self.history["income_audit"]["known_order_audit"]
        known["observed_account"]["available_usdt"] = "250"
        self.refuse("wallet must be fully available")
        known["observed_account"]["available_usdt"] = "250.699"
        self.local["startup_baseline"]["available_usdt"] = "249"
        known["local_snapshot"] = copy.deepcopy(self.local)
        self.refuse("baseline must be fully available")

    def test_reused_or_overlapping_audit_refused(self):
        self.repeat = copy.deepcopy(self.history)
        self.refuse("repeat audit must follow")
        self.repeat["income_audit"]["income_observation"].update(first_end_ms=8000, second_end_ms=8500)
        self.repeat["order_history_observation"].update(first_end_ms=9000, second_end_ms=10000)
        self.refuse("repeat audit must follow")

    def test_changed_journal_identity_refused_even_if_same_projection(self):
        self.repeat_local["orders"][-1]["fills"][0]["fill_id"] = "03000000-0000-4000-8000-000000000099"
        self.repeat["income_audit"]["known_order_audit"]["local_snapshot"] = copy.deepcopy(self.repeat_local)
        self.refuse("durable journal changed")

    def test_new_observed_income_identity_or_remote_timestamp_refused(self):
        self.repeat["income_audit"]["income_observation"]["rows"][0]["transaction_id"] = 19
        self.refuse("stable full history")
        self.repeat["income_audit"]["income_observation"]["rows"][0]["transaction_id"] = 20
        self.repeat["income_audit"]["known_order_audit"]["remote_known_orders"][-1]["updated_at_ms"] = 5001
        self.repeat["order_history_observation"]["orders"][-1]["updated_at_ms"] = 5001
        self.refuse("stable full history")

    def test_full_history_required_in_both_observations(self):
        self.repeat = self.repeat["income_audit"]
        self.refuse("history receipt required")

    def test_pins_and_exit_codes_are_independent(self):
        for name in flat.INPUTS:
            with self.subTest(name=name):
                inputs = self.inputs()
                setattr(self.args, name + "_sha256", "0" * 64)
                with self.assertRaisesRegex(r.Refusal, "selected bytes"):
                    flat.review(self.args, inputs)
                if name != "plan":
                    inputs = self.inputs()
                    setattr(self.args, name + "_exit_code", 1)
                    with self.assertRaisesRegex(r.Refusal, "process status"):
                        flat.review(self.args, inputs)
                    setattr(self.args, name + "_exit_code", 0)

    def test_noncanonical_inspection_refused(self):
        inputs = self.inputs()
        raw = json.dumps(self.local, sort_keys=True).encode()
        inputs["inspection"] = raw
        self.args.inspection_sha256 = r.sha(raw)
        with self.assertRaisesRegex(r.Refusal, "canonical native"):
            flat.review(self.args, inputs)

    def test_nested_authority_refused(self):
        self.repeat["resume_authorized"] = True
        self.refuse("resume_authorized")

    def prepare(self):
        inputs = self.inputs()
        for name, raw in inputs.items():
            path = self.root / name
            path.write_bytes(raw)
            path.chmod(0o600)
            setattr(self.args, name, path)
        return inputs

    def capture(self):
        inputs = self.prepare()
        captured = flat.capture(self.args)
        self.args.readiness_sha256 = captured["readiness_sha256"]
        self.args.manifest_sha256 = captured["manifest_sha256"]
        return captured, inputs

    def test_private_bundle_round_trip_and_exact_members(self):
        captured, inputs = self.capture()
        self.assertEqual(captured, flat.verify_bundle(self.args))
        self.assert_denied(captured)
        self.assertEqual(stat.S_IMODE(self.args.bundle.stat().st_mode), 0o700)
        self.assertEqual(set(os.listdir(self.args.bundle)), flat.members())
        for name, filename in flat.INPUTS.items():
            self.assertEqual((self.args.bundle / filename).read_bytes(), inputs[name])
        for filename in flat.members():
            self.assertEqual(stat.S_IMODE((self.args.bundle / filename).stat().st_mode), 0o600)
        with self.assertRaises(FileExistsError):
            flat.capture(self.args)

    def test_manifest_tampering_even_with_updated_pin_refused(self):
        self.capture()
        path = self.args.bundle / flat.MANIFEST
        changed = r.decode_artifact(path.read_bytes())
        changed["ownership_release_authorized"] = True
        path.write_bytes(storage.encoded(changed))
        self.args.manifest_sha256 = r.sha(path.read_bytes())
        with self.assertRaisesRegex(r.Refusal, "manifest reconstruction"):
            flat.verify_bundle(self.args)

    def test_report_tampering_even_with_updated_pin_refused(self):
        self.capture()
        path = self.args.bundle / flat.REPORT
        changed = r.decode_artifact(path.read_bytes())
        changed["disposition"] = "authorized"
        path.write_bytes(storage.encoded(changed))
        self.args.readiness_sha256 = r.sha(path.read_bytes())
        with self.assertRaisesRegex(r.Refusal, "report reconstruction"):
            flat.verify_bundle(self.args)

    def test_bundle_membership_and_independent_pin_refusal(self):
        self.capture()
        extra = self.args.bundle / "extra"
        extra.touch()
        with self.assertRaisesRegex(r.Refusal, "member"):
            flat.verify_bundle(self.args)
        extra.unlink()
        self.args.repeat_audit_sha256 = self.args.audit_sha256
        with self.assertRaisesRegex(r.Refusal, "SHA-256 mismatch"):
            flat.verify_bundle(self.args)

    def test_private_inputs_and_no_overwrite_incomplete_capture(self):
        self.prepare()
        self.args.repeat_audit.chmod(0o644)
        with self.assertRaises(r.Refusal):
            flat.capture(self.args)
        self.assertFalse(self.args.output.exists())
        self.args.repeat_audit.chmod(0o600)
        with patch.object(storage, "write_member", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                flat.capture(self.args)
        self.assertFalse((self.args.bundle / flat.MANIFEST).exists())
        with self.assertRaises(FileExistsError):
            flat.capture(self.args)
        self.args.manifest_sha256 = self.args.readiness_sha256 = "a" * 64
        with self.assertRaises(r.Refusal):
            flat.verify_bundle(self.args)

    def test_symlinked_bundle_member_refused(self):
        self.capture()
        path = self.args.bundle / flat.INPUTS["audit"]
        path.unlink()
        path.symlink_to(self.args.audit)
        with self.assertRaises(r.Refusal):
            flat.verify_bundle(self.args)

    def test_cli_review_verify_capture_and_verify_bundle(self):
        self.prepare()
        args = self.args
        script = Path(flat.__file__).resolve()
        command = [sys.executable, "-B", str(script)]
        paths, pins = [], []
        for name in flat.INPUTS:
            flag = name.replace("_", "-")
            paths += ["--" + flag, str(getattr(args, name))]
            pins += ["--" + flag + "-sha256", getattr(args, name + "_sha256")]
            if name != "plan":
                pins += ["--" + flag + "-exit-code", str(getattr(args, name + "_exit_code"))]
        for name in ("product", "owner_sha256", "runtime_database_sha256", "epoch", "session_id"):
            pins += ["--" + name.replace("_", "-"), str(getattr(args, name))]
        def run(action, flags, expected=0):
            result = subprocess.run([*command, action, *flags], capture_output=True,
                                    check=False, timeout=10)
            self.assertEqual(result.returncode, expected, result.stderr)
            return result
        reviewed = run("review", paths + pins)
        self.assert_denied(json.loads(reviewed.stdout))
        report = self.root / "report"
        report.write_bytes(reviewed.stdout)
        report.chmod(0o600)
        report_pin = r.sha(reviewed.stdout)
        self.assertEqual(reviewed.stdout, run("verify", paths + pins + [
            "--readiness", str(report), "--readiness-sha256", report_pin]).stdout)
        captured = run("capture", paths + pins + ["--output", str(args.output)])
        result = json.loads(captured.stdout)
        self.assertEqual(result["readiness_sha256"], report_pin)
        verified = run("verify-bundle", pins + ["--bundle", str(args.output),
                       "--readiness-sha256", report_pin, "--manifest-sha256",
                       result["manifest_sha256"]])
        self.assertEqual(captured.stdout, verified.stdout)
        refusal = run("verify", paths + pins + ["--readiness", str(report),
                      "--readiness-sha256", "0" * 64], 1)
        self.assertFalse(refusal.stdout)


if __name__ == "__main__":
    unittest.main()
