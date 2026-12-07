"""Synthetic paired native report qualification; no exchange or database."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import bundle_futures_demo_evidence as storage
import review_futures_demo_flat_readiness as flat
import review_futures_demo_operator as r
import review_futures_demo_paired_audit as paired
from test_review_futures_demo_flat_readiness import flat_fixture


def pair_fixture(empty=False):
    args, plan, local, first, repeat = flat_fixture(empty=empty)
    report = {
        **dict.fromkeys(paired.DENIED, False),
        "flat_audit_version": paired.VERSION,
        "action": "audit-recovery-flat",
        "local_snapshot": copy.deepcopy(local),
        "first_history_audit": first,
        "repeat_history_audit": repeat,
        "final_account": copy.deepcopy(repeat["income_audit"]["known_order_audit"]["observed_account"]),
        "same_guard_repeated_flat_history_observed": True,
        "original_owner_inspection_required": True,
    }
    args.inspection_exit_code = args.paired_audit_exit_code = 0
    return args, plan, storage.encoded(local), report


class PairedTests(unittest.TestCase):
    def setUp(self):
        self.args, self.plan, self.inspection, self.report = pair_fixture()

    def pins(self):
        raw = storage.encoded(self.report)
        self.args.inspection_sha256 = r.sha(self.inspection)
        self.args.paired_audit_sha256 = r.sha(raw)
        return raw

    def review(self):
        return paired.review(self.args, self.plan, self.inspection, self.pins())

    def refuse(self, pattern):
        with self.assertRaisesRegex(r.Refusal, pattern):
            self.review()

    def test_one_outer_stdout_never_claims_independent_processes_or_authority(self):
        result = self.review()
        self.assertEqual(result["disposition"], "flat_terminal_history_candidate")
        self.assertTrue(result["single_paired_stdout_only"])
        self.assertTrue(result["same_guard_observation_reported"])
        self.assertFalse(result["same_guard_observation_independently_verified"])
        self.assertFalse(result["separate_inspections_independently_verified"])
        self.assertEqual(result["derived_first_history_sha256"],
                         r.sha(storage.encoded(self.report["first_history_audit"])))
        for flag in flat.DENIED:
            self.assertIs(result[flag], False)
        self.assertEqual(result, self.review())
        self.assertNotIn("local_snapshot", json.dumps(result))

    def test_empty_journal_distinct(self):
        self.args, self.plan, self.inspection, self.report = pair_fixture(empty=True)
        self.assertEqual(self.review()["disposition"], "flat_empty_journal_candidate")

    def test_original_snapshot_mismatch_and_final_account_drift(self):
        self.report["local_snapshot"]["epoch"] += 1
        self.refuse("original snapshot")
        self.report["local_snapshot"]["epoch"] -= 1
        for key in paired.ACCOUNT_FIELDS:
            with self.subTest(key=key):
                old = self.report["final_account"][key]
                self.report["final_account"][key] = "999"
                self.refuse("final account differs")
                self.report["final_account"][key] = old

    def test_each_authority_flag_and_outer_receipt_claim_required(self):
        for flag in paired.DENIED:
            self.report[flag] = True
            self.refuse(flag)
            self.report[flag] = False
        self.report["same_guard_repeated_flat_history_observed"] = False
        self.refuse("same_guard_repeated_flat_history_observed")

    def test_reused_nested_history_or_changed_bound_and_nested_authority(self):
        original = self.report["repeat_history_audit"]
        self.report["repeat_history_audit"] = self.report["first_history_audit"]
        self.refuse("repeat audit must follow")
        self.report["repeat_history_audit"] = original
        original["income_audit"]["income_observation"]["rows"][0]["transaction_id"] = 19
        self.refuse("stable full history")
        original["income_audit"]["income_observation"]["rows"][0]["transaction_id"] = 20
        original["resume_authorized"] = True
        self.refuse("resume_authorized")

    def test_independent_outer_pin_and_process_status(self):
        raw = self.pins()
        self.args.paired_audit_sha256 = "a" * 64
        with self.assertRaisesRegex(r.Refusal, "paired_audit selected bytes"):
            paired.review(self.args, self.plan, self.inspection, raw)
        self.args.paired_audit_exit_code = 1
        self.refuse("paired_audit process status")
        self.args.paired_audit_exit_code = 0
        self.args.inspection_exit_code = 1
        self.refuse("inspection process status")

    def test_cli_private_exact_bytes_and_no_receipt_rewrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            flags = []
            for key, raw in (("plan", self.plan), ("inspection", self.inspection),
                             ("paired_audit", self.pins())):
                path = root / key
                path.write_bytes(raw)
                path.chmod(0o600)
                flag = key.replace("_", "-")
                flags += ["--" + flag, str(path), "--" + flag + "-sha256", r.sha(raw)]
                if key != "plan":
                    flags += ["--" + flag + "-exit-code", "0"]
            for key in ("product", "owner_sha256", "runtime_database_sha256", "epoch", "session_id"):
                flags += ["--" + key.replace("_", "-"), str(getattr(self.args, key))]
            command = [sys.executable, "-B", str(Path(paired.__file__).resolve()), *flags]
            result = subprocess.run(command, capture_output=True, check=False, timeout=10)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), self.review())
            (root / "paired_audit").chmod(0o644)
            failed = subprocess.run(command, capture_output=True, check=False, timeout=10)
            self.assertNotEqual(failed.returncode, 0)
            self.assertFalse(failed.stdout)


if __name__ == "__main__":
    unittest.main()
