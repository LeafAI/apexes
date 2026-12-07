"""Archive-backed audit receipts must retain independent original selections."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import bundle_futures_demo_evidence as storage
import review_futures_demo_archived_audit as a
import review_futures_demo_flat_readiness as flat
import review_futures_demo_operator as r
from test_review_futures_demo_paired_audit import pair_fixture


class ArchivedAuditTests(unittest.TestCase):
    def setUp(self):
        self.args, self.plan, self.inspection, paired = pair_fixture()
        self.args.archive_sha256 = "b" * 64
        self.args.preservation_exit_code = self.args.archived_audit_exit_code = 0
        plan, local = map(r.decode_artifact, (self.plan, self.inspection))
        identity = {key: plan[key] for key in ("product", "schema", "owner_sha256", "strategy_sha256",
                    "migration_database_sha256", "runtime_database_sha256")}
        identity["plan_sha256"] = r.sha(self.plan)
        self.preserved = {
            **dict.fromkeys(a.ARCHIVE_DENIED, False),
            "local_archive_version": a.ARCHIVE_VERSION,
            "action": "preserve-local-archive", "identity": identity,
            "epoch": self.args.epoch, "session_id": self.args.session_id,
            "archive_sha256": self.args.archive_sha256, "archive_bytes": 4096,
            "order_count": len(local["orders"]),
            "fill_count": sum(len(o["fills"]) for o in local["orders"]),
            "local_archive_readback_verified": True,
            "original_owner_inspection_required": True,
        }
        self.audit = {
            **dict.fromkeys(a.DENIED, False),
            "archived_audit_version": a.VERSION, "action": "audit-archived-flat",
            "archive": {**copy.deepcopy(self.preserved), "action": "inspect-local-archive"},
            "confirmed_inspection_sha256": r.sha(self.inspection),
            "paired_flat_audit": paired,
            "archive_and_live_journal_rechecked_under_same_guard": True,
            "original_owner_inspection_required": True,
        }

    def inputs(self):
        raw = (self.plan, self.inspection, storage.encoded(self.preserved), storage.encoded(self.audit))
        for key, value in zip(a.INPUTS, raw):
            setattr(self.args, key + "_sha256", r.sha(value))
        return raw

    def review(self):
        return a.review(self.args, *self.inputs())

    def refuse(self, pattern):
        with self.assertRaisesRegex(r.Refusal, pattern):
            self.review()

    def test_exact_archive_and_paired_candidate_never_authorize_release(self):
        result = self.review()
        self.assertEqual(result, self.review())
        self.assertEqual(result["archive_sha256"], self.args.archive_sha256)
        self.assertTrue(result["local_archive_receipt_consistency_verified"])
        self.assertFalse(result["archive_database_independently_verified"])
        self.assertFalse(result["archive_and_live_journal_same_guard_independently_verified"])
        self.assertEqual(result["disposition"], "flat_terminal_history_candidate")
        for flag in flat.DENIED | a.DENIED:
            self.assertIs(result[flag], False)
        self.assertNotIn("paired_flat_audit", json.dumps(result))

    def test_archive_pin_identity_and_readback(self):
        self.args.archive_sha256 = "a" * 64
        self.refuse("independent archive digest")
        self.args.archive_sha256 = "b" * 64
        self.audit["archive"]["identity"]["migration_database_sha256"] = "f" * 64
        self.refuse("archive receipt identity")
        self.audit["archive"]["identity"] = copy.deepcopy(self.preserved["identity"])
        self.audit["archive"]["archive_bytes"] += 1
        self.refuse("readback differs")
        self.audit["archive"]["archive_bytes"] -= 1
        self.audit["archive"]["fill_count"] += 1
        self.refuse("archive fill count differs")

    def test_both_receipts_must_deny_every_authority(self):
        for flag in a.ARCHIVE_DENIED:
            self.preserved[flag] = True
            self.refuse(flag)
            self.preserved[flag] = False
            self.audit["archive"][flag] = True
            self.refuse(flag)
            self.audit["archive"][flag] = False
        for flag in a.DENIED:
            self.audit[flag] = True
            self.refuse(flag)
            self.audit[flag] = False

    def test_original_inspection_and_nested_observations_cannot_be_replaced(self):
        self.audit["confirmed_inspection_sha256"] = "f" * 64
        self.refuse("original inspection digest differs")
        self.audit["confirmed_inspection_sha256"] = r.sha(self.inspection)
        paired = self.audit["paired_flat_audit"]
        paired["repeat_history_audit"] = paired["first_history_audit"]
        self.refuse("repeat audit must follow")

    def test_pin_and_nonzero_exit_refused(self):
        raw = self.inputs()
        self.args.preservation_sha256 = "0" * 64
        with self.assertRaisesRegex(r.Refusal, "preservation selected bytes"):
            a.review(self.args, *raw)
        self.args.archived_audit_exit_code = 1
        self.refuse("archived_audit process status")
        self.args.archived_audit_exit_code = 0
        self.args.preservation_exit_code = 1
        self.refuse("preservation process status")

    def test_cli_exact_private_receipts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            flags = []
            for key, raw in zip(a.INPUTS, self.inputs()):
                path = root / key
                path.write_bytes(raw)
                path.chmod(0o600)
                flag = key.replace("_", "-")
                flags += ["--" + flag, str(path), "--" + flag + "-sha256", r.sha(raw)]
                if key != "plan":
                    flags += ["--" + flag + "-exit-code", "0"]
            for key in ("product", "owner_sha256", "runtime_database_sha256",
                        "epoch", "session_id", "archive_sha256"):
                flags += ["--" + key.replace("_", "-"), str(getattr(self.args, key))]
            command = [sys.executable, "-B", str(Path(a.__file__).resolve()), *flags]
            result = subprocess.run(command, capture_output=True, check=False, timeout=10)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), self.review())
            (root / "preservation").chmod(0o644)
            result = subprocess.run(command, capture_output=True, check=False, timeout=10)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(result.stdout)


if __name__ == "__main__":
    unittest.main()
