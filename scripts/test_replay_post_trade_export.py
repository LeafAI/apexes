"""Synthetic replay-bound export tests; no database or exchange access."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import replay_post_trade_export as replay
import report_export as export


class Fixture(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.selected = {"account": "fixture-account", "sequence": 3,
                         "journal_sha256": "a"*64}
        self.report = {
            **self.selected, "schema_version": 1,
            "opening": {"USDT": "100", "BTC": "0"},
            "closing": {"USDT": "89.9", "BTC": "1"},
            "gross_spent": {"USDT": "10"}, "gross_received": {"BTC": "1"},
            "fees": {"USDT": "0.1"}, "unique_fills": 1, "repeated_fills": 0,
            "applied": 2, "refused": 1, "frozen_operations": 0,
            "last_applied_reconciliation": None, "working_orders": 0,
            "frozen": False, "exposure": None,
            "exceptions": [{"sequence": 3, "operation": "00000000-0000-0000-0000-000000000001",
                            "command": "reserve", "outcome": "refused", "newly_frozen": False}],
        }
        self.source = (json.dumps(self.report, indent=2)+"\n").encode()
        self.policy = {
            **self.selected, "schema_version": 1, "policy_id": "synthetic-policy",
            "jurisdiction": "synthetic-region", "review_reference": "fixture-review",
            "reviewer": "reviewer", "prepared_by": "operator",
            "purpose": "internal_review", "scope": "genesis_to_head",
            "source_sha256": export.digest(self.source),
        }
        self.selection_path = self.root / "selected.json"
        self.selection_path.write_bytes(export.canonical(self.selected))
        self.evidence_path = self.root / "evidence.json"
        self.evidence_path.write_bytes(b"synthetic stand-in bytes, not a real journal\n")
        self.policy_path = self.root / "policy.json"
        self.policy_path.write_bytes(export.canonical(self.policy))
        self.binary = self.root / "verifier"
        self.destination = self.root / "bundle"
        self.make_binary(self.source)

    def make_binary(self, output, prefix="", suffix=""):
        # Stand-in checks exact selected inputs and outputs the chosen bytes.
        # This is not a reimplementation of the Rust journal verifier.
        self.binary.write_text("#!" + sys.executable + "\nimport sys, pathlib, os\n"
                               "assert len(sys.argv) == 3\n"
                               "assert pathlib.Path(sys.argv[1]).read_bytes() == "
                               + repr(self.selection_path.read_bytes()) + "\n"
                               "assert pathlib.Path(sys.argv[2]).read_bytes() == "
                               + repr(self.evidence_path.read_bytes()) + "\n"
                               "assert set(os.environ) <= {'PATH', 'HOME', 'LC_ALL', '__CF_USER_TEXT_ENCODING'}\n"
                               + prefix + "\nsys.stdout.buffer.write(" + repr(output) + ")\n"
                               + suffix + "\n")
        self.binary.chmod(0o700)

    def args(self):
        return {name: value for key, path in (
            ("binary", self.binary), ("selection", self.selection_path),
            ("evidence", self.evidence_path), ("policy", self.policy_path)
        ) for name, value in ((key if key == "binary" else key+"_path", path),
                             (key+"_sha", export.digest(path.read_bytes())))}

    def run_action(self, action="export", **overrides):
        options = self.args()
        options.update(overrides)
        return replay.run(action, self.destination, **options)

    def test_export_and_reexecute_verify_identical_receipt(self):
        result = self.run_action()
        self.assertEqual(result, self.run_action("verify"))
        self.assertEqual(result["report_sha256"], export.digest(self.source))
        self.assertEqual(result["journal_sha256"], self.selected["journal_sha256"])
        self.assertEqual(result["selection_sha256"], self.args()["selection_sha"])
        self.assertEqual(result["evidence_sha256"], self.args()["evidence_sha"])
        self.assertEqual(result["verifier_sha256"], self.args()["binary_sha"])
        self.assertEqual(result["manifest_sha256"], export.digest(
            (self.destination / "manifest.json").read_bytes()))
        self.assertEqual((self.destination / "source.json").read_bytes(), self.source)
        self.assertEqual(len(result["files"]), 6)
        self.assertIs(result["offline_journal_reexecuted"], True)
        for name in ("independent_source_provenance_verified", "external_exchange_reconciled",
                     "regulatory_approval", "submission_authorized", "deployment_authorized"):
            self.assertIs(result[name], False)
        self.assertNotIn("synthetic stand-in bytes", json.dumps(result))

    def test_replay_bound_export_preserves_schema_v2_refusal_reason_codes(self):
        self.report["schema_version"] = 2
        self.report["exceptions"][0]["refusal_reason"] = "insufficient_available_balance"
        self.source = export.canonical(self.report)
        self.policy["source_sha256"] = export.digest(self.source)
        self.policy_path.write_bytes(export.canonical(self.policy))
        self.make_binary(self.source)
        result = self.run_action()
        self.assertTrue(result["offline_journal_reexecuted"])
        exceptions = (self.destination / "exceptions.csv").read_bytes()
        self.assertIn(b"newly_frozen,refusal_reason\n", exceptions)
        self.assertIn(b"insufficient_available_balance\n", exceptions)

    def test_wrong_selected_digests_prevent_export(self):
        for key in ("binary_sha", "selection_sha", "evidence_sha", "policy_sha"):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "digest"):
                self.run_action(**{key: "0"*64})
            self.assertFalse(self.destination.exists())

    def test_policy_must_bind_selected_account_sequence_and_journal(self):
        for key, value in (("account", "another"), ("sequence", 4), ("journal_sha256", "b"*64)):
            self.policy_path.write_bytes(export.canonical(dict(self.policy, **{key: value})))
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "policy"):
                self.run_action()
            self.assertFalse(self.destination.exists())

    def test_report_must_bind_exact_output_not_equivalent_json(self):
        self.make_binary(export.canonical(self.report))
        with self.assertRaisesRegex(ValueError, "source digest mismatch"):
            self.run_action()
        self.assertFalse(self.destination.exists())

    def test_report_identity_mismatch_even_with_selected_source_digest(self):
        for key, value in (("account", "another"), ("journal_sha256", "b"*64)):
            changed = dict(self.report, **{key: value})
            raw = export.canonical(changed)
            self.make_binary(raw)
            self.policy_path.write_bytes(export.canonical(dict(self.policy, source_sha256=export.digest(raw))))
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "journal selection"):
                self.run_action()
        self.assertFalse(self.destination.exists())

    def test_invalid_report_reconciliation_or_schema_refused(self):
        for modified in (dict(self.report, applied=1),
                         dict(self.report, closing={"USDT": "99"}),
                         dict(self.report, extra=True)):
            raw = export.canonical(modified)
            self.make_binary(raw)
            self.policy_path.write_bytes(export.canonical(dict(self.policy, source_sha256=export.digest(raw))))
            with self.assertRaises(ValueError):
                self.run_action()
        self.assertFalse(self.destination.exists())

    def test_verifier_nonzero_exit_and_output_refusal(self):
        self.make_binary(self.source, prefix="raise SystemExit(3)")
        with self.assertRaisesRegex(ValueError, "verifier refused"):
            self.run_action()
        self.make_binary(b"")
        with self.assertRaises(ValueError):
            self.run_action()
        self.assertFalse(self.destination.exists())

    def test_modified_private_input_refused(self):
        self.make_binary(self.source, prefix="pathlib.Path(sys.argv[2]).write_bytes(b'changed')")
        with self.assertRaisesRegex(ValueError, "inputs changed"):
            self.run_action()
        self.assertFalse(self.destination.exists())

    def test_reexecution_required_even_for_valid_existing_bundle(self):
        self.run_action()
        with patch.object(replay, "replay", side_effect=ValueError("replay unavailable")) as call:
            with self.assertRaisesRegex(ValueError, "replay unavailable"):
                self.run_action("verify")
            call.assert_called_once()
        self.make_binary(self.source+b" ")
        with self.assertRaisesRegex(ValueError, "source digest mismatch"):
            self.run_action("verify")

    def test_existing_destination_and_tampered_exports(self):
        self.run_action()
        with self.assertRaises(FileExistsError):
            self.run_action()
        for name in ("balances.csv", "exceptions.csv", "summary.json", "manifest.json", "source.json", "policy.json"):
            path = self.destination / name
            original = path.read_bytes()
            path.write_bytes(original+b" ")
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.run_action("verify")
            path.write_bytes(original)
        self.run_action("verify")

    def test_nonregular_input_and_nonexecutable_refused(self):
        link = self.root / "link"
        link.symlink_to(self.evidence_path)
        with self.assertRaises(ValueError):
            self.run_action(evidence_path=link)
        self.binary.chmod(0o600)
        with self.assertRaisesRegex(ValueError, "not executable"):
            self.run_action()
        self.assertFalse(self.destination.exists())

    def test_selection_strict_schema_and_size_bound(self):
        for changed in (dict(self.selected, extra=1), dict(self.selected, sequence=True),
                        dict(self.selected, account="=unsafe")):
            with self.assertRaises(ValueError):
                replay.selection(export.canonical(changed))
        with patch.object(replay, "MAX_EVIDENCE", 1), self.assertRaises(ValueError):
            self.run_action()
        self.assertFalse(self.destination.exists())

    def test_cli_success_and_refusal(self):
        options = self.args()
        arguments = [sys.executable, replay.__file__, "export", "--destination", str(self.destination)]
        for name in ("binary", "selection", "evidence", "policy"):
            arguments.extend(["--"+name, str(options[name if name == "binary" else name+"_path"]),
                              "--"+name+"-sha256", options[name+"_sha"]])
        completed = subprocess.run(arguments, capture_output=True, timeout=10)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertEqual(json.loads(completed.stdout), self.run_action("verify"))
        arguments[2] = "verify"
        arguments[-1] = "0"*64
        refused = subprocess.run(arguments, capture_output=True, timeout=10)
        self.assertEqual(refused.returncode, 1)
        self.assertEqual(refused.stdout, b"")
        self.assertIn(b"refused", refused.stderr)


if __name__ == "__main__":
    unittest.main()
