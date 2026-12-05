"""Synthetic fixtures only: no customer balances or regulatory claims."""
import copy
import json
import os
from pathlib import Path
import tempfile
import subprocess
import sys
import unittest
from unittest.mock import patch

import report_export as export


class ReportExportTests(unittest.TestCase):
    def setUp(self):
        self.report = {
            "schema_version": 1, "account": "fixture-account", "sequence": 5,
            "journal_sha256": "a" * 64,
            "opening": {"USD": "100.000", "BTC": "0"},
            "closing": {"USD": "89.95", "BTC": "0.00000001"},
            "gross_spent": {"USD": "10"}, "gross_received": {"BTC": "0.00000001"},
            "fees": {"USD": "0.05"}, "unique_fills": 1, "repeated_fills": 0,
            "applied": 3, "refused": 1, "frozen_operations": 1,
            "last_applied_reconciliation": 3, "working_orders": 0,
            "frozen": True, "exposure": None,
            "exceptions": [
                {"sequence": 2, "operation": "00000000-0000-0000-0000-000000000001",
                 "command": "reserve", "outcome": "refused", "newly_frozen": False},
                {"sequence": 5, "operation": "00000000-0000-0000-0000-000000000002",
                 "command": "fill", "outcome": "frozen", "newly_frozen": True},
            ],
        }
        self.policy = {
            "schema_version": 1, "policy_id": "fixture-policy", "jurisdiction": "fixture-region",
            "review_reference": "fixture-review", "reviewer": "reviewer-1", "prepared_by": "operator-1",
            "account": self.report["account"], "purpose": "internal_review",
            "scope": "genesis_to_head", "source_sha256": "",
            "journal_sha256": self.report["journal_sha256"], "sequence": 5,
        }

    def inputs(self):
        source = export.canonical(self.report)
        self.policy["source_sha256"] = export.digest(source)
        policy = export.canonical(self.policy)
        return source, policy, export.digest(source), export.digest(policy)

    def build(self):
        return export.build(*self.inputs())

    def test_deterministic_export_and_native_values(self):
        first = self.build()
        self.assertEqual(first, self.build())
        self.assertEqual(first["balances.csv"].decode(),
                         "asset,opening,closing,gross_spent,gross_received,fees\n"
                         "BTC,0,0.00000001,0,0.00000001,0\n"
                         "USD,100.000,89.95,10,0,0.05\n")
        summary = json.loads(first["summary.json"])
        self.assertTrue(summary["frozen"])
        self.assertFalse(summary["regulatory_approval"])
        self.assertFalse(summary["submission_authorized"])
        self.assertIn(b"frozen,true\n", first["exceptions.csv"])

    def test_strict_report_validation(self):
        original = copy.deepcopy(self.report)
        for field, value in (
            ("sequence", True), ("sequence", 10001), ("applied", 2),
            ("repeated_fills", 4), ("frozen", "false"),
            ("closing", {"USD": "89.96", "BTC": "0.00000001"}),
            ("fees", {"USD": "1e-2"}), ("fees", {"USD": 0.05}),
            ("opening", {"=HYPERLINK": "1"}), ("last_applied_reconciliation", 0),
            ("schema_version", 3),
        ):
            with self.subTest(field=field, value=value):
                self.report = copy.deepcopy(original)
                self.report[field] = value
                with self.assertRaises(ValueError):
                    self.build()

    def test_strict_exception_validation(self):
        original = copy.deepcopy(self.report)
        for field, value in (
            ("sequence", 2), ("sequence", 3), ("operation", original["exceptions"][0]["operation"]),
            ("outcome", "applied"), ("command", "unknown"),
            ("newly_frozen", "true"),
        ):
            with self.subTest(field=field):
                self.report = copy.deepcopy(original)
                self.report["exceptions"][1][field] = value
                with self.assertRaises(ValueError):
                    self.build()

    def test_schema_v2_exports_and_validates_deterministic_refusal_reasons(self):
        self.report = copy.deepcopy(self.report)
        self.report["schema_version"] = 2
        self.report["exceptions"][0]["refusal_reason"] = "insufficient_available_balance"
        self.report["exceptions"][1]["refusal_reason"] = None
        payloads = self.build()
        self.assertIn(
            b"sequence,operation,command,outcome,newly_frozen,refusal_reason\n",
            payloads["exceptions.csv"],
        )
        self.assertIn(b"insufficient_available_balance\n", payloads["exceptions.csv"])
        self.assertIn(b"frozen,true,\n", payloads["exceptions.csv"])

        for index, reason in ((0, None), (0, "unknown_reason"), (1, "invalid_reservation")):
            self.report["exceptions"][index]["refusal_reason"] = reason
            with self.subTest(index=index, reason=reason), self.assertRaises(ValueError):
                self.build()

    def test_schema_v1_keeps_legacy_exception_csv_columns(self):
        payloads = self.build()
        self.assertIn(
            b"sequence,operation,command,outcome,newly_frozen\n",
            payloads["exceptions.csv"],
        )
        self.assertNotIn(b"refusal_reason", payloads["exceptions.csv"])

    def test_policy_independence_and_exact_source(self):
        original = copy.deepcopy(self.policy)
        for field, value in (
            ("reviewer", self.policy["prepared_by"]), ("account", "other-account"),
            ("scope", "daily"), ("purpose", "regulatory_submission"),
            ("journal_sha256", "b" * 64), ("sequence", 4), ("jurisdiction", "=formula"),
        ):
            with self.subTest(field=field):
                self.policy = copy.deepcopy(original)
                self.policy[field] = value
                with self.assertRaises(ValueError):
                    self.build()
        self.policy = original
        source, policy, source_hash, policy_hash = self.inputs()
        with self.assertRaises(ValueError):
            export.build(source + b" ", policy, source_hash, policy_hash)
        with self.assertRaises(ValueError):
            export.build(source, policy + b" ", source_hash, policy_hash)

    def test_duplicate_and_nonfinite_json(self):
        for raw in (b'{"a":1,"a":2}', b'{"a":NaN}', b'{"a":1.5}', '{"a":1}'.encode('utf-16'), b'\xff'):
            with self.assertRaises(ValueError):
                export.parse_json(raw)

    def test_private_bundle_exact_verification_and_refusal(self):
        source, policy, source_hash, policy_hash = self.inputs()
        payloads = export.build(source, policy, source_hash, policy_hash)
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "bundle"
            export.export_bundle(directory, payloads)
            self.assertEqual(directory.stat().st_mode & 0o777, 0o700)
            for file in directory.iterdir():
                self.assertEqual(file.stat().st_mode & 0o777, 0o600)
            self.assertEqual(export.verify_bundle(directory, source_hash, policy_hash), payloads)
            with self.assertRaises(FileExistsError):
                export.export_bundle(directory, payloads)
            (directory / "extra").touch()
            with self.assertRaises(ValueError):
                export.verify_bundle(directory, source_hash, policy_hash)
            (directory / "extra").unlink()
            target = directory / "balances.csv"
            target.write_bytes(b"tampered")
            with self.assertRaises(ValueError):
                export.verify_bundle(directory, source_hash, policy_hash)
            target.unlink()
            original = Path(tmp) / "balances.csv"
            original.write_bytes(payloads["balances.csv"])
            target.symlink_to(original)
            with self.assertRaises(ValueError):
                export.verify_bundle(directory, source_hash, policy_hash)

    def test_unsafe_inputs_and_size_bounds(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "target"
            target.write_bytes(b"abc")
            self.assertEqual(export.read_bytes(target, 3), b"abc")
            with self.assertRaises(ValueError):
                export.read_bytes(target, 2)
            leaf = root / "leaf"
            leaf.symlink_to(target)
            with self.assertRaises(ValueError):
                export.read_bytes(leaf)
            leaf.unlink()
            os.link(target, leaf)
            with self.assertRaises(ValueError):
                export.read_bytes(leaf)
            leaf.unlink()
            os.mkfifo(leaf)
            with self.assertRaises(ValueError):
                export.read_bytes(leaf)
            with self.assertRaises(ValueError):
                export.read_bytes(root)
            self.assertEqual(target.read_bytes(), b"abc")

    def test_bundle_refuses_wide_permissions_and_aliased_files(self):
        source, policy, source_hash, policy_hash = self.inputs()
        payloads = export.build(source, policy, source_hash, policy_hash)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bundle = root / "bundle"
            export.export_bundle(bundle, payloads)
            bundle.chmod(0o755)
            with self.assertRaises(ValueError):
                export.verify_bundle(bundle, source_hash, policy_hash)
            bundle.chmod(0o700)
            file = bundle / "source.json"
            file.chmod(0o644)
            with self.assertRaises(ValueError):
                export.verify_bundle(bundle, source_hash, policy_hash)
            file.chmod(0o600)
            alias = root / "alias"
            os.link(file, alias)
            with self.assertRaises(ValueError):
                export.verify_bundle(bundle, source_hash, policy_hash)
            alias.unlink()
            alias.symlink_to(bundle, target_is_directory=True)
            with self.assertRaises(ValueError):
                export.verify_bundle(alias, source_hash, policy_hash)
            self.assertEqual(export.verify_bundle(bundle, source_hash, policy_hash), payloads)

    def test_observed_file_change_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "source"
            target.write_bytes(b"abc")
            original = os.fstat
            calls = 0
            def changed(fd):
                nonlocal calls
                calls += 1
                if calls == 2:
                    target.write_bytes(b"changed")
                return original(fd)
            with patch.object(export.os, "fstat", side_effect=changed):
                with self.assertRaises(ValueError):
                    export.read_bytes(target)

    def test_observed_inventory_change_is_refused(self):
        source, policy, source_hash, policy_hash = self.inputs()
        with tempfile.TemporaryDirectory() as tmp:
            bundle = Path(tmp) / "bundle"
            export.export_bundle(bundle, export.build(source, policy, source_hash, policy_hash))
            original = export.read_bytes
            def changed(path, *args, **kwargs):
                result = original(path, *args, **kwargs)
                if path == "manifest.json":
                    (bundle / "unexpected").touch()
                return result
            with patch.object(export, "read_bytes", side_effect=changed):
                with self.assertRaises(ValueError):
                    export.verify_bundle(bundle, source_hash, policy_hash)

    def test_directory_replacement_is_refused(self):
        source, policy, source_hash, policy_hash = self.inputs()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bundle = root / "bundle"
            payloads = export.build(source, policy, source_hash, policy_hash)
            export.export_bundle(bundle, payloads)
            original = export.read_bytes
            def replaced(path, *args, **kwargs):
                result = original(path, *args, **kwargs)
                if path == "manifest.json" and not (root / "old").exists():
                    bundle.rename(root / "old")
                    export.export_bundle(bundle, payloads)
                return result
            with patch.object(export, "read_bytes", side_effect=replaced):
                with self.assertRaises(ValueError):
                    export.verify_bundle(bundle, source_hash, policy_hash)

    def test_cli_receipt_and_sanitized_failure(self):
        source, policy, source_hash, policy_hash = self.inputs()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_path, policy_path = root / "source.json", root / "policy.json"
            source_path.write_bytes(source)
            policy_path.write_bytes(policy)
            shared = ["--directory", str(root / "bundle"),
                      "--source-sha256", source_hash, "--policy-sha256", policy_hash]
            command = [sys.executable, str(Path(export.__file__).resolve())]
            result = subprocess.run(command + ["export", *shared, "--source", str(source_path),
                                               "--policy", str(policy_path)],
                                    capture_output=True, timeout=5, check=True)
            receipt = json.loads(result.stdout)
            self.assertFalse(receipt["submission_authorized"])
            result = subprocess.run(command + ["verify", *shared],
                                    capture_output=True, timeout=5, check=True)
            self.assertEqual(json.loads(result.stdout), receipt)
            (root / "bundle" / "summary.json").write_text("private-fixture-invalid")
            result = subprocess.run(command + ["verify", *shared], capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 2)
            self.assertNotIn(b"private-fixture", result.stderr)
            self.assertNotIn(str(root).encode(), result.stderr)
            self.assertEqual(result.stdout, b"")

    def test_export_refuses_observed_destination_replacement(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            directory = root / "bundle"
            original = export.os.fsync
            changed = False
            def replace(fd):
                nonlocal changed
                original(fd)
                if not changed:
                    changed = True
                    directory.rename(root / "old")
                    directory.mkdir(mode=0o700)
                    (directory / "sentinel").write_bytes(b"untouched")
            with patch.object(export.os, "fsync", side_effect=replace):
                with self.assertRaises(ValueError):
                    export.export_bundle(directory, self.build())
            self.assertEqual(list(directory.iterdir()), [directory / "sentinel"])
            self.assertEqual((directory / "sentinel").read_bytes(), b"untouched")
            self.assertTrue((root / "old").is_dir())
            self.assertFalse((root / "old" / "manifest.json").exists())

    def test_export_refuses_changed_earlier_leaf(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "bundle"
            original = export.os.fsync
            calls = 0
            def change(fd):
                nonlocal calls
                original(fd)
                calls += 1
                if calls == 2:
                    (directory / "balances.csv").write_bytes(b"changed")
            with patch.object(export.os, "fsync", side_effect=change):
                with self.assertRaises(ValueError):
                    export.export_bundle(directory, self.build())
            self.assertTrue(directory.exists())

    def test_interrupted_write_preserves_incomplete_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "bundle"
            with patch.object(export.os, "fsync", side_effect=OSError("fixture")):
                with self.assertRaises(OSError):
                    export.export_bundle(directory, self.build())
            self.assertTrue(directory.is_dir())
            self.assertFalse((directory / "manifest.json").exists())


if __name__ == "__main__":
    unittest.main()
