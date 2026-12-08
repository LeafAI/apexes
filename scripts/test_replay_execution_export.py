"""Bounded restricted exporter replay, using a disposable signed fixture."""
import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import attest_execution_export as attest
import canary_audit as audit
import replay_execution_export as replay
from test_attest_execution_export import selection, report, WINDOW


class TypedReportTests(unittest.TestCase):
    def verify(self, original, actual, code=0, window=None):
        return replay.verify_replay(audit.canonical(selection(window)), original, actual, code)

    def test_exact_and_semantic_bytes_distinguished(self):
        original = audit.canonical(report())
        self.assertTrue(self.verify(original, original)["exact_report_bytes_matched"])
        actual = json.dumps(report(), indent=2).encode()
        result = self.verify(original, actual)
        self.assertTrue(result["typed_report_matched"])
        self.assertFalse(result["exact_report_bytes_matched"])
        self.assertEqual(result["replayed_report_sha256"], attest.sha(actual))

    def test_typed_comparison_retains_decimal_scale_and_arrays(self):
        original = report()
        for key, value in (("fees_by_asset", {"USDT": "0.2"}),
                           ("submission_state_counts", {"Accepted": 2}),
                           ("order_status_counts", {"Filled": 1}),
                           ("filled_quantity_by_symbol_side", [])):
            changed = copy.deepcopy(original)
            changed["report"]["value"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.verify(audit.canonical(original), audit.canonical(changed))

    def test_boolean_integer_substitution_refused(self):
        original = report()
        changed = copy.deepcopy(original)
        changed["report"]["value"]["order_status_counts"]["Filled"] = True
        with self.assertRaisesRegex(ValueError, "differs"):
            self.verify(audit.canonical(original), audit.canonical(changed))

    def test_replay_cannot_change_snapshot_journal(self):
        original = report()
        changed = copy.deepcopy(original)
        changed["report"]["value"]["journal_sha256"] = "c"*64
        with self.assertRaises(ValueError):
            self.verify(audit.canonical(original), audit.canonical(changed))

    def test_warning_exit_preserved(self):
        original = audit.canonical(report(WINDOW, False))
        self.assertTrue(self.verify(original, original, 2, WINDOW)["typed_report_matched"])
        with self.assertRaisesRegex(ValueError, "status"):
            self.verify(original, original, 0, WINDOW)

    def test_duplicate_keys_refused(self):
        raw = audit.canonical(report())
        actual = raw.replace(b'"schema_version":1', b'"schema_version":1,"schema_version":1', 1)
        with self.assertRaises(ValueError):
            self.verify(raw, actual)


@unittest.skipUnless(os.sys.platform == "linux", "Linux descriptor execution")
class SignedReplayTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.private = self.root / "private.pem"
        self.public = self.root / "public.pem"
        self.selection = self.root / "selection.json"
        self.report = self.root / "report.json"
        self.signature = self.root / "signature.bin"
        self.exporter = self.root / "exporter"
        self.output = self.root / "receipt.json"
        self.openssl("genpkey", "-algorithm", "ED25519", "-out", self.private)
        self.openssl("pkey", "-in", self.private, "-pubout", "-out", self.public)
        der = self.openssl("pkey", "-pubin", "-in", self.public, "-outform", "DER")
        self.fingerprint = hashlib.sha256(der).hexdigest()
        self.environment = {replay.URL_ENV: "fixture://restricted",
                            "APEXES_CRED_MAINNET_API_KEY": "must-not-inherit",
                            "PGPASSWORD": "must-not-inherit",
                            "LD_PRELOAD": "must-not-inherit"}
        self.sign()

    def openssl(self, *args):
        return subprocess.run(["openssl", *map(str, args)], capture_output=True,
                              check=True, timeout=10).stdout

    def sign(self, window=None, reconciled=True, pin=True):
        chosen = selection(window)
        if not pin:
            chosen.pop("expected_journal_sha256")
        self.selection.write_bytes(audit.canonical(chosen))
        self.report.write_bytes(audit.canonical(report(window, reconciled)))
        statement = attest.validate_export(self.selection.read_bytes(), self.report.read_bytes())
        message = self.root / "message.bin"
        message.write_bytes(attest.message(statement))
        self.openssl("pkeyutl", "-sign", "-inkey", self.private, "-rawin",
                     "-in", message, "-out", self.signature)
        self.code = statement["reported_exit_code"]
        self.fixture_exporter()

    def fixture_exporter(self, extra="", output=None, code=None):
        payload = self.report.read_bytes() if output is None else output
        code = self.code if code is None else code
        # The fixture executable checks that only the selected database URL
        # reaches the child and the selection copy is exact and private.
        self.exporter.write_text(
            "#!/usr/bin/python3\nimport os, sys, pathlib\n"
            "assert set(os.environ) == {'APEXES_EXECUTION_REPORT_POSTGRES_URL', 'PATH', 'LC_ALL'}\n"
            "assert os.environ['APEXES_EXECUTION_REPORT_POSTGRES_URL'] == 'fixture://restricted'\n"
            "p = pathlib.Path(sys.argv[1])\n"
            f"assert p.read_bytes() == {self.selection.read_bytes()!r}\n"
            "assert p.stat().st_mode & 0o777 == 0o600\n"
            "assert p.parent == pathlib.Path.cwd()\n"
            + extra + "\n"
            f"sys.stdout.buffer.write({payload!r})\n"
            f"sys.exit({code})\n")
        self.exporter.chmod(0o700)

    def args(self):
        return argparse.Namespace(
            selection=self.selection, selection_sha256=attest.sha(self.selection.read_bytes()),
            report=self.report, report_sha256=attest.sha(self.report.read_bytes()),
            public_key=self.public, signature=self.signature, signer_key_sha256=self.fingerprint,
            exporter=self.exporter, exporter_sha256=attest.sha(self.exporter.read_bytes()),
            output=self.output)

    def review(self, args=None):
        return replay.review(args or self.args(), self.environment)

    def test_complete_and_window_exact_replay(self):
        for window in (None, WINDOW):
            self.sign(window)
            args = self.args()
            result = self.review(args)
            self.assertEqual(result["statement"]["window"], window)
            self.assertTrue(result["signature_verified"])
            self.assertTrue(result["selected_exporter_replay_matched"])
            self.assertTrue(result["exact_report_bytes_matched"])
            self.assertFalse(result["exporter_build_provenance_verified"])
            self.assertFalse(result["exchange_reconciliation_verified"])
            self.assertEqual(self.output.read_bytes(), audit.canonical(result))
            self.assertEqual(self.output.stat().st_mode & 0o777, 0o600)
            self.output.unlink()

    def test_no_overwrite(self):
        self.output.write_bytes(b"original")
        with self.assertRaises(FileExistsError):
            self.review()
        self.assertEqual(self.output.read_bytes(), b"original")

    def test_signature_and_journal_pin_checked_before_exporter(self):
        with patch.object(replay, "bounded_export") as run:
            self.signature.write_bytes(b"\0"*64)
            with self.assertRaises(ValueError):
                self.review()
            run.assert_not_called()
            self.sign(pin=False)
            with self.assertRaisesRegex(ValueError, "journal digest"):
                self.review()
            run.assert_not_called()
        self.assertFalse(self.output.exists())

    def test_wrong_exporter_digest_and_symlink_refused(self):
        args = self.args()
        args.exporter_sha256 = "0"*64
        with self.assertRaisesRegex(ValueError, "digest"):
            self.review(args)
        alias = self.root / "alias"
        alias.symlink_to(self.exporter)
        args = self.args()
        args.exporter = alias
        with self.assertRaises(OSError):
            self.review(args)

    def test_unsafe_executable_modes_and_hardlinks(self):
        for mode in (0o600, 0o722, 0o4700):
            self.exporter.chmod(mode)
            with self.assertRaises(ValueError):
                self.review()
        self.exporter.chmod(0o700)
        os.link(self.exporter, self.root / "hardlink")
        with self.assertRaises(ValueError):
            self.review()
        self.assertFalse(self.output.exists())

    def test_selected_exporter_identity_change_refused(self):
        args = self.args()
        with replay.pinned_exporter(args.exporter, args.exporter_sha256) as fd:
            self.assertGreater(fd, 0)
        with self.assertRaisesRegex(ValueError, "changed"):
            with replay.pinned_exporter(args.exporter, args.exporter_sha256):
                self.exporter.write_bytes(self.exporter.read_bytes() + b"\n")
        self.assertFalse(self.output.exists())

    def test_sealed_exporter_copy_resists_in_place_writes(self):
        args = self.args()
        with replay.pinned_exporter(args.exporter, args.exporter_sha256) as fd:
            with self.assertRaises(OSError):
                os.write(fd, b"x")
            with self.assertRaises(OSError):
                os.ftruncate(fd, 0)
            code, output = replay.bounded_export(fd, self.selection.read_bytes(), self.environment)
            self.assertEqual(code, 0)
            self.assertEqual(output, self.report.read_bytes())

    def test_missing_environment_fails_before_execution(self):
        with patch.object(replay, "bounded_export") as run:
            for env in ({}, {replay.URL_ENV: ""}, {replay.URL_ENV: "bad\0value"}):
                with self.assertRaises(ValueError):
                    replay.review(self.args(), env)
            run.assert_not_called()

    def test_signed_warning_exit_and_mismatch(self):
        self.sign(WINDOW, False)
        self.assertEqual(self.review()["statement"]["reported_exit_code"], 2)
        self.output.unlink()
        self.fixture_exporter(code=0)
        with self.assertRaisesRegex(ValueError, "status"):
            self.review()
        self.assertFalse(self.output.exists())

    def test_export_failure_stderr_not_forwarded(self):
        self.fixture_exporter(extra="sys.stderr.write('private database URL')", code=1)
        with self.assertRaisesRegex(ValueError, "^restricted exporter refused$"):
            self.review()
        self.assertFalse(self.output.exists())

    def test_valid_but_different_report_refused(self):
        changed = json.loads(self.report.read_bytes())
        changed["report"]["value"]["fees_by_asset"] = {"USDT": "0.21"}
        self.fixture_exporter(output=audit.canonical(changed))
        with self.assertRaisesRegex(ValueError, "differs"):
            self.review()
        self.assertFalse(self.output.exists())

    def test_output_bound_and_empty_output(self):
        self.fixture_exporter(extra="sys.stdout.buffer.write(b'x' * 4096)")
        args = self.args()
        with replay.pinned_exporter(args.exporter, args.exporter_sha256) as fd:
            with self.assertRaisesRegex(ValueError, "capacity"):
                replay.bounded_export(fd, self.selection.read_bytes(), self.environment, maximum=64)
        self.fixture_exporter(output=b"")
        with self.assertRaisesRegex(ValueError, "refused"):
            self.review()

    def test_timeout_kills_exporter(self):
        self.fixture_exporter(extra="import time; time.sleep(10)")
        args = self.args()
        with replay.pinned_exporter(args.exporter, args.exporter_sha256) as fd:
            with self.assertRaisesRegex(ValueError, "timed out"):
                replay.bounded_export(fd, self.selection.read_bytes(), self.environment, timeout=0.1)
        self.assertFalse(self.output.exists())

    def test_cli_warning_receipt_and_sanitized_failure(self):
        self.sign(WINDOW, False)
        args = self.args()
        command = ["python3", str(Path(replay.__file__))]
        for key, value in vars(args).items():
            command += ["--" + key.replace("_", "-"), str(value)]
        result = subprocess.run(command, env={replay.URL_ENV: self.environment[replay.URL_ENV], "PATH": os.defpath},
                                capture_output=True, timeout=15)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertTrue(json.loads(result.stdout)["typed_report_matched"])
        self.output.unlink()
        self.exporter.write_bytes(b"changed")
        result = subprocess.run(command, env={replay.URL_ENV: self.environment[replay.URL_ENV], "PATH": os.defpath},
                                capture_output=True, timeout=15)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b"")
        self.assertEqual(result.stderr, b"signed execution export replay refused\n")
        self.assertFalse(self.output.exists())


if __name__ == "__main__":
    unittest.main()
