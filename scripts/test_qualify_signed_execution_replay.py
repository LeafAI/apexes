"""Fixture orchestration checks; the native private PostgreSQL test is separate."""
import argparse
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import canary_audit as audit
import qualify_signed_execution_replay as fixture
import replay_execution_export as replay


class FixtureTests(unittest.TestCase):
    def test_contiguous_half_open_partition_retains_original_selection(self):
        first = "2026-12-07T00:00:00Z"
        split = "2026-12-07T00:00:00.000000001Z"
        last = "2026-12-07T00:00:01Z"
        coverage, windows = fixture.fixture_windows(first, split, last)
        self.assertEqual(coverage, fixture.interval(first, last))
        self.assertEqual(windows, [fixture.interval(first, split), fixture.interval(split, last)])

    def test_invalid_partition_bounds_refuse(self):
        first = "2026-12-07T00:00:00Z"
        last = "2026-12-07T00:00:01Z"
        for split in (first, last, "2026-12-06T23:59:59Z", "not-a-time"):
            with self.subTest(split=split), self.assertRaises(ValueError):
                fixture.fixture_windows(first, split, last)

    def test_fixture_copy_requires_native_magic_and_exclusive_destination(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source"
            target = root / "target"
            source.write_bytes(b"\x7fELFfixture")
            source.chmod(0o777)
            fixture.fixture_copy(source, target)
            self.assertEqual(target.read_bytes(), source.read_bytes())
            self.assertEqual(target.stat().st_mode & 0o777, 0o500)
            with self.assertRaises(FileExistsError):
                fixture.fixture_copy(source, target)
            wrong = root / "wrong"
            source.write_bytes(b"#!/bin/sh")
            with self.assertRaisesRegex(ValueError, "native"):
                fixture.fixture_copy(source, wrong)

    def test_file_pin_binds_bytes_not_name_only(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "selected"
            path.write_bytes(b"first")
            first = fixture.file_pin(path)
            path.write_bytes(b"second")
            self.assertEqual(first["name"], fixture.file_pin(path)["name"])
            self.assertNotEqual(first["sha256"], fixture.file_pin(path)["sha256"])

    def test_manifest_mutation_refuses_before_any_native_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = root / "manifest.json"
            # Check the gate independently of the complete strict parser.
            manifest.write_bytes(b"changed")
            (root / "fixture-receipt.json").write_bytes(audit.canonical({
                "manifest_sha256": "0" * 64,
                "native_exporter_sha256": "0" * 64,
            }))
            args = argparse.Namespace(directory=root, label="journal-drift")
            with patch.object(fixture.windows, "manifest", return_value={}), \
                    patch.object(fixture, "verify_report_entry") as run:
                with self.assertRaisesRegex(ValueError, "inventory changed"):
                    fixture.refuse(args, {})
                run.assert_not_called()

    def test_native_refusal_must_not_publish_a_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            exporter = root / "exporter"
            exporter.write_bytes(b"fixture")
            entry = {name: {"name": name, "sha256": "0" * 64}
                     for name in ("selection", "report", "signature")}
            manifest = {"public_key": {"name": "public"}, "signer_key_sha256": "a" * 64}
            output = root / "receipt"
            with patch.object(fixture, "command", return_value=None):
                self.assertIsNone(fixture.verify_report_entry(root, entry, manifest,
                                                              exporter, output, {}, 1))
                output.write_bytes(b"unexpected")
                with self.assertRaisesRegex(ValueError, "published"):
                    fixture.verify_report_entry(root, entry, manifest, exporter, output, {}, 1)

    def test_missing_database_url_refuses_without_running_fixture(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(fixture, "capture") as capture:
            args = ["capture", "--directory", "/unused", "--exporter", "/unused",
                    "--identity", "a" * 64, "--journal", "b" * 64,
                    "--first", "a", "--split", "b", "--last", "c",
                    "--order-id", "a", "--fill-id", "b", "--expected-code", "0"]
            with patch("sys.stderr"):
                self.assertEqual(fixture.main(args), 1)
            capture.assert_not_called()

    def test_restricted_environment_keeps_only_selected_database_url(self):
        environment = {replay.URL_ENV: "fixture", "PGPASSWORD": "do-not-copy",
                       "APEXES_CRED_MAINNET_API_KEY": "do-not-copy"}
        self.assertEqual(replay.child_environment(environment),
                         {replay.URL_ENV: "fixture", "PATH": os.defpath, "LC_ALL": "C"})


if __name__ == "__main__":
    unittest.main()
