"""Disposable HTTP, private receipt retention, and independent-head review."""
from contextlib import closing, contextmanager
import datetime as dt
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import unittest
from unittest.mock import patch

import canary_audit as audit
import collect_fleet_observations as fleet
import fleet_receipt_archive as archive
import record_fleet_incidents as history
import test_record_fleet_incidents as fixtures
from test_collect_fleet_observations import view


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        fixtures.HistoryTests.setUp(self)
        self.args.receipt_archive = self.root / "receipts"
        self.args.receipt_archive.mkdir(mode=0o700)
        self.selected = fleet.config(self.raw)

    record = fixtures.HistoryTests.record
    inspect = fixtures.HistoryTests.inspect

    def review(self, entry):
        self.args.head_sha256 = entry["sha256"]
        return history.review_archive(self.args)

    def receipt_path(self, entry):
        return self.args.receipt_archive / (entry["body"]["fleet_receipt_sha256"] + ".json")

    def rehash_last(self, entry, mutate):
        body = dict(entry["body"])
        mutate(body)
        raw = audit.canonical(body)
        pin = history.sha(history.DOMAIN + raw)
        with closing(sqlite3.connect(self.args.history)) as c, c:
            c.execute("UPDATE sweeps SET body=?, digest=? WHERE seq=?", (raw, pin, body["sequence"]))
        return {"body": body, "sha256": pin}

    def test_actual_receipt_preimages_and_private_offline_review(self):
        observed = []
        def collect(args):
            receipt, end = fleet.collect(args, environment=self.env)
            observed.append(audit.canonical(receipt))
            return receipt, end
        first = history.record(self.args, collect)
        self.a.changes.update(halted=True, blocks_submissions=True, health_phase="Halted")
        self.b.status = 503
        second = history.record(self.args, collect)
        for i, entry in enumerate((first, second)):
            path = self.receipt_path(entry)
            self.assertEqual(path.read_bytes(), observed[i])
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertTrue(entry["receipt_archived"])
            self.assertIn(b'"equity":"100.25"', observed[i])
        result = self.review(second)
        self.assertEqual(result["sweep_count"], 2)
        self.assertEqual(result["referenced_receipt_count"], 2)
        self.assertEqual(result["unreferenced_file_count"], 0)
        self.assertTrue(result["exact_receipt_preimages_verified"])
        self.assertTrue(result["incident_projections_verified"])
        self.assertTrue(result["head_pin_matches"])
        for flag in ("source_authenticity_verified", "independent_custody_verified",
                     "continuous_coverage", "trading_authorization", "acknowledgement_authorized"):
            self.assertIs(result[flag], False)
        wire = audit.canonical(result)
        for value in (self.a.token, self.b.token, str(self.root), "100.25", "strategy_pnl"):
            self.assertNotIn(value.encode(), wire)
        self.assertEqual(len(self.a.calls), 2)
        self.assertEqual(len(self.b.calls), 2)

    def test_optional_archive_default_never_retains_financial_receipts(self):
        self.args.receipt_archive = None
        first = self.record()
        self.assertFalse(first["receipt_archived"])
        self.assertNotIn(b"100.25", self.args.history.read_bytes())
        self.args.receipt_archive = self.root / "receipts"
        self.args.head_sha256 = first["sha256"]
        with self.assertRaises(FileNotFoundError):
            history.review_archive(self.args)
        self.assertEqual(list(self.args.receipt_archive.iterdir()), [])

    def test_missing_or_changed_head_refuses_before_receipt_access(self):
        first = self.record()
        for pin in (None, "0" * 64, "A" * 64):
            self.args.head_sha256 = pin
            with patch.object(archive.Archive, "read", side_effect=AssertionError("unexpected archive read")):
                with self.assertRaises(ValueError):
                    history.review_archive(self.args)
        self.assertTrue(self.review(first)["head_pin_matches"])

    def test_missing_tampered_symlink_and_hardlink_preimages_refused(self):
        first = self.record()
        path = self.receipt_path(first)
        original = path.read_bytes()
        path.write_bytes(original + b" ")
        with self.assertRaisesRegex(ValueError, "digest"):
            self.review(first)
        path.unlink()
        with self.assertRaises(FileNotFoundError):
            self.review(first)
        target = self.root / "outside.json"
        target.write_bytes(original)
        target.chmod(0o600)
        path.symlink_to(target)
        with self.assertRaises(ValueError):
            self.review(first)
        path.unlink()
        os.link(target, path)
        with self.assertRaises(ValueError):
            self.review(first)
        path.unlink()
        self.assertEqual(target.read_bytes(), original)

    def test_invalid_archive_admission_before_network(self):
        directory = self.args.receipt_archive
        directory.chmod(0o755)
        with self.assertRaises(ValueError):
            self.record()
        directory.chmod(0o700)
        alias = self.root / "alias"
        alias.symlink_to(directory, target_is_directory=True)
        self.args.receipt_archive = alias
        with self.assertRaises(OSError):
            self.record()
        self.args.receipt_archive = directory
        (directory / "unselected-file").write_bytes(b"bad")
        with self.assertRaises(ValueError):
            self.record()
        self.assertEqual(len(self.a.calls), 0)
        self.assertEqual(len(self.b.calls), 0)

    def test_archive_capacity_refuses_before_polling(self):
        first = self.record()
        self.args.head_sha256 = first["sha256"]
        with patch.object(archive, "MAX_FILES", 1):
            with self.assertRaisesRegex(ValueError, "full"):
                self.record()
        self.assertEqual(len(self.a.calls), 1)
        self.assertEqual(self.review(first)["sweep_count"], 1)

    def test_failed_archive_write_never_commits_journal_entry(self):
        first = self.record()
        self.args.head_sha256 = first["sha256"]
        with patch.object(archive.Archive, "retain", side_effect=OSError("disposable full disk")):
            with self.assertRaises(OSError):
                self.record()
        self.assertEqual(self.inspect()["sweep_count"], 1)
        second = self.record()
        self.assertEqual(second["body"]["sequence"], 2)
        self.assertTrue(self.review(second)["exact_receipt_preimages_verified"])

    def test_retained_orphan_not_counted_as_observation(self):
        first = self.record()
        self.args.head_sha256 = first["sha256"]
        receipt, end = fleet.collect(self.args, environment=self.env)
        raw = audit.canonical(receipt)
        archive.validate(raw, self.selected, self.args.config_sha256, end)
        with archive.open_archive(self.args.receipt_archive) as selected_archive:
            pin = selected_archive.retain(raw)
            self.assertEqual(selected_archive.retain(raw), pin)
        result = self.review(first)
        self.assertEqual(result["sweep_count"], 1)
        self.assertEqual(result["referenced_receipt_count"], 1)
        self.assertEqual(result["unreferenced_file_count"], 1)

    def test_failed_database_commit_leaves_only_unreferenced_preimage(self):
        first = self.record()
        self.args.head_sha256 = first["sha256"]
        original = history.database

        @contextmanager
        def rollback(path, *, write):
            with original(path, write=write) as connection:
                yield connection
                if write:
                    raise OSError("disposable commit failure")

        with patch.object(history, "database", rollback):
            with self.assertRaises(OSError):
                self.record()
        report = self.review(first)
        self.assertEqual(report["sweep_count"], 1)
        self.assertEqual(report["unreferenced_file_count"], 1)
        second = self.record()
        self.assertEqual(second["body"]["sequence"], 2)
        self.assertEqual(self.review(second)["unreferenced_file_count"], 1)

    def test_existing_corrupt_receipt_is_never_replaced(self):
        first = self.record()
        path = self.receipt_path(first)
        original = path.read_bytes()
        path.write_bytes(b"corrupted")
        with archive.open_archive(self.args.receipt_archive) as selected_archive:
            with self.assertRaisesRegex(ValueError, "digest"):
                selected_archive.retain(original)
        self.assertEqual(path.read_bytes(), b"corrupted")

    def test_identical_unavailable_receipt_may_be_referenced_twice(self):
        self.a.status = self.b.status = 503
        first = self.record()
        self.args.head_sha256 = first["sha256"]
        second = self.record()
        self.assertEqual(first["body"]["fleet_receipt_sha256"], second["body"]["fleet_receipt_sha256"])
        result = self.review(second)
        self.assertEqual(result["sweep_count"], 2)
        self.assertEqual(result["referenced_receipt_count"], 1)
        self.assertEqual(result["unreferenced_file_count"], 0)

    def test_rehashed_wrong_projection_refuses_even_with_selected_head(self):
        first = self.record()
        def alter(body):
            body["states"] = [dict(row, health="halted") for row in body["states"]]
            body["changes"] = history.transitions([], body["states"])
        changed = self.rehash_last(first, alter)
        self.args.head_sha256 = changed["sha256"]
        self.assertEqual(self.inspect()["sweep_count"], 1)
        with self.assertRaisesRegex(ValueError, "incident projection differs"):
            self.review(changed)

    def test_rehashed_wrong_totals_refused_by_semantic_recomputation(self):
        first = self.record()
        receipt = json.loads(self.receipt_path(first).read_bytes())
        receipt["subtotals"][0]["equity"] = "9999999"
        with archive.open_archive(self.args.receipt_archive) as selected_archive:
            pin = selected_archive.retain(audit.canonical(receipt))
        changed = self.rehash_last(first, lambda b: b.update(fleet_receipt_sha256=pin))
        with self.assertRaisesRegex(ValueError, "rollup differs"):
            self.review(changed)

    def test_real_cli_opt_in_retention_and_credential_free_review(self):
        command = ["python3", "-B", str(Path(history.__file__)), "record",
                   "--config", str(self.config), "--config-sha256", self.args.config_sha256,
                   "--history", str(self.args.history), "--receipt-archive", str(self.args.receipt_archive)]
        result = subprocess.run(command, capture_output=True, env=dict(os.environ, **self.env), timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        entry = json.loads(result.stdout)
        self.assertTrue(entry["receipt_archived"])
        self.assertTrue(self.receipt_path(entry).exists())
        command[3] = "review-archive"
        command.extend(["--head-sha256", entry["sha256"]])
        env = {k: v for k, v in os.environ.items() if k not in self.env}
        result = subprocess.run(command, capture_output=True, env=env, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(json.loads(result.stdout)["head_pin_matches"])
        self.assertEqual(len(self.a.calls), 1)
        self.receipt_path(entry).unlink()
        result = subprocess.run(command, capture_output=True, env=env, timeout=10)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b"")
        self.assertEqual(result.stderr, b"Fleet incident history refused\n")


class ReceiptValidationTests(unittest.TestCase):
    def test_stale_at_rollup_is_verified_without_restoring_money(self):
        selected = [fixtures.selection()]
        now = dt.datetime.now(dt.timezone.utc)
        end = int(now.timestamp()) * 1_000_000_000 + now.microsecond * 1000
        row = view(selected[0], observed_at=(now-dt.timedelta(seconds=3)).isoformat(),
                   snapshot_at=(now-dt.timedelta(seconds=6)).isoformat())
        result = fleet.build_receipt(selected, [row], end, "a"*64)
        raw = audit.canonical(result)
        self.assertEqual(archive.validate(raw, selected, "a"*64, end), result)
        self.assertIsNone(result["sessions"][0]["observation"]["equity"])
        self.assertFalse(result["sessions"][0]["fresh_at_rollup"])
        self.assertEqual(result["counts"]["fresh_priced"], 0)

    def test_exact_v2_transport_selection_without_touching_private_keys(self):
        selected = [dict(fixtures.selection(), tls={
            "server_ca":{"path":"/private/ca.pem","sha256":"b"*64},
            "client_cert":{"path":"/private/client.pem","sha256":"c"*64},
            "client_key":"/private/never-read.pem",
        })]
        now = dt.datetime.now(dt.timezone.utc)
        end = int(now.timestamp()) * 1_000_000_000 + now.microsecond * 1000
        row = view(selected[0], observed_at=now.isoformat(), snapshot_at=now.isoformat())
        result = fleet.build_receipt(selected, [row], end, "a"*64)
        raw = audit.canonical(result)
        self.assertEqual(archive.validate(raw, selected, "a"*64, end), result)
        self.assertNotIn(b"/private", raw)
        self.assertEqual(result["schema_version"], 2)
        for key, value in (("selected_transport","loopback_http"), ("client_cert_sha256","d"*64),
                           ("server_ca_sha256","d"*64)):
            changed = json.loads(raw)
            changed["sessions"][0][key] = value
            with self.assertRaisesRegex(ValueError, "rollup differs"):
                archive.validate(audit.canonical(changed), selected, "a"*64, end)


if __name__ == "__main__":
    unittest.main()
