"""Synthetic receipt review tests; no PostgreSQL service or network access."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import verify_postgres_pitr_receipt as review


class ReceiptTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / "receipt.json"
        self.receipt = {
            "kind": "synthetic_postgres_named_pitr",
            "postgres": "postgres (PostgreSQL) 17.5",
            "base_backup_sha256": "a" * 64,
            "base_backup_file_count": 42,
            "wal_archive_sha256": "b" * 64,
            "wal_archive_file_count": 3,
            "archived_wal_segment_count": 3,
            "base_backup_manifest_verified": True,
            "wal_level": "replica",
            "archive_mode": "on",
            "target_wal_segment": "000000010000000100000002",
            "target_lsn": "1/2000001",
            "recovery_target_name": "apexes_pitr_target",
            "recovery_target_reached": True,
            "restored_rows": 2,
            "post_target_commit_excluded": True,
            "replay_lsn_after_promotion": None,
            "synthetic_restore_startup_ms": 123.456,
            "deployment_rpo_qualified": False,
            "deployment_rto_qualified": False,
        }

    def write(self, value=None, *, raw=None):
        if raw is None:
            raw = json.dumps(self.receipt if value is None else value).encode()
        self.path.write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    def test_exact_review_is_deterministic_and_non_authorizing(self):
        digest = self.write()
        result = review.verify(self.path, digest)
        self.assertEqual(result, review.verify(self.path, digest))
        self.assertEqual(result["receipt_sha256"], digest)
        self.assertEqual(result["base_backup_sha256"], "a" * 64)
        self.assertEqual(result["wal_archive_sha256"], "b" * 64)
        self.assertTrue(result["receipt_schema_validated"])
        for field in ("backup_bytes_verified", "deployment_rpo_qualified", "deployment_rto_qualified", "retention_authorized"):
            self.assertIs(result[field], False)
        self.assertEqual(set(self.root.iterdir()), {self.path})

    def test_every_required_field_and_unknown_field(self):
        for field in self.receipt:
            with self.subTest(field=field):
                changed = dict(self.receipt)
                del changed[field]
                with self.assertRaises(ValueError):
                    review.verify(self.path, self.write(changed))
        with self.assertRaises(ValueError):
            review.verify(self.path, self.write(dict(self.receipt, operator_approved=True)))

    def test_refuses_fabricated_scope_and_invalid_types(self):
        for field, value in (
            ("kind", "production_pitr"), ("postgres", "latest"),
            ("base_backup_sha256", "A" * 64), ("wal_archive_sha256", "bad"),
            ("base_backup_file_count", True), ("wal_archive_file_count", 0),
            ("archived_wal_segment_count", -1), ("restored_rows", 2.0),
            ("base_backup_manifest_verified", 1), ("recovery_target_reached", False),
            ("post_target_commit_excluded", False), ("deployment_rpo_qualified", True),
            ("deployment_rto_qualified", 0), ("wal_level", "minimal"),
            ("archive_mode", "off"), ("recovery_target_name", "other"),
            ("synthetic_restore_startup_ms", True), ("synthetic_restore_startup_ms", -1),
            ("synthetic_restore_startup_ms", 300001), ("replay_lsn_after_promotion", "invalid"),
        ):
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                review.verify(self.path, self.write(dict(self.receipt, **{field: value})))

    def test_wal_segment_boundary_and_lsn_syntax(self):
        for lsn, segment in (
            ("1/2000000", "000000010000000100000001"),
            ("1/0", "0000000100000000000000FF"),
            ("0/1", "000000010000000000000000"),
        ):
            with self.subTest(lsn=lsn):
                self.assertTrue(review.validate(dict(self.receipt, target_lsn=lsn, target_wal_segment=segment)))
        for lsn, segment in (
            ("0/0", "000000010000000000000000"),
            ("1/02000001", self.receipt["target_wal_segment"]),
            ("1/2000001", "000000000000000100000002"),
            ("1/2000001", "000000010000000100000003"),
            ("1/2000001", "0000000100000001000000ff"),
        ):
            with self.subTest(lsn=lsn, segment=segment), self.assertRaises(ValueError):
                review.validate(dict(self.receipt, target_lsn=lsn, target_wal_segment=segment))

    def test_digest_strict_json_and_size(self):
        digest = self.write()
        with self.assertRaises(ValueError):
            review.verify(self.path, "c" * 64)
        with self.assertRaises(ValueError):
            review.verify(self.path, digest.upper())
        for raw in (b'{"kind":1,"kind":2}', b'{"x":NaN}', b'\xff', b' ' * (review.MAX_RECEIPT + 1), b''):
            with self.subTest(raw=raw[:20]), self.assertRaises(ValueError):
                review.verify(self.path, self.write(raw=raw))
        raw = json.dumps(self.receipt).replace('123.456', '1e999').encode()
        with self.assertRaises(ValueError):
            review.verify(self.path, self.write(raw=raw))

    def test_unsafe_path_refusals(self):
        digest = self.write()
        alias = self.root / "alias"
        os.link(self.path, alias)
        with self.assertRaises(ValueError):
            review.verify(self.path, digest)
        alias.unlink()
        alias.symlink_to(self.path)
        with self.assertRaises(OSError):
            review.verify(alias, digest)
        alias.unlink()
        os.mkfifo(alias)
        with self.assertRaises(ValueError):
            review.verify(alias, digest)
        store = self.root / "store"
        store.mkdir()
        self.path.rename(store / self.path.name)
        linked = self.root / "linked"
        linked.symlink_to(store, target_is_directory=True)
        with self.assertRaises(OSError):
            review.verify(linked / self.path.name, digest)

    def test_late_replacement_refused(self):
        digest = self.write()
        original = review.validate
        def replaced(value):
            result = original(value)
            raw = self.path.read_bytes()
            self.path.rename(self.root / "old")
            self.path.write_bytes(raw)
            return result
        with patch.object(review, "validate", side_effect=replaced), self.assertRaises(ValueError):
            review.verify(self.path, digest)

    def test_cli_refuses_without_echoing_paths(self):
        digest = self.write()
        command = [sys.executable, str(Path(review.__file__)), str(self.path), "--sha256"]
        result = subprocess.run(command + [digest], capture_output=True, check=True, timeout=5)
        self.assertTrue(json.loads(result.stdout)["receipt_schema_validated"])
        result = subprocess.run(command + ["0" * 64], capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b"")
        self.assertNotIn(str(self.root).encode(), result.stderr)


if __name__ == "__main__":
    unittest.main()
