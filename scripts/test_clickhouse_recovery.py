"""Fail-closed synthetic ClickHouse recovery guards (no Docker required)."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import clickhouse_recovery_fixture as fixture
import qualify_clickhouse_backup as recovery


class RecoveryTests(unittest.TestCase):
    def test_extracts_actual_seven_schemas(self):
        self.assertEqual(set(fixture.schema()), set(fixture.SEED))
        self.assertEqual(set(fixture.schema()), set(fixture.ORDERS))
        self.assertEqual(sum(fixture.COUNTS.values()), 11)
        self.assertIn("Nullable(UInt64)", fixture.schema()["depth_updates"])
        self.assertIn("Decimal(38, 10)", fixture.schema()["trades"])

    def test_missing_duplicate_or_wrong_ddl_refused(self):
        good = 'const DDL: &str = "CREATE TABLE IF NOT EXISTS trades\n(x UInt64)";'
        for text in ("", good + "\n" + good, good.replace("trades", "ticks")):
            with self.assertRaises(RuntimeError):
                fixture.extract(text, "DDL", "trades")

    def test_archive_empty_symlink_and_oversize_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "archive"
            path.write_bytes(b"")
            with self.assertRaises(RuntimeError):
                recovery.archive_identity(path)
            path.write_bytes(b"synthetic")
            self.assertEqual(recovery.archive_identity(path),
                             (9, recovery.digest(b"synthetic")))
            link = path.with_name("link")
            link.symlink_to(path)
            with self.assertRaises(RuntimeError):
                recovery.archive_identity(link)
            with patch.object(recovery, "MAX_ARCHIVE", 8):
                with self.assertRaises(RuntimeError):
                    recovery.archive_identity(path)

    def test_exact_restore_rejects_schema_and_row_mutations(self):
        original = {"trades": (2, b"columns", b"metadata", b"rows")}
        recovery.require_equal(original, original.copy())
        for mutated in ((1, b"columns", b"metadata", b"rows"),
                        (2, b"changed", b"metadata", b"rows"),
                        (2, b"columns", b"changed", b"rows"),
                        (2, b"columns", b"metadata", b"changed")):
            with self.assertRaises(RuntimeError):
                recovery.require_equal(original, {"trades": mutated})

    def test_native_status_must_indicate_completion(self):
        recovery.require_status(b"id\tBACKUP_CREATED\n", "BACKUP_CREATED")
        recovery.require_status(b"id\tRESTORED\n", "RESTORED")
        for result in (b"", b"id\tCREATING_BACKUP\n", b"id\tBACKUP_FAILED\n",
                       b"id\tBACKUP_CREATED\textra\n"):
            with self.assertRaises(RuntimeError):
                recovery.require_status(result, "BACKUP_CREATED")

    def test_snapshot_rejects_inventory_drift(self):
        class WrongInventory:
            def sql(self, *_args, **_kwargs):
                return b"trades\n"
        with self.assertRaises(RuntimeError):
            recovery.snapshot(WrongInventory())

    def test_snapshot_rejects_row_count_drift(self):
        class WrongCount:
            def sql(self, query, **_kwargs):
                if "system.tables" in query:
                    return ("\n".join(sorted(fixture.SOURCES)) + "\n").encode()
                return b"0\n"
        with self.assertRaises(RuntimeError):
            recovery.snapshot(WrongCount())


if __name__ == "__main__":
    unittest.main()
