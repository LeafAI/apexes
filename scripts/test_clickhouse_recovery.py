"""Fail-closed synthetic ClickHouse recovery guards (no Docker required)."""
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import clickhouse_recovery_fixture as fixture
import clickhouse_recovery_container as container
import qualify_clickhouse_backup as recovery


class RecoveryTests(unittest.TestCase):
    def test_docker_failure_exposes_bounded_path_redacted_diagnostic(self):
        failure = subprocess.CompletedProcess(
            ["docker", "exec"], 1, b"", b"Code: 60. Missing table at /var/lib/clickhouse/data/db/table\nsecret detail"
        )
        target = ("/usr/bin/docker", "unix:///var/run/docker.sock", {"PATH": os.defpath})
        with patch.object(container, "docker_target", return_value=target), \
             patch.object(container, "capture", return_value=failure):
            with self.assertRaisesRegex(RuntimeError, r"Code: 60.*<path>") as raised:
                container.docker("exec", "container-id")
        self.assertNotIn("/var/lib/clickhouse", str(raised.exception))
        self.assertNotIn("secret detail", str(raised.exception))

    def test_extracts_actual_seven_schemas(self):
        self.assertEqual(set(fixture.schema()), set(fixture.SEED))
        self.assertEqual(set(fixture.schema()), set(fixture.ORDERS))
        self.assertEqual(sum(fixture.COUNTS.values()), 11)
        self.assertIn("Nullable(UInt64)", fixture.schema()["depth_updates"])
        self.assertIn("Decimal(38, 10)", fixture.schema()["trades"])
        for column in ("funding_rate", "funding_next_funding_time_ms", "funding_source_id",
                       "funding_source_payload_sha256", "funding_source_payload", "funding_received_at_ms"):
            self.assertIn(column, fixture.schema()["mark_prices"])
        self.assertIn("synthetic-funding-source-v1", fixture.SEED["mark_prices"])
        self.assertIn("0.0001", fixture.SEED["mark_prices"])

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

    def test_qualify_retains_only_after_successful_restore(self):
        raw = b'synthetic archive'
        expected = (len(raw), recovery.digest(raw))
        source, target = Mock(), Mock()
        source.__enter__ = Mock(return_value=source)
        source.__exit__ = Mock(return_value=False)
        target.__enter__ = Mock(return_value=target)
        target.__exit__ = Mock(return_value=False)
        source.sql.return_value = b'id\tBACKUP_CREATED\n'
        def export(path):
            path.write_bytes(raw)
            return expected
        source.export_archive.side_effect = export
        def sql(query):
            return b'0' if query.startswith('EXISTS') else b'id\tRESTORED\n'
        target.sql.side_effect = sql
        target.import_archive.return_value = expected
        snapshot = {table: (count, b'columns', b'metadata', b'rows')
                    for table, count in fixture.COUNTS.items()}
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'retained.zip'
            with patch.object(recovery, 'image_id', return_value='sha256:'+'a'*64), \
                 patch.object(recovery, 'Server', side_effect=[source, target]), \
                 patch.object(recovery, 'version', return_value='25.12.1.1'), \
                 patch.object(fixture, 'initialize'), \
                 patch.object(recovery, 'snapshot', side_effect=[snapshot, snapshot]), \
                 patch.object(recovery.tempfile, 'TemporaryDirectory',
                              wraps=recovery.tempfile.TemporaryDirectory) as temporary:
                receipt = recovery.qualify(output)
            self.assertEqual(temporary.call_args.kwargs['dir'], Path.home())
            self.assertEqual(output.read_bytes(), raw)
            self.assertEqual(receipt['archive_sha256'], expected[1])
            self.assertEqual(receipt['rows'], fixture.COUNTS)
            self.assertIs(receipt['deployment_recovery_qualified'], False)
            output.unlink()
            changed = dict(snapshot, trades=(2, b'columns', b'metadata', b'changed'))
            with patch.object(recovery, 'image_id', return_value='sha256:'+'a'*64), \
                 patch.object(recovery, 'Server', side_effect=[source, target]), \
                 patch.object(recovery, 'version', return_value='25.12.1.1'), \
                 patch.object(fixture, 'initialize'), \
                 patch.object(recovery, 'snapshot', side_effect=[snapshot, changed]):
                with self.assertRaises(RuntimeError):
                    recovery.qualify(output)
            self.assertFalse(output.exists())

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
