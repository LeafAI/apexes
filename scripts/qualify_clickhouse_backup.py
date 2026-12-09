#!/usr/bin/env python3
"""Qualify native backup/restore on two disposable local ClickHouse servers."""
import argparse
import hashlib
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

import clickhouse_recovery_fixture as fixture
from clickhouse_recovery_archive import pinned_archive, retain_archive
from clickhouse_recovery_container import ARCHIVE, CONFIG, MAX_ARCHIVE, Server, image_id


def digest(data):
    return hashlib.sha256(data).hexdigest()


def archive_identity(path):
    try:
        with pinned_archive(path) as archive:
            return archive.digest(MAX_ARCHIVE)
    except (OSError, ValueError) as error:
        raise RuntimeError("invalid synthetic archive") from error


def snapshot(server):
    names = server.sql("SELECT name FROM system.tables WHERE database='synthetic' ORDER BY name").decode().splitlines()
    if names != sorted(fixture.SOURCES):
        raise RuntimeError("unexpected storage table inventory")
    result = {}
    for table, order in fixture.ORDERS.items():
        count = int(server.sql(f"SELECT count() FROM {table}", database="synthetic"))
        if count != fixture.COUNTS[table]:
            raise RuntimeError("unexpected fixture row count")
        columns = server.sql(f"""SELECT name,type,default_kind,default_expression,compression_codec
            FROM system.columns WHERE database='synthetic' AND table='{table}'
            ORDER BY position FORMAT RowBinary""")
        metadata = server.sql(f"""SELECT engine,partition_key,sorting_key,primary_key,sampling_key
            FROM system.tables WHERE database='synthetic' AND name='{table}' FORMAT RowBinary""")
        rows = server.sql(f"SELECT * FROM {table} ORDER BY {order} FORMAT RowBinary",
                          database="synthetic")
        if not columns or not metadata or not rows:
            raise RuntimeError("empty schema or data snapshot")
        result[table] = (count, columns, metadata, rows)
    return result


def require_equal(before, after):
    if before != after:
        raise RuntimeError("restored schema or row bytes differ")


def version(server):
    value = server.sql("SELECT version()").decode().strip()
    if not re.fullmatch(r"25\.12\.\d+\.\d+", value):
        raise RuntimeError("unexpected ClickHouse version")
    return value


def require_status(result, expected):
    fields = result.decode().strip().split("\t")
    if len(fields) != 2 or fields[1] != expected:
        raise RuntimeError("native backup or restore did not complete")


def qualify(retained=None):
    stage = "resolve pinned local ClickHouse image"
    try:
        image = image_id()
        with tempfile.TemporaryDirectory(prefix="apexes-clickhouse-recovery-",
                                       dir=Path.home()) as directory:
            root = Path(directory)
            config = root / "recovery.xml"
            config.write_text(CONFIG)
            config.chmod(0o644)
            archive = root / "synthetic.zip"
            stage = "start isolated source ClickHouse server"
            with Server(image, config) as source:
                stage = "verify source server version"
                source_version = version(source)
                stage = "initialize synthetic source fixtures"
                fixture.initialize(source)
                stage = "capture exact source schema and rows"
                before = snapshot(source)
                stage = "create native source backup"
                require_status(source.sql(f"BACKUP DATABASE synthetic TO File('{ARCHIVE}')"),
                               "BACKUP_CREATED")
                stage = "export and verify native archive"
                expected = source.export_archive(archive)
                if archive_identity(archive) != expected:
                    raise RuntimeError("exported archive differs from source")
            stage = "verify archive before restore"
            with pinned_archive(archive) as selected:
                if selected.digest() != expected:
                    raise RuntimeError("exported archive differs from source")
                stage = "start isolated restore target ClickHouse server"
                with Server(image, config) as target:
                    stage = "verify restore target version"
                    if version(target) != source_version:
                        raise RuntimeError("source and target version mismatch")
                    stage = "verify restore target is fresh"
                    if target.sql("EXISTS DATABASE synthetic").strip() != b"0":
                        raise RuntimeError("restore target is not fresh")
                    selected.check()
                    stage = "transfer and verify archive to restore target"
                    if target.import_archive(archive) != expected:
                        raise RuntimeError("imported archive differs from source")
                    selected.check()
                    stage = "restore native ClickHouse backup"
                    require_status(target.sql(f"RESTORE DATABASE synthetic FROM File('{ARCHIVE}')"),
                                   "RESTORED")
                    stage = "compare restored schema and rows byte-for-byte"
                    after = snapshot(target)
                    require_equal(before, after)
                stage = "reverify archive after restore"
                if selected.digest() != expected:
                    raise RuntimeError("archive changed during restore")
                if retained is not None:
                    stage = "retain verified native archive"
                    retain_archive(selected, retained, expected)
            return {
                "kind": "synthetic_clickhouse_native_recovery",
                "clickhouse": source_version, "local_image_id": image,
                "archive_bytes": expected[0], "archive_sha256": expected[1],
                "ddl_sha256": digest("\n".join(fixture.schema().values()).encode()),
                "rows": {table: values[0] for table, values in after.items()},
                "rowbinary_sha256": {table: digest(values[3]) for table, values in after.items()},
                "exact_schema_and_rows_restored": True,
                "archive_transfer_verified": True,
                "fresh_network_isolated_servers": True,
                "deployment_recovery_qualified": False,
            }
    except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired, KeyError) as error:
        # Stage-only diagnostics avoid leaking temporary paths or command data.
        raise RuntimeError(f"qualification stage: {stage} ({type(error).__name__})") from error


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--retain-archive", type=Path, help="exclusive synthetic archive output")
    args = parser.parse_args()
    try:
        print(json.dumps(qualify(args.retain_archive), indent=2, sort_keys=True))
    except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired, KeyError) as error:
        print(f"Isolated ClickHouse native recovery drill failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
