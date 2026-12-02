#!/usr/bin/env python3
"""Bind independent synthetic recovery receipts; not a paired restore."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys

import clickhouse_recovery_fixture as ch
from clickhouse_recovery_container import MAX_ARCHIVE
import qualify_postgres_backup as pg

PG_FLAGS = {
    "exact_rows_restored", "duplicate_trade_refused", "orphan_fill_refused",
    "duplicate_catalog_identity_refused", "orphan_config_refused",
    "duplicate_scoped_intent_refused", "duplicate_dispatch_refused",
    "orphan_parent_child_refused", "duplicate_capital_operation_refused",
    "duplicate_capital_sequence_refused", "invalid_capital_sequence_refused",
    "negative_capital_head_refused", "orphan_capital_journal_refused",
    "synthetic_ems_oms_relationship_verified", "synthetic_capital_journal_head_verified",
}


def require(condition):
    if not condition:
        raise ValueError("invalid synthetic recovery evidence")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def matches(value, pattern):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def sha(value):
    require(matches(value, r"[0-9a-f]{64}"))


def require_rows(rows, expected):
    require(isinstance(rows, dict) and rows.keys() == expected.keys())
    require(all(type(rows[key]) is int and rows[key] == count
                for key, count in expected.items()))


def require_fields(receipt, fields, flags):
    require(isinstance(receipt, dict) and receipt.keys() == fields | flags)
    require(all(receipt[flag] is True for flag in flags))
    require(receipt["deployment_recovery_qualified"] is False)


def validate_postgres(receipt):
    require_fields(receipt, {"kind", "postgres", "ddl_sha256", "backup_sha256",
                             "rows", "deployment_recovery_qualified"}, PG_FLAGS)
    require(receipt["kind"] == "synthetic_postgres_recovery")
    require(matches(receipt["postgres"], r"postgres \(PostgreSQL\) [0-9][ -~]{0,200}"))
    schema = pg.extract_schema() + pg.catalog_fixture()[0] + pg.execution.schema()
    require(receipt["ddl_sha256"] == digest(schema.encode()))
    sha(receipt["backup_sha256"])
    require_rows(receipt["rows"], pg.ROW_COUNTS)


CH_FLAGS = {"exact_schema_and_rows_restored", "archive_transfer_verified",
            "fresh_network_isolated_servers"}


def validate_clickhouse(receipt):
    require_fields(receipt, {"kind", "clickhouse", "local_image_id", "archive_bytes",
                             "archive_sha256", "ddl_sha256", "rows", "rowbinary_sha256",
                             "deployment_recovery_qualified"}, CH_FLAGS)
    require(receipt["kind"] == "synthetic_clickhouse_native_recovery")
    require(matches(receipt["clickhouse"], r"25\.12\.[0-9]+\.[0-9]+"))
    require(matches(receipt["local_image_id"], r"sha256:[0-9a-f]{64}"))
    require(type(receipt["archive_bytes"]) is int and
            0 < receipt["archive_bytes"] <= MAX_ARCHIVE)
    sha(receipt["archive_sha256"])
    require(receipt["ddl_sha256"] == digest("\n".join(ch.schema().values()).encode()))
    require_rows(receipt["rows"], ch.COUNTS)
    hashes = receipt["rowbinary_sha256"]
    require(isinstance(hashes, dict) and hashes.keys() == ch.COUNTS.keys())
    for value in hashes.values():
        sha(value)


MAX_RECEIPT = 64 * 1024


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result)
        result[key] = value
    return result


def read_receipt(path):
    # CI downloads into a private directory. Refuse non-regular leaf files
    # before reading; callers must protect parent directories from writers.
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as handle:
        before = os.fstat(handle.fileno())
        require(stat.S_ISREG(before.st_mode) and 0 < before.st_size <= MAX_RECEIPT)
        raw = handle.read(MAX_RECEIPT + 1)
        after = os.fstat(handle.fileno())
        require(len(raw) == before.st_size == after.st_size and
                before.st_mtime_ns == after.st_mtime_ns and
                before.st_ctime_ns == after.st_ctime_ns)
    return json.loads(raw.decode('utf-8'), object_pairs_hook=unique_object), digest(raw)


def combine(postgres, clickhouse, run_id, commit):
    require(matches(run_id, r'[1-9][0-9]{0,19}'))
    require(matches(commit, r'[0-9a-f]{40}'))
    p, p_hash = read_receipt(postgres)
    c, c_hash = read_receipt(clickhouse)
    validate_postgres(p)
    validate_clickhouse(c)
    return {
        'schema_version': 1,
        'kind': 'independent_synthetic_recovery_evidence',
        'ci_run_id': run_id,
        'commit': commit,
        'postgres_receipt_sha256': p_hash,
        'clickhouse_receipt_sha256': c_hash,
        'postgres_backup_sha256': p['backup_sha256'],
        'clickhouse_archive_sha256': c['archive_sha256'],
        'independent_receipts_validated': True,
        'application_consistent_paired_restore_qualified': False,
        'deployment_recovery_qualified': False,
        'retention_authorized': False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--postgres', type=Path, required=True)
    parser.add_argument('--clickhouse', type=Path, required=True)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--commit', required=True)
    args = parser.parse_args()
    try:
        result = combine(args.postgres, args.clickhouse, args.run_id, args.commit)
    except (ValueError, OSError, RuntimeError, KeyError, RecursionError):
        print('Independent synthetic recovery evidence refused', file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
