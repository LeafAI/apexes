#!/usr/bin/env python3
"""Bind independent synthetic recovery receipts; not a paired restore."""
import hashlib
import re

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
