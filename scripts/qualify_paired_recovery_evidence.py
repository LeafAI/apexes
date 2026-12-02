#!/usr/bin/env python3
"""Bind independent synthetic recovery receipts; not a paired restore."""
import hashlib
import re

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
