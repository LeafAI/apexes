#!/usr/bin/env python3
"""Offline selected synthetic HA receipt review, with no database connection."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

from ha_fencing_history import require, validate_history
from qualify_ha_fencing import SCHEMA
from qualify_paired_recovery_evidence import pinned_receipt

SHA = re.compile(r"[0-9a-f]{64}")
FLAGS = {
    "concurrent_activation_single_winner", "concurrent_append_single_winner",
    "stale_and_inactive_owner_refused", "writer_cannot_directly_mutate_head",
    "exact_frozen_rows_restored", "rolled_back_entry_not_retained",
    "role_matrix_refused", "freeze_race_serialized", "scope_isolation_verified",
}
FIELDS = FLAGS | {
    "kind", "postgres", "schema_sha256", "backup_sha256",
    "local_post_restore_activation_ms", "local_post_restore_activation_ns",
    "activation_winner", "append_winner", "freeze_race_append_committed",
    "history", "deployment_failover_qualified", "exchange_fencing_qualified",
}


def valid_sha(value):
    return type(value) is str and SHA.fullmatch(value) is not None


def validate(receipt):
    require(type(receipt) is dict and set(receipt) == FIELDS, "unexpected receipt fields")
    require(receipt["kind"] == "synthetic_frozen_postgres_handoff", "unexpected receipt kind")
    version = receipt["postgres"]
    require(type(version) is str and re.fullmatch(r"postgres \(PostgreSQL\) [0-9][ -~]{0,200}", version),
            "unexpected PostgreSQL version")
    require(receipt["schema_sha256"] == hashlib.sha256(SCHEMA.read_text().encode()).hexdigest(),
            "selected schema mismatch")
    require(valid_sha(receipt["backup_sha256"]), "invalid backup commitment")
    for flag in FLAGS:
        require(receipt[flag] is True, "missing qualification assertion")
    for flag in ("deployment_failover_qualified", "exchange_fencing_qualified"):
        require(receipt[flag] is False, "unexpected production assurance")
    elapsed, ms = receipt["local_post_restore_activation_ns"], receipt["local_post_restore_activation_ms"]
    require(type(elapsed) is int and 0 <= elapsed <= 300 * 10**9
            and type(ms) is int and ms == elapsed // 1_000_000, "invalid sampled SQL duration")
    validate_history(receipt["history"], receipt["activation_winner"], receipt["append_winner"],
                     receipt["freeze_race_append_committed"])


def verify(path, selected_digest):
    require(valid_sha(selected_digest), "invalid selected receipt digest")
    with pinned_receipt(path) as (receipt, observed):
        require(observed == selected_digest, "selected receipt digest mismatch")
        validate(receipt)
        return {
            "schema_version": 1, "kind": "offline_synthetic_ha_history_review",
            "receipt_sha256": observed, "schema_sha256": receipt["schema_sha256"],
            "backup_sha256": receipt["backup_sha256"],
            "phase_count": len(receipt["history"]),
            "recorded_history_verified": True,
            "recorded_privilege_assertions_validated": True,
            "backup_bytes_verified": False, "database_execution_verified": False,
            "deployment_failover_qualified": False, "exchange_fencing_qualified": False,
            "deployment_authorized": False,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args()
    try:
        result = verify(args.receipt, args.sha256)
    except (ValueError, OSError, RuntimeError, TypeError, KeyError, RecursionError, OverflowError):
        print("Synthetic HA history review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
