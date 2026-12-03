#!/usr/bin/env python3
"""Offline review of a selected synthetic PITR receipt, not a recovery drill."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sys

from production_release_gate import identity, read_regular, unique_pairs
from pitr_evidence_tree import MAX_ENTRIES, require

MAX_RECEIPT = 16 * 1024
DIGEST = re.compile(r"[0-9a-f]{64}")
LSN = re.compile(r"(?:0|[1-9A-F][0-9A-F]{0,7})/(?:0|[1-9A-F][0-9A-F]{0,7})")
SEGMENT = re.compile(r"[0-9A-F]{24}")
FIELDS = {
    "kind", "postgres", "base_backup_sha256", "base_backup_file_count",
    "wal_archive_sha256", "wal_archive_file_count", "archived_wal_segment_count",
    "base_backup_manifest_verified", "wal_level", "archive_mode",
    "target_wal_segment", "target_lsn", "recovery_target_name",
    "recovery_target_reached", "restored_rows", "post_target_commit_excluded",
    "replay_lsn_after_promotion", "synthetic_restore_startup_ms",
    "deployment_rpo_qualified", "deployment_rto_qualified",
}


def matches(pattern, value):
    return type(value) is str and pattern.fullmatch(value) is not None


def positive_integer(value, maximum):
    return type(value) is int and 1 <= value <= maximum


def lsn_number(value):
    require(matches(LSN, value), "invalid WAL LSN")
    high, low = value.split("/")
    return (int(high, 16) << 32) | int(low, 16)


def validate(receipt):
    require(type(receipt) is dict and set(receipt) == FIELDS, "unexpected PITR receipt fields")
    require(receipt["kind"] == "synthetic_postgres_named_pitr", "unexpected receipt kind")
    require(matches(re.compile(r"postgres \(PostgreSQL\) [0-9][ -~]{0,200}"), receipt["postgres"]),
            "invalid PostgreSQL version")
    for field in ("base_backup_sha256", "wal_archive_sha256"):
        require(matches(DIGEST, receipt[field]), "invalid inventory digest")
    for field in ("base_backup_file_count", "wal_archive_file_count"):
        require(positive_integer(receipt[field], MAX_ENTRIES), "invalid inventory file count")
    require(positive_integer(receipt["archived_wal_segment_count"], (1 << 63) - 1), "invalid archiver count")
    for field in ("base_backup_manifest_verified", "recovery_target_reached", "post_target_commit_excluded"):
        require(receipt[field] is True, "required synthetic recovery assertion missing")
    for field in ("deployment_rpo_qualified", "deployment_rto_qualified"):
        require(receipt[field] is False, "unexpected deployment assurance")
    require(receipt["wal_level"] == "replica" and receipt["archive_mode"] == "on"
            and receipt["recovery_target_name"] == "apexes_pitr_target", "unexpected recovery scope")
    require(type(receipt["restored_rows"]) is int and receipt["restored_rows"] == 2, "unexpected restored row count")
    target = lsn_number(receipt["target_lsn"])
    require(target > 0 and matches(SEGMENT, receipt["target_wal_segment"]), "invalid selected WAL segment")
    # initdb in this drill uses the default 16 MiB segments; pg_walfile_name
    # names the preceding segment at an exact boundary. Timeline is nonzero.
    segment = receipt["target_wal_segment"]
    require(int(segment[:8], 16) > 0, "invalid WAL timeline")
    index = (target - 1) // (16 * 1024 * 1024)
    require(segment[8:] == f"{index // 256:08X}{index % 256:08X}", "WAL segment does not contain selected LSN")
    if receipt["replay_lsn_after_promotion"] is not None:
        lsn_number(receipt["replay_lsn_after_promotion"])
    duration = receipt["synthetic_restore_startup_ms"]
    require(type(duration) in (float, int) and 0 <= duration <= 300000 and math.isfinite(duration),
            "invalid sampled startup duration")
    return receipt


def refuse_constant(_):
    raise ValueError("nonfinite receipt number")


def verify(path, expected):
    require(matches(DIGEST, expected), "invalid selected receipt digest")
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = identity(os.fstat(fd))
            raw = bytearray()
            read_regular(fd, MAX_RECEIPT, raw.extend)
            require(hashlib.sha256(raw).hexdigest() == expected, "selected receipt digest mismatch")
            receipt = validate(json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                                          parse_constant=refuse_constant))
            result = {
                "schema_version": 1,
                "kind": "offline_synthetic_pitr_review",
                "receipt_sha256": expected,
                "base_backup_sha256": receipt["base_backup_sha256"],
                "wal_archive_sha256": receipt["wal_archive_sha256"],
                "target_lsn": receipt["target_lsn"],
                "target_wal_segment": receipt["target_wal_segment"],
                "receipt_schema_validated": True,
                "backup_bytes_verified": False,
                "deployment_rpo_qualified": False,
                "deployment_rto_qualified": False,
                "retention_authorized": False,
            }
            require(before == identity(os.fstat(fd)) == identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
                    "receipt identity changed")
            require(parent_before == identity(os.fstat(parent)) == identity(path.parent.lstat()),
                    "receipt parent changed")
            return result
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args()
    try:
        result = verify(args.receipt, args.sha256)
    except (OSError, ValueError, TypeError, OverflowError, RecursionError):
        print("Synthetic PITR receipt refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
