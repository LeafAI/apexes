#!/usr/bin/env python3
"""Review pinned PostgreSQL recovery evidence against operator-set RPO/RTO objectives.

This is a read-only evidence checker. It does not create backups, restore a
cluster, authenticate reviewers, or authorize production/deletion decisions.
"""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import sys

import backup_inventory as inventory

MAX_AGE_DAYS = 3650
MAX_SECONDS = 365 * 24 * 60 * 60
ARTIFACTS = ("base_backup", "wal_archive", "application_recovery")


def exact_fields(value, expected):
    inventory.fields(value, expected)


def validate_policy(policy, as_of):
    exact_fields(policy, (
        "schema_version", "policy_id", "deployment", "reviewer",
        "max_rpo_seconds", "max_rto_seconds", "max_evidence_age_days",
    ))
    inventory.integer(policy["schema_version"], 1, 1)
    for field in ("policy_id", "deployment", "reviewer"):
        inventory.ident(policy[field])
    inventory.integer(as_of, 1, inventory.MAX_EPOCH)
    inventory.integer(policy["max_rpo_seconds"], 0, MAX_SECONDS)
    inventory.integer(policy["max_rto_seconds"], 1, MAX_SECONDS)
    inventory.integer(policy["max_evidence_age_days"], 1, MAX_AGE_DAYS)
    return policy


def validate_receipt(receipt, policy, as_of):
    exact_fields(receipt, (
        "schema_version", "deployment", "drill_id", "reviewer", "outcome",
        "incident_at", "recovery_point_at", "recovery_started_at",
        "service_restored_at", "database_identity_sha256", "artifacts",
    ))
    inventory.integer(receipt["schema_version"], 1, 1)
    if receipt["deployment"] != policy["deployment"]:
        raise ValueError("deployment mismatch")
    inventory.ident(receipt["drill_id"])
    inventory.ident(receipt["reviewer"])
    if receipt["outcome"] != "passed":
        raise ValueError("recovery drill did not pass")
    inventory.sha(receipt["database_identity_sha256"])
    times = {
        name: inventory.integer(receipt[name], 1, as_of)
        for name in ("incident_at", "recovery_point_at", "recovery_started_at", "service_restored_at")
    }
    if not (times["recovery_point_at"] <= times["incident_at"]
            <= times["recovery_started_at"] <= times["service_restored_at"]):
        raise ValueError("recovery timestamps are not monotonic")
    rpo = times["incident_at"] - times["recovery_point_at"]
    rto = times["service_restored_at"] - times["incident_at"]
    age = as_of - times["service_restored_at"]
    if type(receipt["artifacts"]) is not dict or set(receipt["artifacts"]) != set(ARTIFACTS):
        raise ValueError("recovery artifact set is incomplete")
    return {
        "rpo_seconds": rpo,
        "rto_seconds": rto,
        "evidence_age_seconds": age,
        "rpo_met": rpo <= policy["max_rpo_seconds"],
        "rto_met": rto <= policy["max_rto_seconds"],
        "fresh": age <= policy["max_evidence_age_days"] * 86400,
        "timestamps": times,
    }


def verify_artifacts(root_path, artifacts):
    root_path = Path(root_path).absolute()
    root = os.open(root_path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        root_before = inventory.file_identity(os.fstat(root))
        if root_before != inventory.file_identity(os.stat(root_path, follow_symlinks=False)):
            raise ValueError("artifact directory changed before review")
        observed, names, digests = {}, set(), set()
        for kind in ARTIFACTS:
            spec = artifacts[kind]
            exact_fields(spec, ("file", "bytes", "sha256"))
            name = inventory.ident(spec["file"])
            if name in (".", "..") or name in names:
                raise ValueError("reused or invalid artifact path")
            names.add(name)
            size = inventory.integer(spec["bytes"], 1, inventory.MAX_ARTIFACT)
            expected = inventory.sha(spec["sha256"])
            before = inventory.file_identity(os.stat(name, dir_fd=root, follow_symlinks=False))
            actual, _ = inventory.read_regular(root, name, size)
            after = inventory.file_identity(os.stat(name, dir_fd=root, follow_symlinks=False))
            if before != after:
                raise ValueError("artifact identity changed")
            if actual != expected:
                raise ValueError("artifact digest mismatch")
            if actual in digests:
                raise ValueError("artifact content reused")
            digests.add(actual)
            observed[name] = after
        for name, before in observed.items():
            if before != inventory.file_identity(os.stat(name, dir_fd=root, follow_symlinks=False)):
                raise ValueError("artifact changed during review")
        if (root_before != inventory.file_identity(os.fstat(root))
                or root_before != inventory.file_identity(os.stat(root_path, follow_symlinks=False))):
            raise ValueError("artifact directory changed during review")
        return {kind: artifacts[kind]["sha256"] for kind in ARTIFACTS}
    finally:
        os.close(root)


@contextmanager
def pinned_json(path, expected_sha256):
    with inventory.pinned_metadata(path, expected_sha256) as value:
        yield value


def review(policy_path, policy_sha256, receipt_path, receipt_sha256,
           artifact_root, as_of):
    if Path(policy_path).absolute() == Path(receipt_path).absolute():
        raise ValueError("policy and receipt must be separate files")
    with pinned_json(policy_path, policy_sha256) as policy:
        validate_policy(policy, as_of)
        with pinned_json(receipt_path, receipt_sha256) as receipt:
            metrics = validate_receipt(receipt, policy, as_of)
            artifact_digests = verify_artifacts(artifact_root, receipt["artifacts"])
    objectives_met = metrics["rpo_met"] and metrics["rto_met"] and metrics["fresh"]
    return {
        "schema_version": 1,
        "kind": "postgres_recovery_objective_review",
        "policy_id": policy["policy_id"],
        "deployment": policy["deployment"],
        "drill_id": receipt["drill_id"],
        "policy_reviewer": policy["reviewer"],
        "reviewer": receipt["reviewer"],
        "as_of": as_of,
        "database_identity_sha256": receipt["database_identity_sha256"],
        "policy_sha256": policy_sha256,
        "receipt_sha256": receipt_sha256,
        **metrics,
        "max_rpo_seconds": policy["max_rpo_seconds"],
        "max_rto_seconds": policy["max_rto_seconds"],
        "max_evidence_age_days": policy["max_evidence_age_days"],
        "artifact_sha256": artifact_digests,
        "artifacts_verified": True,
        "objectives_met": objectives_met,
        "reviewer_authenticated": False,
        "production_qualified": False,
        "retention_authorized": False,
        "deletion_authorized": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--policy-sha256", required=True)
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("--receipt-sha256", required=True)
    parser.add_argument("--artifact-root", type=Path, required=True)
    parser.add_argument("--as-of", type=int, required=True,
                        help="trusted UTC Unix timestamp for deterministic review")
    args = parser.parse_args()
    try:
        result = review(args.policy, args.policy_sha256, args.receipt,
                        args.receipt_sha256, args.artifact_root, args.as_of)
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0 if result["objectives_met"] else 1
    except (OSError, ValueError, TypeError):
        print("PostgreSQL recovery objective evidence refused", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
