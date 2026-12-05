#!/usr/bin/env python3
"""Review pinned PostgreSQL recovery evidence against operator-set RPO/RTO objectives.

This is a read-only evidence checker. It does not create backups, restore a
cluster or authorize production/deletion decisions. Receipt v2 validates a
structured, digest-pinned application recovery attestation and component
artifacts. An optional Ed25519 signature verifies a reviewer key pinned by an
independent trust record.
"""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
import sys

import backup_inventory as inventory
import recovery_review_signature as signature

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
    inventory.integer(receipt["schema_version"], 1, 2)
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


def validate_application_recovery(report, receipt, as_of):
    """Validate the structured application recovery attestation in receipt v2.

    The report is an independently retained, reviewer-pinned attestation. This
    checker validates its schema and cross-bindings; it does not replay OMS/EMS
    journals or authenticate the external account-reconciliation source.
    """
    exact_fields(report, (
        "schema_version", "deployment", "drill_id", "database_identity_sha256",
        "outcome", "supervisor", "oms", "ems", "checkpoint",
        "account_reconciliation",
    ))
    inventory.integer(report["schema_version"], 1, 1)
    if (report["deployment"] != receipt["deployment"]
            or report["drill_id"] != receipt["drill_id"]
            or report["database_identity_sha256"] != receipt["database_identity_sha256"]):
        raise ValueError("application recovery identity mismatch")
    if report["outcome"] != "passed":
        raise ValueError("application recovery did not pass")

    supervisor = report["supervisor"]
    exact_fields(supervisor, ("session_id", "started_at", "engine_ready_at",
                              "stopped_at", "outcome"))
    inventory.ident(supervisor["session_id"])
    started = inventory.integer(supervisor["started_at"], 1, as_of)
    ready = inventory.integer(supervisor["engine_ready_at"], 1, as_of)
    stopped = inventory.integer(supervisor["stopped_at"], 1, as_of)
    if (supervisor["outcome"] != "passed"
            or not receipt["recovery_started_at"] <= started <= ready
            <= receipt["service_restored_at"] <= stopped):
        raise ValueError("supervisor/engine recovery lifecycle is inconsistent")

    evidence_files = {}
    for component in ("oms", "ems"):
        evidence = report[component]
        exact_fields(evidence, ("journal_sequence", "journal_sha256", "replay_outcome", "evidence"))
        inventory.integer(evidence["journal_sequence"], 0, 1_000_000_000)
        inventory.sha(evidence["journal_sha256"])
        if evidence["replay_outcome"] != "passed":
            raise ValueError(f"{component.upper()} journal replay did not pass")
        evidence_files[component] = validate_component_file(evidence["evidence"])

    checkpoint = report["checkpoint"]
    exact_fields(checkpoint, ("owner", "epoch", "sequence", "sha256", "restore_outcome", "evidence"))
    inventory.ident(checkpoint["owner"])
    inventory.integer(checkpoint["epoch"], 1, 2**63 - 1)
    inventory.integer(checkpoint["sequence"], 0, 1_000_000_000)
    inventory.sha(checkpoint["sha256"])
    if checkpoint["restore_outcome"] != "passed":
        raise ValueError("application checkpoint restore did not pass")
    evidence_files["checkpoint"] = validate_component_file(checkpoint["evidence"])

    reconciliation = report["account_reconciliation"]
    exact_fields(reconciliation, ("account", "sequence", "receipt_sha256", "complete",
                                  "matched", "outcome", "evidence"))
    inventory.ident(reconciliation["account"])
    inventory.integer(reconciliation["sequence"], 0, 1_000_000_000)
    inventory.sha(reconciliation["receipt_sha256"])
    if (reconciliation["complete"] is not True
            or reconciliation["matched"] is not True
            or reconciliation["outcome"] != "passed"):
        raise ValueError("account reconciliation evidence is incomplete or mismatched")
    evidence_files["account_reconciliation"] = validate_component_file(reconciliation["evidence"])
    if evidence_files["account_reconciliation"]["sha256"] != reconciliation["receipt_sha256"]:
        raise ValueError("account reconciliation receipt digest binding mismatch")
    return {
        "supervisor_session": supervisor["session_id"],
        "oms_journal_sequence": report["oms"]["journal_sequence"],
        "oms_journal_sha256": report["oms"]["journal_sha256"],
        "ems_journal_sequence": report["ems"]["journal_sequence"],
        "ems_journal_sha256": report["ems"]["journal_sha256"],
        "checkpoint_owner": checkpoint["owner"],
        "checkpoint_epoch": checkpoint["epoch"],
        "checkpoint_sequence": checkpoint["sequence"],
        "checkpoint_sha256": checkpoint["sha256"],
        "reconciled_account": reconciliation["account"],
        "reconciliation_sequence": reconciliation["sequence"],
        "reconciliation_receipt_sha256": reconciliation["receipt_sha256"],
        "evidence_files": evidence_files,
    }


def validate_component_file(spec):
    exact_fields(spec, ("file", "bytes", "sha256"))
    return {
        "file": inventory.ident(spec["file"]),
        "bytes": inventory.integer(spec["bytes"], 1, inventory.MAX_ARTIFACT),
        "sha256": inventory.sha(spec["sha256"]),
    }


def verify_artifacts(root_path, artifacts, receipt=None, as_of=None):
    root_path = Path(root_path).absolute()
    root = os.open(root_path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        root_before = inventory.file_identity(os.fstat(root))
        if root_before != inventory.file_identity(os.stat(root_path, follow_symlinks=False)):
            raise ValueError("artifact directory changed before review")
        observed, names, digests = {}, set(), set()
        application_recovery = None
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
            actual, data = inventory.read_regular(
                root, name, size,
                metadata=(kind == "application_recovery" and receipt is not None
                          and receipt["schema_version"] == 2))
            after = inventory.file_identity(os.stat(name, dir_fd=root, follow_symlinks=False))
            if before != after:
                raise ValueError("artifact identity changed")
            if actual != expected:
                raise ValueError("artifact digest mismatch")
            if actual in digests:
                raise ValueError("artifact content reused")
            digests.add(actual)
            observed[name] = after
            if kind == "application_recovery" and receipt is not None \
                    and receipt["schema_version"] == 2:
                application_recovery = validate_application_recovery(
                    inventory.parse(data), receipt, as_of)
        if application_recovery is not None:
            for component, spec in application_recovery["evidence_files"].items():
                name = spec["file"]
                if name in names:
                    raise ValueError("application recovery evidence path is reused")
                names.add(name)
                if spec["sha256"] in digests:
                    raise ValueError("application recovery evidence content is reused")
                before = inventory.file_identity(
                    os.stat(name, dir_fd=root, follow_symlinks=False))
                actual, _ = inventory.read_regular(root, name, spec["bytes"])
                after = inventory.file_identity(
                    os.stat(name, dir_fd=root, follow_symlinks=False))
                if before != after or actual != spec["sha256"]:
                    raise ValueError(f"{component} evidence artifact mismatch")
                digests.add(actual)
                observed[name] = after
        for name, before in observed.items():
            if before != inventory.file_identity(os.stat(name, dir_fd=root, follow_symlinks=False)):
                raise ValueError("artifact changed during review")
        if (root_before != inventory.file_identity(os.fstat(root))
                or root_before != inventory.file_identity(os.stat(root_path, follow_symlinks=False))):
            raise ValueError("artifact directory changed during review")
        return ({kind: artifacts[kind]["sha256"] for kind in ARTIFACTS},
                application_recovery)
    finally:
        os.close(root)


@contextmanager
def pinned_json(path, expected_sha256):
    with inventory.pinned_metadata(path, expected_sha256) as value:
        yield value


def review(policy_path, policy_sha256, receipt_path, receipt_sha256,
           artifact_root, as_of, reviewer_public_key=None,
           reviewer_key_sha256=None, reviewer_signature=None):
    if Path(policy_path).absolute() == Path(receipt_path).absolute():
        raise ValueError("policy and receipt must be separate files")
    supplied = (reviewer_public_key is not None, reviewer_key_sha256 is not None,
                reviewer_signature is not None)
    if any(supplied) and not all(supplied):
        raise ValueError("reviewer key, fingerprint and signature must be supplied together")
    with pinned_json(policy_path, policy_sha256) as policy:
        validate_policy(policy, as_of)
        with signature.pinned_bytes(receipt_path, inventory.MAX_METADATA,
                                    receipt_sha256) as receipt_bytes:
            receipt = inventory.parse(receipt_bytes)
            metrics = validate_receipt(receipt, policy, as_of)
            artifact_digests, application_recovery = verify_artifacts(
                artifact_root, receipt["artifacts"], receipt, as_of)
            approval = {}
            if all(supplied):
                message = signature.recovery_objective_review_message(
                    policy_sha256, receipt_sha256, as_of)
                with signature.pinned_bytes(reviewer_public_key,
                                            signature.MAX_PUBLIC_KEY_BYTES) as public_key_bytes:
                    with signature.pinned_bytes(reviewer_signature,
                                                signature.ED25519_SIGNATURE_BYTES) as signature_bytes:
                        approval = signature.verify_ed25519_signature(
                            message, public_key_bytes, signature_bytes,
                            reviewer_key_sha256,
                        )
    objectives_met = metrics["rpo_met"] and metrics["rto_met"] and metrics["fresh"]
    reviewer_authenticated = bool(approval)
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
        "application_recovery_required": receipt["schema_version"] == 2,
        "application_recovery_verified": application_recovery is not None,
        "application_recovery": application_recovery,
        "objectives_met": objectives_met,
        "reviewer_authenticated": reviewer_authenticated,
        "reviewer_approval_valid": reviewer_authenticated and objectives_met,
        "authenticated_reviewer": policy["reviewer"] if reviewer_authenticated else None,
        "reviewer_key_sha256": approval.get("reviewer_key_sha256"),
        "reviewer_signature_sha256": approval.get("reviewer_signature_sha256"),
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
    parser.add_argument("--reviewer-public-key", type=Path,
                        help="Ed25519 public key for the policy-named approver")
    parser.add_argument("--reviewer-key-sha256",
                        help="independently trusted SHA-256 of DER SubjectPublicKeyInfo")
    parser.add_argument("--reviewer-signature", type=Path,
                        help="64-byte Ed25519 signature over pinned policy/receipt digests and review time")
    args = parser.parse_args()
    try:
        result = review(args.policy, args.policy_sha256, args.receipt,
                        args.receipt_sha256, args.artifact_root, args.as_of,
                        args.reviewer_public_key, args.reviewer_key_sha256,
                        args.reviewer_signature)
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0 if result["objectives_met"] else 1
    except (OSError, ValueError, TypeError, subprocess.SubprocessError):
        print("PostgreSQL recovery objective evidence refused", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
