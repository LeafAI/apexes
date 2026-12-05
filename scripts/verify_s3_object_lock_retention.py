#!/usr/bin/env python3
"""Offline verification of independently captured S3 Object Lock retention evidence.

The checker never contacts AWS, changes retention, deletes objects or treats a
successful review as production qualification. Capture JSON with read-only
`s3api` calls, pin the policy and receipt digests out of band, and optionally
supply the independently trusted Ed25519 reviewer key and signature.
"""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

import backup_inventory as inventory
import recovery_review_signature as signature

MAX_METADATA = 4 * 1024 * 1024
MAX_OBJECTS = 4000
MAX_EPOCH = 253402300799


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def fields(value, expected):
    require(type(value) is dict and set(value) == set(expected), "unexpected schema")


def integer(value, minimum, maximum):
    require(type(value) is int and minimum <= value <= maximum, "integer outside bounds")
    return value


def ident(value):
    require(type(value) is str and
            re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value),
            "invalid identifier")
    return value


def sha(value):
    require(type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value),
            "invalid SHA-256 digest")
    return value


def parse(data):
    require(0 < len(data) <= MAX_METADATA, "metadata size outside bounds")

    def unique(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, "duplicate JSON key")
            result[key] = value
        return result

    def no_float(_):
        raise ValueError("noninteger JSON number")

    return json.loads(data.decode("utf-8"), object_pairs_hook=unique,
                      parse_float=no_float, parse_constant=no_float)


@contextmanager
def pinned_json(path, expected_sha256):
    with signature.pinned_bytes(path, MAX_METADATA, expected_sha256) as data:
        yield parse(data)


def validate_policy(policy, as_of):
    fields(policy, ("schema_version", "policy_id", "deployment", "reviewer",
                   "source_account_id", "source_region", "source_bucket_arn",
                   "min_remaining_retention_seconds", "require_compliance_mode",
                   "require_replication", "require_cross_account_replication",
                   "require_cross_region_replication", "replication_account_id",
                   "replication_region", "replication_bucket_arn",
                   "replication_destinations"))
    integer(policy["schema_version"], 1, 1)
    for key in ("policy_id", "deployment", "reviewer"):
        ident(policy[key])
    integer(as_of, 1, MAX_EPOCH)
    require(type(policy["source_account_id"]) is str
            and re.fullmatch(r"[0-9]{12}", policy["source_account_id"]),
            "invalid source AWS account")
    require(type(policy["source_region"]) is str
            and re.fullmatch(r"[a-z]{2}(?:-gov)?-[a-z]+-\d", policy["source_region"]),
            "invalid source AWS region")
    source_arn = policy["source_bucket_arn"]
    require(type(source_arn) is str and re.fullmatch(
                r"arn:(?:aws|aws-us-gov|aws-cn):s3:::[a-z0-9.-]{3,63}", source_arn),
            "invalid source S3 bucket ARN")
    integer(policy["min_remaining_retention_seconds"], 1, 10 * 365 * 86400)
    require(type(policy["require_compliance_mode"]) is bool
            and policy["require_compliance_mode"],
            "COMPLIANCE mode must be required")
    require(type(policy["require_replication"]) is bool,
            "invalid replication requirement")
    for name in ("require_cross_account_replication", "require_cross_region_replication"):
        require(type(policy[name]) is bool, "invalid off-site replication requirement")
    if policy["require_replication"]:
        require(type(policy["replication_account_id"]) is str
                and re.fullmatch(r"[0-9]{12}", policy["replication_account_id"]),
                "invalid replica AWS account")
        require(type(policy["replication_region"]) is str
                and re.fullmatch(r"[a-z]{2}(?:-gov)?-[a-z]+-\d", policy["replication_region"]),
                "invalid replica AWS region")
        replica_arn = policy["replication_bucket_arn"]
        require(type(replica_arn) is str and re.fullmatch(
            r"arn:(?:aws|aws-us-gov|aws-cn):s3:::[a-z0-9.-]{3,63}", replica_arn),
            "invalid replica S3 bucket ARN")
        if policy["require_cross_account_replication"]:
            require(policy["replication_account_id"] != policy["source_account_id"],
                    "replication is not cross-account")
        if policy["require_cross_region_replication"]:
            require(policy["replication_region"] != policy["source_region"],
                    "replication is not cross-region")
    destinations = policy["replication_destinations"]
    require(type(destinations) is list and 0 < len(destinations) <= 32,
            "invalid replication destination allowlist")
    normalized = [ident(item) for item in destinations]
    require(len(set(normalized)) == len(normalized), "duplicate replication destination")
    return policy


def validate_receipt(receipt, policy, as_of):
    fields(receipt, ("schema_version", "deployment", "inventory_sha256", "captured_at",
                     "source_account_id", "source_region", "source_bucket", "source_bucket_arn",
                     "versioning_status", "object_lock_enabled", "replication_status",
                     "destination_account_id", "destination_region", "destination_bucket",
                     "destination_bucket_arn", "destination_versioning_status",
                     "destination_object_lock_enabled", "objects"))
    integer(receipt["schema_version"], 1, 1)
    require(receipt["deployment"] == policy["deployment"], "deployment mismatch")
    sha(receipt["inventory_sha256"])
    integer(receipt["captured_at"], 1, as_of)
    source = ident(receipt["source_bucket"])
    require(receipt["source_account_id"] == policy["source_account_id"]
            and receipt["source_region"] == policy["source_region"]
            and receipt["source_bucket_arn"] == policy["source_bucket_arn"]
            and receipt["source_bucket_arn"].split(":::", 1)[-1] == source,
            "source AWS account, region or bucket identity mismatch")
    require(receipt["versioning_status"] == "Enabled", "source bucket versioning is not enabled")
    require(receipt["object_lock_enabled"] is True, "source bucket Object Lock is not enabled")

    if policy["require_replication"]:
        require(receipt["replication_status"] == "Enabled",
                "bucket replication is not enabled")
        destination = ident(receipt["destination_bucket"])
        require(destination in policy["replication_destinations"],
                "replication destination is not allowlisted")
        require(receipt["destination_account_id"] == policy["replication_account_id"]
                and receipt["destination_region"] == policy["replication_region"]
                and receipt["destination_bucket_arn"] == policy["replication_bucket_arn"]
                and receipt["destination_bucket_arn"].split(":::", 1)[-1] == destination,
                "replica AWS account, region or bucket identity mismatch")
        require(receipt["destination_versioning_status"] == "Enabled",
                "replication destination versioning is not enabled")
        require(receipt["destination_object_lock_enabled"] is True,
                "replication destination Object Lock is not enabled")
    else:
        require(receipt["replication_status"] in ("Enabled", "Disabled"),
                "invalid replication status")
        destination = receipt["destination_bucket"]
        if destination is not None:
            destination = ident(destination)

    objects = receipt["objects"]
    require(type(objects) is list and 0 < len(objects) <= MAX_OBJECTS,
            "invalid object inventory size")
    seen_versions, seen_keys, seen_bindings = set(), set(), set()
    earliest = None
    validated = []
    for obj in objects:
        fields(obj, ("pair_id", "engine", "key", "version_id", "bytes", "sha256",
                     "captured_at", "retention_mode", "retain_until", "legal_hold",
                     "replication_status", "replicated_version_id", "replicated_bytes",
                     "replicated_sha256", "replicated_retention_mode",
                     "replicated_retain_until", "replicated_legal_hold"))
        pair = ident(obj["pair_id"])
        engine = obj["engine"]
        require(engine in ("postgres", "clickhouse"), "unsupported backup engine")
        key = obj["key"]
        require(type(key) is str and 1 <= len(key.encode("utf-8")) <= 1024
                and not key.startswith("/") and "\\" not in key
                and ".." not in key.split("/"), "invalid object key")
        version = obj["version_id"]
        require(type(version) is str and 1 <= len(version) <= 1024
                and version != "null", "object version is not immutable")
        integer(obj["bytes"], 1, 2**40)
        digest = sha(obj["sha256"])
        captured = integer(obj["captured_at"], 1, receipt["captured_at"])
        require(obj["retention_mode"] == "COMPLIANCE",
                "backup object is not protected by COMPLIANCE retention")
        retain_until = integer(obj["retain_until"], captured, MAX_EPOCH)
        require(retain_until >= as_of + policy["min_remaining_retention_seconds"],
                "backup object has insufficient remaining retention")
        require(obj["legal_hold"] in ("ON", "OFF"), "invalid legal hold status")
        earliest = retain_until if earliest is None else min(earliest, retain_until)
        if policy["require_replication"]:
            require(obj["replication_status"] == "COMPLETED",
                    "backup object replication is not complete")
            replicated = obj["replicated_version_id"]
            require(type(replicated) is str and 1 <= len(replicated) <= 1024
                    and replicated != "null", "replica version is not pinned")
            require(integer(obj["replicated_bytes"], 1, 2**40) == obj["bytes"],
                    "replica size differs from source backup")
            require(sha(obj["replicated_sha256"]) == digest,
                    "replica digest differs from source backup")
            require(obj["replicated_retention_mode"] == "COMPLIANCE",
                    "replica is not protected by COMPLIANCE retention")
            replica_retain_until = integer(obj["replicated_retain_until"], captured, MAX_EPOCH)
            require(replica_retain_until >= as_of + policy["min_remaining_retention_seconds"],
                    "replica has insufficient remaining retention")
            require(obj["replicated_legal_hold"] in ("ON", "OFF"),
                    "invalid replica legal hold status")
            earliest = min(earliest, replica_retain_until)
        else:
            require(obj["replication_status"] in ("COMPLETED", "PENDING", "FAILED", "NONE"),
                    "invalid object replication status")
            replicated = obj["replicated_version_id"]
            if replicated is not None:
                require(type(replicated) is str and 1 <= len(replicated) <= 1024,
                        "invalid replica version")
        version_key = (source, key, version)
        binding = (pair, engine)
        require(version_key not in seen_versions, "duplicate source object version")
        require((source, key) not in seen_keys, "multiple versions supplied for one backup object")
        require(binding not in seen_bindings, "duplicate backup engine binding")
        seen_versions.add(version_key)
        seen_keys.add((source, key))
        seen_bindings.add(binding)
        validated.append({"pair_id": pair, "engine": engine, "key_sha256":
                          hashlib.sha256(key.encode()).hexdigest(), "version_id": version,
                          "bytes": obj["bytes"], "sha256": digest,
                          "retain_until": retain_until, "legal_hold": obj["legal_hold"],
                          "replication_status": obj["replication_status"],
                          "replicated_version_id": replicated,
                          "replicated_sha256": obj["replicated_sha256"],
                          "replicated_retain_until": obj["replicated_retain_until"],
                          "replicated_legal_hold": obj["replicated_legal_hold"]})

    by_pair = {}
    for item in validated:
        by_pair.setdefault(item["pair_id"], set()).add(item["engine"])
    require(all(engines == {"postgres", "clickhouse"} for engines in by_pair.values()),
            "each backup pair must contain exactly both database engines")
    return {
        "source_bucket": source,
        "destination_bucket": destination,
        "object_count": len(validated),
        "pair_count": len(by_pair),
        "compliance_mode_verified": True,
        "versioning_verified": True,
        "object_lock_verified": True,
        "replication_verified": policy["require_replication"],
        "earliest_retain_until": earliest,
        "objects": sorted(validated, key=lambda item: (item["pair_id"], item["engine"])),
    }


def validate_inventory_binding(inventory_data, receipt):
    fields(inventory_data, ("schema_version", "deployment", "pairs"))
    integer(inventory_data["schema_version"], 1, 1)
    require(inventory_data["deployment"] == receipt["deployment"],
            "backup inventory deployment mismatch")
    pairs = inventory_data["pairs"]
    require(type(pairs) is list and 0 < len(pairs) <= MAX_OBJECTS // 2,
            "invalid backup inventory pair count")
    expected = {}
    pair_ids = set()
    for pair in pairs:
        fields(pair, ("id", "postgres", "clickhouse", "restore_evidence"))
        pair_id = ident(pair["id"])
        require(pair_id not in pair_ids, "duplicate backup inventory pair")
        pair_ids.add(pair_id)
        for engine in ("postgres", "clickhouse"):
            artifact = pair[engine]
            fields(artifact, ("kind", "captured_at", "file", "bytes", "sha256"))
            require(artifact["kind"] == "full", "only full backup inventory artifacts are supported")
            expected[(pair_id, engine)] = {
                "bytes": integer(artifact["bytes"], 1, 2**40),
                "sha256": sha(artifact["sha256"]),
                "captured_at": integer(artifact["captured_at"], 1, MAX_EPOCH),
            }
    observed = {}
    for obj in receipt["objects"]:
        key = (ident(obj["pair_id"]), obj["engine"])
        require(key not in observed, "duplicate backup object binding")
        observed[key] = {name: obj[name] for name in ("bytes", "sha256", "captured_at")}
    require(observed == expected, "S3 object inventory does not exactly match pinned backup inventory")
    return len(pairs)


def review(policy_path, policy_sha256, inventory_path, inventory_sha256,
           receipt_path, receipt_sha256, as_of, reviewer_public_key=None,
           reviewer_key_sha256=None, reviewer_signature=None):
    paths = [Path(path).absolute() for path in (policy_path, inventory_path, receipt_path)]
    require(len(set(paths)) == len(paths), "policy, inventory and receipt must be separate files")
    supplied = (reviewer_public_key is not None, reviewer_key_sha256 is not None,
                reviewer_signature is not None)
    require(not any(supplied) or all(supplied),
            "reviewer key, fingerprint and signature must be supplied together")
    with pinned_json(policy_path, policy_sha256) as policy:
        validate_policy(policy, as_of)
        with pinned_json(inventory_path, inventory_sha256) as backup_inventory:
            with signature.pinned_bytes(receipt_path, MAX_METADATA, receipt_sha256) as raw:
                receipt = parse(raw)
                require(receipt["inventory_sha256"] == inventory_sha256,
                        "receipt inventory digest mismatch")
                evidence = validate_receipt(receipt, policy, as_of)
                pair_count = validate_inventory_binding(backup_inventory, receipt)
                evidence["pair_count"] = pair_count
                approval = {}
                if all(supplied):
                    message = signature.object_lock_review_message(policy_sha256,
                                                                   receipt_sha256, as_of)
                    with signature.pinned_bytes(reviewer_public_key,
                                                signature.MAX_PUBLIC_KEY_BYTES) as public_key:
                        with signature.pinned_bytes(
                                reviewer_signature, signature.ED25519_SIGNATURE_BYTES) as signed:
                            approval = signature.verify_ed25519_signature(
                                message, public_key, signed, reviewer_key_sha256)
                authenticated = bool(approval)
                return {
                    "schema_version": 1,
                    "kind": "s3_object_lock_retention_review",
                    "as_of": as_of,
                    "policy_id": policy["policy_id"],
                    "deployment": policy["deployment"],
                    "inventory_sha256": inventory_sha256,
                    "reviewer": policy["reviewer"],
                    "policy_sha256": policy_sha256,
                    "receipt_sha256": receipt_sha256,
                    "reviewer_authenticated": authenticated,
                    "reviewer_key_sha256": approval.get("reviewer_key_sha256"),
                    "reviewer_signature_sha256": approval.get("reviewer_signature_sha256"),
                    "evidence": evidence,
                    "retention_review_passed": True,
                    "production_qualified": False,
                    "deletion_authorized": False,
                }

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--policy-sha256", required=True)
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--inventory-sha256", required=True)
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("--receipt-sha256", required=True)
    parser.add_argument("--as-of", type=int, required=True)
    parser.add_argument("--reviewer-public-key", type=Path)
    parser.add_argument("--reviewer-key-sha256")
    parser.add_argument("--reviewer-signature", type=Path)
    args = parser.parse_args()
    try:
        result = review(args.policy, args.policy_sha256, args.inventory,
                        args.inventory_sha256, args.receipt, args.receipt_sha256,
                        args.as_of, args.reviewer_public_key,
                        args.reviewer_key_sha256, args.reviewer_signature)
        print(json.dumps(result, sort_keys=True, indent=2))
        return 0
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"Object Lock retention review refused: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
