#!/usr/bin/env python3
"""Read-only paired database backup inventory and retention review."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys

import recovery_review_signature as signature

MAX_METADATA = 4 * 1024 * 1024
MAX_PAIRS = 1000
MAX_ARTIFACT = 1024 ** 4
MAX_EPOCH = 253402300799
DAY = 86400
ENGINES = ("postgres", "clickhouse")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def fields(value, expected):
    require(type(value) is dict and set(value) == set(expected), "unexpected schema")


def integer(value, minimum, maximum):
    require(type(value) is int and minimum <= value <= maximum, "integer outside bounds")
    return value


def ident(value):
    require(type(value) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value),
            "invalid identifier")
    return value


def sha(value):
    require(type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value), "invalid digest")
    return value


def canonical(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=True,
                       separators=(",", ":")) + "\n").encode("ascii")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def refuse_float(_):
    raise ValueError("noninteger JSON number")


def parse(data):
    require(0 < len(data) <= MAX_METADATA, "metadata size outside bounds")
    return json.loads(data.decode("utf-8"), object_pairs_hook=unique_pairs,
                      parse_float=refuse_float, parse_constant=refuse_float)


def validate_policy(policy, as_of):
    fields(policy, ("schema_version", "policy_id", "deployment", "reviewer",
                    "min_pairs", "min_age_days", "max_latest_age_hours",
                    "max_restore_age_days", "max_pair_skew_seconds", "holds"))
    require(integer(policy["schema_version"], 1, 1) == 1, "unsupported version")
    for name in ("policy_id", "deployment", "reviewer"):
        ident(policy[name])
    integer(as_of, 1, MAX_EPOCH)
    integer(policy["min_pairs"], 2, MAX_PAIRS)
    integer(policy["min_age_days"], 1, 3650)
    integer(policy["max_latest_age_hours"], 1, 24 * 365)
    integer(policy["max_restore_age_days"], 1, 3650)
    integer(policy["max_pair_skew_seconds"], 0, DAY)
    holds = policy["holds"]
    require(type(holds) is list and len(holds) <= MAX_PAIRS, "invalid holds")
    require(len({ident(item) for item in holds}) == len(holds), "duplicate hold")
    return policy


def file_identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def read_regular(root, name, size, *, metadata=False):
    name = ident(name)
    require(name not in (".", ".."), "invalid file name")
    limit = MAX_METADATA if metadata else MAX_ARTIFACT
    integer(size, 1, limit)
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=root)
    try:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                and before.st_size == size, "unexpected file type or size")
        hasher = hashlib.sha256()
        remaining = size
        pieces = []
        with os.fdopen(fd, "rb", closefd=False) as stream:
            while remaining:
                chunk = stream.read(min(1024 * 1024, remaining))
                require(bool(chunk), "short read")
                hasher.update(chunk)
                if metadata:
                    pieces.append(chunk)
                remaining -= len(chunk)
            require(not stream.read(1), "unexpected trailing bytes")
        require(file_identity(before) == file_identity(os.fstat(fd)) ==
                file_identity(os.stat(name, dir_fd=root, follow_symlinks=False)),
                "file changed while reading")
        return hasher.hexdigest(), b"".join(pieces)
    finally:
        os.close(fd)


def checked_file(root, spec, used, *, metadata=False, observed=None):
    fields(spec, ("file", "bytes", "sha256"))
    name = ident(spec["file"])
    require(name not in used, "reused evidence path")
    used.add(name)
    before = file_identity(os.stat(name, dir_fd=root, follow_symlinks=False))
    actual, data = read_regular(root, name, spec["bytes"], metadata=metadata)
    require(before == file_identity(os.stat(name, dir_fd=root, follow_symlinks=False)),
            "evidence identity changed")
    if observed is not None:
        observed[name] = before
    require(actual == sha(spec["sha256"]), "artifact digest mismatch")
    return data


def validate_inventory(inventory, policy, as_of, root):
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        before = file_identity(os.fstat(fd))
        result = validate_inventory_fd(inventory, policy, as_of, fd)
        require(before == file_identity(os.fstat(fd)) ==
                file_identity(os.stat(root, follow_symlinks=False)),
                "artifact root changed while reading")
        return result
    finally:
        os.close(fd)


def validate_inventory_fd(inventory, policy, as_of, root):
    fields(inventory, ("schema_version", "deployment", "pairs"))
    integer(inventory["schema_version"], 1, 1)
    require(inventory["deployment"] == policy["deployment"], "deployment mismatch")
    pairs = inventory["pairs"]
    require(type(pairs) is list and 0 < len(pairs) <= MAX_PAIRS,
            "invalid inventory size")
    used, ids, hashes, captures = set(), set(), set(), set()
    engine_captures = {engine: set() for engine in ENGINES}
    validated = []
    observed = {}
    for pair in pairs:
        fields(pair, ("id", "postgres", "clickhouse", "restore_evidence"))
        pair_id = ident(pair["id"])
        require(pair_id not in ids, "duplicate pair")
        ids.add(pair_id)
        times, artifacts = [], {}
        for engine in ENGINES:
            artifact = pair[engine]
            fields(artifact, ("kind", "captured_at", "file", "bytes", "sha256"))
            require(artifact["kind"] == "full", "only full backups supported")
            captured = integer(artifact["captured_at"], 1, as_of)
            require(captured not in engine_captures[engine], "duplicate engine capture time")
            engine_captures[engine].add(captured)
            times.append(captured)
            spec = {key: artifact[key] for key in ("file", "bytes", "sha256")}
            checked_file(root, spec, used, observed=observed)
            key = spec["sha256"]
            require(key not in hashes, "backup reused in another pair")
            hashes.add(key)
            artifacts[engine] = spec["sha256"]
        require(max(times) - min(times) <= policy["max_pair_skew_seconds"],
                "pair time skew exceeds policy")
        require(min(times) not in captures, "duplicate generation capture time")
        captures.add(min(times))
        evidence = parse(checked_file(root, pair["restore_evidence"], used, metadata=True, observed=observed))
        fields(evidence, ("schema_version", "deployment", "pair_id", "artifacts",
                          "restored_at", "reviewer", "result"))
        integer(evidence["schema_version"], 1, 1)
        require(evidence["deployment"] == policy["deployment"] and
                evidence["pair_id"] == pair_id and evidence["artifacts"] == artifacts,
                "restore evidence binding mismatch")
        ident(evidence["reviewer"])
        require(evidence["result"] == "passed", "restore not reported successful")
        restored = integer(evidence["restored_at"], max(times), as_of)
        validated.append({"id": pair_id, "captured_at": min(times),
                          "restored_at": restored,
                          "restore_fresh": as_of - restored <= policy["max_restore_age_days"] * DAY})
    for name, before in observed.items():
        require(before == file_identity(os.stat(name, dir_fd=root, follow_symlinks=False)),
                "previously reviewed evidence changed")
    require(set(policy["holds"]) <= ids, "hold refers to absent inventory pair")
    return sorted(validated, key=lambda pair: (-pair["captured_at"], pair["id"]))


def plan(pairs, policy, as_of):
    fresh = [pair for pair in pairs if pair["restore_fresh"]]
    recent = bool(fresh) and as_of - fresh[0]["captured_at"] <= policy["max_latest_age_hours"] * 3600
    ready = len(fresh) >= policy["min_pairs"] and recent
    protected = {pair["id"] for pair in fresh[:policy["min_pairs"]]}
    decisions = []
    for pair in pairs:
        reasons = []
        if not ready:
            reasons.append("inventory_readiness_not_met")
        if pair["id"] in policy["holds"]:
            reasons.append("explicit_hold")
        if pair["id"] in protected:
            reasons.append("minimum_verified_generations")
        if as_of - pair["captured_at"] < policy["min_age_days"] * DAY:
            reasons.append("minimum_age")
        if not pair["restore_fresh"]:
            reasons.append("restore_evidence_stale")
        decisions.append({"id": pair["id"], "captured_at": pair["captured_at"],
                          "restored_at": pair["restored_at"],
                          "disposition": "retain" if reasons else "manual_review_candidate",
                          "reasons": reasons})
    return {"schema_version": 1, "kind": "offline_retention_review",
            "as_of": as_of, "policy_id": policy["policy_id"],
            "deployment": policy["deployment"], "inventory_ready": ready,
            "fresh_restore_pairs": len(fresh), "decisions": decisions,
            "deletion_authorized": False, "production_qualified": False}


@contextmanager
def pinned_metadata(path, expected):
    expected = sha(expected)
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = file_identity(os.fstat(parent))
        leaf = os.open(ident(path.name), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = os.fstat(leaf)
            require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1,
                    "expected singly linked metadata file")
            integer(before.st_size, 1, MAX_METADATA)
            with os.fdopen(leaf, "rb", closefd=False) as stream:
                data = stream.read(MAX_METADATA + 1)
            require(len(data) == before.st_size and digest(data) == expected,
                    "metadata size or digest mismatch")
            def check_identity():
                require(file_identity(before) == file_identity(os.fstat(leaf)) ==
                        file_identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
                        "metadata identity changed")
                require(parent_before == file_identity(os.fstat(parent)) ==
                        file_identity(path.parent.lstat()), "metadata parent changed")
            check_identity()
            yield parse(data)
            check_identity()
        finally:
            os.close(leaf)
    finally:
        os.close(parent)


def read_metadata(path, expected):
    with pinned_metadata(path, expected) as value:
        return value


def review(policy_path, policy_sha, inventory_path, inventory_sha, root, as_of,
           reviewer_public_key=None, reviewer_key_sha256=None,
           reviewer_signature=None):
    require(Path(policy_path).absolute() != Path(inventory_path).absolute(),
            "policy and inventory must be separate files")
    supplied = (reviewer_public_key is not None, reviewer_key_sha256 is not None,
                reviewer_signature is not None)
    require(not any(supplied) or all(supplied),
            "reviewer key, fingerprint and signature must be supplied together")
    with pinned_metadata(policy_path, policy_sha) as policy, \
            pinned_metadata(inventory_path, inventory_sha) as inventory:
        policy = validate_policy(policy, as_of)
        pairs = validate_inventory(inventory, policy, as_of, root)
        result = plan(pairs, policy, as_of)
        approval = {}
        if all(supplied):
            message = signature.retention_review_message(policy_sha, inventory_sha, as_of)
            with signature.pinned_bytes(reviewer_public_key,
                                        signature.MAX_PUBLIC_KEY_BYTES) as public_key_bytes:
                with signature.pinned_bytes(reviewer_signature,
                                            signature.ED25519_SIGNATURE_BYTES) as signature_bytes:
                    approval = signature.verify_ed25519_signature(
                        message, public_key_bytes, signature_bytes, reviewer_key_sha256)
    result["policy_sha256"] = policy_sha
    result["inventory_sha256"] = inventory_sha
    result["reviewer_authenticated"] = bool(approval)
    result["reviewer_approval_valid"] = bool(approval) and result["inventory_ready"]
    result["authenticated_reviewer"] = policy["reviewer"] if approval else None
    result["reviewer_key_sha256"] = approval.get("reviewer_key_sha256")
    result["reviewer_signature_sha256"] = approval.get("reviewer_signature_sha256")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--policy", required=True, type=Path)
    parser.add_argument("--policy-sha256", required=True)
    parser.add_argument("--inventory", required=True, type=Path)
    parser.add_argument("--inventory-sha256", required=True)
    parser.add_argument("--artifact-root", required=True, type=Path)
    parser.add_argument("--as-of", required=True, type=int, help="Explicit UTC Unix seconds")
    parser.add_argument("--reviewer-public-key", type=Path,
                        help="Ed25519 public key for the policy-named approver")
    parser.add_argument("--reviewer-key-sha256",
                        help="independently trusted SHA-256 of DER SubjectPublicKeyInfo")
    parser.add_argument("--reviewer-signature", type=Path,
                        help="64-byte Ed25519 signature over the pinned retention review inputs")
    args = parser.parse_args()
    try:
        require(args.artifact_root.is_dir() and not args.artifact_root.is_symlink(),
                "invalid artifact root")
        result = review(args.policy, args.policy_sha256, args.inventory,
                        args.inventory_sha256, args.artifact_root, args.as_of,
                        args.reviewer_public_key, args.reviewer_key_sha256,
                        args.reviewer_signature)
    except (ValueError, TypeError, OSError, RecursionError, OverflowError,
            subprocess.SubprocessError):
        print("Backup inventory refused; review trusted metadata and artifacts.", file=sys.stderr)
        return 2
    print(canonical(result).decode("ascii"), end="")
    return 0 if result["inventory_ready"] else 1


if __name__ == "__main__":
    sys.exit(main())
