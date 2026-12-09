#!/usr/bin/env python3
"""Offline completeness/integrity check for an operator-reviewed release dossier.

Does not execute a deployment, attest that evidence is truthful, or authorize orders.
"""
import argparse
import hashlib
import json
import os
import stat
import re
import sys
from pathlib import Path

GATES = {
    "workspace_ci": "hosted_ci",
    "binance_testnet_startup": "authorized_testnet",
    "binance_testnet_reconnect": "authorized_testnet",
    "binance_testnet_restart": "authorized_testnet",
    "binance_testnet_halt": "authorized_testnet",
    "binance_testnet_flatten": "authorized_testnet",
    "graceful_stop_policy": "operator_review",
    "spot_unwind_policy": "operator_review",
    "stale_data_flatten_policy": "operator_review",
    "physical_gpu": "physical_gpu",
    "live_network": "authorized_live_network",
    "postgres_recovery": "deployment_recovery",
    "clickhouse_recovery": "deployment_recovery",
    "release_review": "operator_review",
    "critical_defects": "operator_review",
}
HEX = re.compile(r"[0-9a-f]{64}")
COMMIT = re.compile(r"[0-9a-f]{40}")
MAX_MANIFEST = 1024 * 1024
MAX_EVIDENCE = 64 * 1024 * 1024


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def refuse_noninteger(_):
    raise ValueError("noninteger manifest number")


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def open_directory(path, *, dir_fd=None):
    return os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dir_fd)


def read_regular(fd, limit, consume):
    before = os.fstat(fd)
    require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1,
            "expected singly linked regular file")
    require(0 < before.st_size <= limit, "file size outside bounds")
    total = 0
    with os.fdopen(fd, "rb", closefd=False) as stream:
        for block in iter(lambda: stream.read(65536), b""):
            total += len(block)
            require(total <= limit, "file exceeds size limit")
            consume(block)
    require(total == before.st_size and identity(before) == identity(os.fstat(fd)),
            "file changed during read")


def digest_file(root_fd, relative, observed=None):
    require(isinstance(relative, str) and 0 < len(relative) <= 512, "invalid evidence path")
    parts = relative.split("/")
    require(len(parts) <= 32 and all(part not in ("", ".", "..") and "\x00" not in part for part in parts),
            "evidence path must be relative and canonical")
    # Keep the entire descriptor chain until the leaf has been read and
    # checked. Detect observed replacements even when bytes are identical.
    directories = []
    try:
        fd = root_fd
        for part in parts[:-1]:
            child = open_directory(part, dir_fd=fd)
            directories.append((fd, part, child))
            fd = child
        snapshots = [(parent, name, child, identity(os.fstat(child)))
                     for parent, name, child in directories]
        leaf = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        try:
            h = hashlib.sha256()
            leaf_before = before = identity(os.fstat(leaf))
            read_regular(leaf, MAX_EVIDENCE, h.update)
            require(before == identity(os.fstat(leaf)) == identity(os.stat(parts[-1], dir_fd=fd, follow_symlinks=False)),
                    "evidence leaf identity changed")
        finally:
            os.close(leaf)
        for parent, name, child, before in reversed(snapshots):
            require(before == identity(os.fstat(child)) == identity(os.stat(name, dir_fd=parent, follow_symlinks=False)),
                    "evidence directory identity changed")
        if observed is not None:
            observed.extend([snapshot[3] for snapshot in snapshots])
            observed.append(leaf_before)
        return h.hexdigest()
    finally:
        for _, _, child in reversed(directories):
            os.close(child)


def recheck_evidence(root_fd, relative, observed):
    # Reopen directories without following symlinks. Only stat the leaf;
    # no second full evidence read and no unbounded retained descriptors.
    parts = relative.split("/")
    fd = root_fd
    try:
        for part, expected in zip(parts[:-1], observed[:-1]):
            child = open_directory(part, dir_fd=fd)
            if fd != root_fd:
                os.close(fd)
            fd = child
            require(identity(os.fstat(fd)) == expected, "previous evidence directory changed")
        require(identity(os.stat(parts[-1], dir_fd=fd, follow_symlinks=False)) == observed[-1],
                "previous evidence leaf changed")
    finally:
        if fd != root_fd:
            os.close(fd)


def check_open(manifest, root_fd, commit, release_sha256, manifest_name=None, manifest_sha256=None):
    require(isinstance(commit, str) and COMMIT.fullmatch(commit), "invalid expected commit")
    require(isinstance(release_sha256, str) and HEX.fullmatch(release_sha256),
            "invalid expected release digest")
    require(isinstance(manifest, dict) and set(manifest) == {
        "schema_version", "commit", "release_sha256", "gates",
    }, "invalid dossier fields")
    require(type(manifest["schema_version"]) is int and manifest["schema_version"] == 1,
            "unsupported schema")
    require(manifest["commit"] == commit and manifest["release_sha256"] == release_sha256,
            "dossier does not match intended release")
    gates = manifest["gates"]
    require(isinstance(gates, dict) and set(gates) == set(GATES), "missing or unknown gates")
    failures = []
    used = set()
    reviewed = []
    for name, required_kind in GATES.items():
        try:
            gate = gates[name]
            require(isinstance(gate, dict) and set(gate) == {
                "kind", "status", "reviewer", "evidence", "sha256",
            }, "invalid gate fields")
            require(gate["kind"] == required_kind, "incorrect evidence category")
            require(gate["status"] == "passed", "gate not passed")
            reviewer = gate["reviewer"]
            require(isinstance(reviewer, str) and 0 < len(reviewer.strip()) <= 128
                    and reviewer.isprintable(), "missing reviewer")
            expected = gate["sha256"]
            require(isinstance(expected, str) and HEX.fullmatch(expected), "invalid evidence digest")
            require(gate["evidence"] != manifest_name, "manifest cannot serve as gate evidence")
            require(expected != manifest_sha256, "manifest bytes cannot serve as gate evidence")
            observed = []
            require(digest_file(root_fd, gate["evidence"], observed) == expected, "evidence digest mismatch")
            require(expected not in used, "same evidence bytes reused across gates")
            used.add(expected)
            reviewed.append((name, gate["evidence"], observed))
        except (UnicodeError, OSError):
            failures.append({"gate": name, "reason": "cannot read evidence"})
        except ValueError as exc:
            # Only explicit validation messages are reported.
            failures.append({"gate": name, "reason": str(exc)})
    for name, relative, observed in reviewed:
        try:
            recheck_evidence(root_fd, relative, observed)
        except (ValueError, OSError):
            failures.append({"gate": name, "reason": "previously reviewed evidence changed"})
    return {
        "commit": commit,
        "release_sha256": release_sha256,
        "dossier_complete": not failures,
        "failures": failures,
        "deployment_authorized": False,
    }


def check(manifest, root, commit, release_sha256):
    fd = open_directory(root)
    try:
        before = identity(os.fstat(fd))
        result = check_open(manifest, fd, commit, release_sha256)
        require(before == identity(os.fstat(fd)) == identity(os.stat(root, follow_symlinks=False)),
                "dossier root identity changed")
        return result
    finally:
        os.close(fd)


def verify_manifest(path, commit, release_sha256, expected_manifest):
    require(isinstance(expected_manifest, str) and HEX.fullmatch(expected_manifest),
            "invalid expected manifest digest")
    path = Path(path)
    root = open_directory(path.parent)
    try:
        root_before = identity(os.fstat(root))
        leaf = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=root)
        try:
            raw = bytearray()
            before = identity(os.fstat(leaf))
            read_regular(leaf, MAX_MANIFEST, raw.extend)
            actual = hashlib.sha256(raw).hexdigest()
            require(actual == expected_manifest, "manifest digest mismatch")
            dossier = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                                 parse_float=refuse_noninteger, parse_constant=refuse_noninteger)
            result = check_open(dossier, root, commit, release_sha256, path.name, actual)
            require(before == identity(os.fstat(leaf)) == identity(os.stat(path.name, dir_fd=root, follow_symlinks=False)),
                    "manifest identity changed")
            require(root_before == identity(os.fstat(root)) == identity(path.parent.lstat()),
                    "dossier root identity changed")
            result["manifest_sha256"] = actual
            return result
        finally:
            os.close(leaf)
    finally:
        os.close(root)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--release-sha256", required=True)
    parser.add_argument("--manifest-sha256", required=True)
    args = parser.parse_args()
    try:
        result = verify_manifest(args.manifest, args.commit, args.release_sha256,
                                 args.manifest_sha256)
    except (ValueError, OSError, RecursionError):
        print("Invalid or unreadable release dossier", file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result["dossier_complete"] else 1


if __name__ == "__main__":
    sys.exit(main())
