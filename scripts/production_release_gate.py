#!/usr/bin/env python3
"""Offline completeness/integrity check for an operator-reviewed release dossier.

Does not execute a deployment, attest that evidence is truthful, or authorize orders.
"""
import argparse
import hashlib
import json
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


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def digest_file(root, relative):
    require(isinstance(relative, str) and 0 < len(relative) <= 512, "invalid evidence path")
    path = Path(relative)
    require(not path.is_absolute() and ".." not in path.parts, "evidence path must be relative")
    candidate = root
    for part in path.parts:
        candidate = candidate / part
        require(not candidate.is_symlink(), "symlink evidence forbidden")
    require(candidate.is_file(), "missing evidence file")
    h = hashlib.sha256()
    size = 0
    with candidate.open("rb") as stream:
        for block in iter(lambda: stream.read(65536), b""):
            size += len(block)
            require(size <= MAX_EVIDENCE, "evidence exceeds size limit")
            h.update(block)
    require(size > 0, "empty evidence")
    return h.hexdigest()


def check(manifest, root, commit, release_sha256):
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
            require(digest_file(root, gate["evidence"]) == expected, "evidence digest mismatch")
            require(expected not in used, "same evidence bytes reused across gates")
            used.add(expected)
        except (ValueError, OSError) as exc:
            # Don't print paths or arbitrary evidence/manifest data.
            failures.append({"gate": name, "reason": str(exc) if isinstance(exc, ValueError)
                             else "cannot read evidence"})
    return {
        "commit": commit,
        "release_sha256": release_sha256,
        "dossier_complete": not failures,
        "failures": failures,
        "deployment_authorized": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--release-sha256", required=True)
    args = parser.parse_args()
    try:
        with args.manifest.open("rb") as stream:
            raw = stream.read(MAX_MANIFEST + 1)
        require(len(raw) <= MAX_MANIFEST, "manifest exceeds size limit")
        dossier = json.loads(raw, object_pairs_hook=unique_pairs)
        result = check(dossier, args.manifest.parent.resolve(), args.commit, args.release_sha256)
    except (ValueError, OSError, RecursionError):
        print("Invalid or unreadable release dossier", file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result["dossier_complete"] else 1


if __name__ == "__main__":
    sys.exit(main())
