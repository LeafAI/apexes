#!/usr/bin/env python3
"""Verify separately authorized, signed reviews of selected production gates.

A complete signed dossier is not deployment, trading or production authorization.
"""
import argparse
from contextlib import ExitStack
import hashlib
from pathlib import Path
import subprocess
import sys

import canary_audit as audit
import canary_release as policy
import production_release_gate as gate

MAX_REGISTRY = 256 * 1024
MAX_BUNDLE = 64 * 1024
MAX_REVIEWERS = 64
DOMAIN = b"APEXES-PRODUCTION-GATE-REVIEW-V1\n"
require = audit.require


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def exact(value, fields):
    require(type(value) is dict and set(value) == set(fields), "unexpected review fields")


def identifier(value):
    require(type(value) is str and policy.IDENT.fullmatch(value), "invalid reviewer identity")
    return value


def registry(raw):
    value = audit.parse(raw, MAX_REGISTRY)
    exact(value, ("schema_version", "namespace", "reviewers"))
    require(type(value["schema_version"]) is int and value["schema_version"] == 1,
            "unsupported review registry")
    identifier(value["namespace"])
    require(type(value["reviewers"]) is list and 1 <= len(value["reviewers"]) <= MAX_REVIEWERS,
            "invalid reviewer count")
    reviewers, key_pins, covered = {}, set(), set()
    for item in value["reviewers"]:
        exact(item, ("identity", "key_sha256", "public_key_pem", "gates"))
        identity = identifier(item["identity"])
        pin = audit.sha(item["key_sha256"])
        require(identity not in reviewers and pin not in key_pins,
                "duplicate reviewer identity or key")
        pem = item["public_key_pem"]
        require(type(pem) is str and pem.isascii() and 0 < len(pem) <= audit.MAX_PUBLIC_KEY,
                "invalid reviewer public key")
        allowed = item["gates"]
        require(type(allowed) is list and 1 <= len(allowed) <= len(gate.GATES)
                and all(type(name) is str and name in gate.GATES for name in allowed)
                and len(set(allowed)) == len(allowed), "invalid reviewer gate scope")
        reviewers[identity] = item
        key_pins.add(pin)
        covered.update(allowed)
    require(covered == set(gate.GATES), "registry cannot cover every required gate")
    return value, reviewers


def review_statement(dossier, manifest_pin, registry_pin, selected, reviewers, name):
    require(type(name) is str and name in gate.GATES, "unknown production gate")
    row = dossier["gates"][name]
    reviewer = row["reviewer"]
    require(type(reviewer) is str and reviewer in reviewers
            and name in reviewers[reviewer]["gates"], "reviewer not authorized for selected gate")
    require(row["kind"] == gate.GATES[name] and row["status"] == "passed",
            "selected gate has not passed")
    return {
        "schema_version": 1, "kind": "production_gate_review",
        "namespace": selected["namespace"], "registry_sha256": registry_pin,
        "manifest_sha256": manifest_pin, "commit": dossier["commit"],
        "release_sha256": dossier["release_sha256"], "gate": name,
        "evidence_kind": row["kind"], "disposition": row["status"],
        "evidence_path": row["evidence"], "evidence_sha256": row["sha256"],
        "reviewer": reviewer, "reviewer_key_sha256": reviewers[reviewer]["key_sha256"],
        "deployment_authorized": False, "trading_authorized": False,
    }


def message(statement):
    return DOMAIN + audit.canonical(statement)


def bundle(raw, args, selected):
    value = audit.parse(raw, MAX_BUNDLE)
    exact(value, ("schema_version", "namespace", "registry_sha256", "manifest_sha256",
                  "commit", "release_sha256", "signatures"))
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["namespace"] == selected["namespace"]
            and value["registry_sha256"] == args.registry_sha256
            and value["manifest_sha256"] == args.manifest_sha256
            and value["commit"] == args.commit and value["release_sha256"] == args.release_sha256,
            "signature bundle does not match selected release")
    signatures = value["signatures"]
    require(type(signatures) is dict and set(signatures) == set(gate.GATES),
            "missing or unexpected gate signatures")
    result = {}
    for name, encoded in signatures.items():
        require(type(encoded) is str and len(encoded) == audit.SIGNATURE_BYTES * 2,
                "invalid signature encoding")
        raw_signature = bytes.fromhex(encoded)
        require(raw_signature.hex() == encoded, "noncanonical signature encoding")
        result[name] = raw_signature
    return result


def dossier_check(args):
    result = gate.verify_manifest(args.manifest, args.commit, args.release_sha256,
                                  args.manifest_sha256)
    require(result["dossier_complete"] is True and result["deployment_authorized"] is False,
            "selected dossier incomplete")
    return result


def load(stack, args):
    # The original checker validates all relative paths, gate categories,
    # distinct evidence and exact file hashes. Retain the manifest and
    # registry descriptors across the signed review, not just their paths.
    dossier_check(args)
    raw, _ = stack.enter_context(audit.pinned_regular(
        args.manifest, gate.MAX_MANIFEST, args.manifest_sha256))
    dossier = audit.parse(raw, gate.MAX_MANIFEST)
    registry_raw, _ = stack.enter_context(audit.pinned_regular(
        args.registry, MAX_REGISTRY, args.registry_sha256))
    selected, reviewers = registry(registry_raw)
    statements = {name: review_statement(dossier, args.manifest_sha256, args.registry_sha256,
                                         selected, reviewers, name) for name in gate.GATES}
    return selected, reviewers, statements


def prepare(args):
    with ExitStack() as stack:
        _, _, statements = load(stack, args)
        require(args.gate in statements, "unknown selected gate")
        statement = statements[args.gate]
        dossier_check(args)
    return message(statement)


def verify(args):
    with ExitStack() as stack:
        selected, reviewers, statements = load(stack, args)
        bundle_raw, _ = stack.enter_context(audit.pinned_regular(
            args.bundle, MAX_BUNDLE, args.bundle_sha256))
        signatures = bundle(bundle_raw, args, selected)
        receipts = {}
        for name, statement in statements.items():
            reviewer = reviewers[statement["reviewer"]]
            evidence = audit.verify_signature(message(statement),
                reviewer["public_key_pem"].encode("ascii"), signatures[name],
                reviewer["key_sha256"])
            receipts[name] = {
                "reviewer": statement["reviewer"], "reviewer_key_sha256": evidence["reviewer_key_sha256"],
                "signature_sha256": evidence["reviewer_signature_sha256"],
                "message_sha256": sha(message(statement)),
                "evidence_sha256": statement["evidence_sha256"],
            }
        # Rehash every selected evidence file after signature verification.
        # This detects observed replacement; it is not an atomic filesystem
        # snapshot or independent assurance that the evidence is truthful.
        dossier_check(args)
    return {
        "schema_version": 1, "kind": "signed_production_dossier_review",
        "namespace": selected["namespace"], "commit": args.commit,
        "release_sha256": args.release_sha256, "manifest_sha256": args.manifest_sha256,
        "registry_sha256": args.registry_sha256, "bundle_sha256": args.bundle_sha256,
        "gate_count": len(receipts), "reviewer_count": len({row["reviewer"] for row in receipts.values()}),
        "gates": receipts, "dossier_complete": True, "all_gate_signatures_verified": True,
        "independent_human_review_attested": False, "evidence_truth_attested": False,
        "production_qualified": False, "deployment_authorized": False,
        "trading_authorized": False, "external_custody_attested": False,
    }


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--manifest", required=True, type=Path)
    p.add_argument("--manifest-sha256", required=True)
    p.add_argument("--commit", required=True)
    p.add_argument("--release-sha256", required=True)
    p.add_argument("--registry", required=True, type=Path)
    p.add_argument("--registry-sha256", required=True)
    sub = p.add_subparsers(dest="action", required=True)
    prep = sub.add_parser("prepare")
    prep.add_argument("--gate", choices=sorted(gate.GATES), required=True)
    prep.add_argument("--output", required=True, type=Path)
    ver = sub.add_parser("verify")
    ver.add_argument("--bundle", required=True, type=Path)
    ver.add_argument("--bundle-sha256", required=True)
    ver.add_argument("--output", required=True, type=Path)
    return p


def main():
    try:
        args = parser().parse_args()
        data = prepare(args) if args.action == "prepare" else audit.canonical(verify(args))
        audit.write_exclusive(args.output, data)
        return 0
    except (ValueError, TypeError, KeyError, OSError, RuntimeError,
            OverflowError, RecursionError, subprocess.SubprocessError):
        print("Signed production dossier review refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
