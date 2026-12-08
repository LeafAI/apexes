#!/usr/bin/env python3
"""Replay and attest an exact retained Spot trade review with detached Ed25519.

Signatures bind the selected evidence bytes and reproduced comparison, not
the authenticity, completeness or account correspondence of venue captures.
"""
import argparse
from contextlib import ExitStack
from pathlib import Path
import subprocess
import sys

import attest_execution_export as attestation
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_spot_trade_identities as identity

DOMAIN = b"APEXES-SPOT-TRADE-REVIEW-ATTESTATION-V1\n"
MAX_RECEIPT = 64 * 1024 * 1024
require = audit.require


def statement(selection, report, evidence, manifest, receipt, loader):
    # Independently reconstruct the full review before admitting a signature.
    # Never trust a claimed match or an edited list of differences.
    retained = audit.parse(receipt, MAX_RECEIPT)
    reconstructed = identity.compare(selection, report, evidence, manifest, loader)
    require(audit.canonical(retained) == audit.canonical(reconstructed),
            "retained comparison differs from independent replay")
    return {
        "schema_version": 1,
        "kind": "binance_spot_trade_review_attestation",
        "review_sha256": attestation.sha(receipt),
        "review_bytes": len(receipt),
        **{key: reconstructed[key] for key in (
            "selection_sha256", "report_sha256", "trade_evidence_sha256",
            "manifest_sha256", "database_identity_sha256", "journal_sha256",
            "account_scope_sha256", "window", "captures",
            "oms_reported_exit_code", "oms_trade_count", "venue_trade_count",
            "matched_count", "oms_only_count", "venue_only_count", "changed_count",
            "selected_trade_identity_match", "zero_fee_asset_ignored",
        )},
        "review_replayed": True,
        "database_replayed": False,
        "account_scope_independently_verified": False,
        "venue_source_authenticity_verified": False,
        "venue_coverage_verified": False,
        "external_exchange_reconciled": False,
        "regulatory_certification": False,
    }


def message(value):
    return DOMAIN + audit.canonical(value)


def read_inputs(stack, args):
    def read(path, maximum, pin):
        return stack.enter_context(audit.pinned_regular(path, maximum, pin))[0]
    selected = read(args.selection, attestation.MAX_SELECTION, args.selection_sha256)
    report = read(args.report, attestation.MAX_REPORT, args.report_sha256)
    evidence = read(args.trade_evidence, identity.MAX_EVIDENCE, args.trade_evidence_sha256)
    manifest = read(args.manifest, aggregate.MAX_MANIFEST_BYTES, args.manifest_sha256)
    receipt = read(args.review, MAX_RECEIPT, args.review_sha256)

    def load(symbol, pin):
        return read(args.capture_dir / aggregate.capture_filename(symbol),
                    aggregate.MAX_PAGE_BYTES, pin)
    return selected, report, evidence, manifest, receipt, load


def read_statement(stack, args):
    return statement(*read_inputs(stack, args))


def prepare(args):
    with ExitStack() as stack:
        value = read_statement(stack, args)
        signed = message(value)
    audit.write_exclusive(args.output, signed)
    return {"statement": value, "message_sha256": attestation.sha(signed),
            "signature_verified": False}


def verify(args):
    with ExitStack() as stack:
        value = read_statement(stack, args)
        key, _ = stack.enter_context(audit.pinned_regular(args.public_key, audit.MAX_PUBLIC_KEY))
        signature, _ = stack.enter_context(audit.pinned_regular(args.signature, audit.SIGNATURE_BYTES))
        signed = message(value)
        proof = audit.verify_signature(signed, key, signature, args.signer_key_sha256)
    receipt = {
        "schema_version": 1, "kind": "binance_spot_trade_review_signature_verification",
        "statement": value, "message_sha256": attestation.sha(signed),
        "signer_key_sha256": proof["reviewer_key_sha256"],
        "signature_sha256": proof["reviewer_signature_sha256"],
        "signature_verified": True,
    }
    if args.output is not None:
        audit.write_exclusive(args.output, audit.canonical(receipt))
    return receipt


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    subs = root.add_subparsers(dest="command", required=True)
    for name in ("prepare", "verify"):
        cmd = subs.add_parser(name)
        for field in ("selection", "report", "trade-evidence", "manifest", "review"):
            cmd.add_argument("--" + field, type=Path, required=True)
            cmd.add_argument("--" + field + "-sha256", required=True)
        cmd.add_argument("--capture-dir", type=Path, required=True)
        cmd.add_argument("--output", type=Path, required=name == "prepare")
        if name == "verify":
            cmd.add_argument("--public-key", type=Path, required=True)
            cmd.add_argument("--signature", type=Path, required=True)
            cmd.add_argument("--signer-key-sha256", required=True)
    return root


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        result = prepare(args) if args.command == "prepare" else verify(args)
    except (OSError, ValueError, TypeError, OverflowError, RecursionError,
            subprocess.TimeoutExpired):
        print("Spot trade review attestation refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(audit.canonical(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
