#!/usr/bin/env python3
"""Detached dual-role Ed25519 attestation of retained USD-M trade/income evidence.

Two independently pinned keys: collector claims selected original capture bytes;
reviewer signs a separately recomputed comparison and exact collector signature.
Neither role establishes actual venue provenance, account identity or coverage.
"""
import argparse
from contextlib import ExitStack
from pathlib import Path
import subprocess
import sys

import attest_execution_export as attest
import canary_audit as audit
import review_spot_trade_aggregates as aggregate
import review_spot_trade_identities as identities
import review_usdm_income as income
import review_usdm_trade_evidence as trades

require = audit.require
CAPTURE_DOMAIN = b"APEXES-USDM-INCOME-COLLECTOR-ATTESTATION-V1\n"
REVIEW_DOMAIN = b"APEXES-USDM-INCOME-REVIEWER-ATTESTATION-V1\n"
CAPTURE_KIND = "binance_usdm_selected_capture_claim"
REVIEW_KIND = "binance_usdm_replayed_income_review_claim"
MAX_REVIEW = income.MAX_RECEIPT
SCOPE_KEYS = ("selection_sha256", "report_sha256", "trade_evidence_sha256",
              "manifest_sha256", "contracts_sha256", "income_manifest_sha256",
              "database_identity_sha256", "journal_sha256", "account_scope_sha256", "window")


def role_pins(collector, reviewer):
    collector, reviewer = audit.sha(collector), audit.sha(reviewer)
    require(collector != reviewer, "collector and reviewer must have distinct key pins")
    return {"collector_key_sha256": collector, "reviewer_key_sha256": reviewer}


def read_inputs(stack, args):
    def read(path, maximum, pin):
        return stack.enter_context(audit.pinned_regular(path, maximum, pin))[0]
    selection = read(args.selection, attest.MAX_SELECTION, args.selection_sha256)
    report = read(args.report, attest.MAX_REPORT, args.report_sha256)
    evidence = read(args.trade_evidence, identities.MAX_EVIDENCE, args.trade_evidence_sha256)
    manifest = read(args.manifest, aggregate.MAX_MANIFEST_BYTES, args.manifest_sha256)
    contracts = read(args.contracts, trades.MAX_MAPPING, args.contracts_sha256)
    income_manifest = read(args.income_manifest, aggregate.MAX_MANIFEST_BYTES, args.income_manifest_sha256)

    def loader(directory):
        def load(key, pin):
            with audit.pinned_regular(directory / aggregate.capture_filename(key),
                                      aggregate.MAX_PAGE_BYTES, pin) as (raw, _):
                return raw
        return load

    return selection, report, evidence, manifest, contracts, income_manifest, loader(args.capture_dir), loader(args.income_dir)


def reconstruct(args, stack):
    pins = role_pins(args.collector_key_sha256, args.reviewer_key_sha256)
    inputs = read_inputs(stack, args)
    receipt = income.compare(*inputs)
    # Capture claim includes original manifests, exact pins and declared
    # query descriptors, not any claim that a real service was contacted.
    trade_manifest = aggregate.manifest(inputs[3], attest.validate_export(inputs[0], inputs[1]),
                                        product="Perpetual")
    income_manifest = income.manifest(inputs[5], receipt)
    capture_statement = {
        "schema_version": 1, "kind": CAPTURE_KIND,
        **pins,
        **{key: receipt[key] for key in SCOPE_KEYS},
        "trade_captures": aggregate.ordered_captures(trade_manifest),
        "income_captures": income_manifest["captures"],
        "selected_capture_bytes_validated": True,
        "declared_account_scope_only": True,
        "query_execution_independently_verified": False,
        "capture_source_authenticity_verified": False,
        "capture_coverage_verified": False,
        "account_scope_independently_verified": False,
        "regulatory_certification": False,
        "trading_authorization": False,
    }
    return capture_statement, receipt


def capture_message(value):
    return CAPTURE_DOMAIN + audit.canonical(value)


def review_message(value):
    return REVIEW_DOMAIN + audit.canonical(value)


def verify_role(stack, message, key_path, signature_path, pin):
    key, _ = stack.enter_context(audit.pinned_regular(key_path, audit.MAX_PUBLIC_KEY))
    sig, _ = stack.enter_context(audit.pinned_regular(signature_path, audit.SIGNATURE_BYTES))
    proof = audit.verify_signature(message, key, sig, pin)
    return {"key_sha256": proof["reviewer_key_sha256"],
            "signature_sha256": proof["reviewer_signature_sha256"]}


def review_statement(capture, reconstructed, raw_review, collector_proof):
    retained = audit.parse(raw_review, MAX_REVIEW)
    require(audit.canonical(retained) == raw_review
            and raw_review == audit.canonical(reconstructed),
            "retained income review differs from exact independent replay")
    require(collector_proof["key_sha256"] == capture["collector_key_sha256"],
            "collector proof has incorrect key")
    audit.sha(collector_proof["signature_sha256"])
    return {
        "schema_version": 1, "kind": REVIEW_KIND,
        "collector_key_sha256": capture["collector_key_sha256"],
        "reviewer_key_sha256": capture["reviewer_key_sha256"],
        "collector_message_sha256": attest.sha(capture_message(capture)),
        "collector_signature_sha256": collector_proof["signature_sha256"],
        "review_sha256": attest.sha(raw_review),
        "review_bytes": len(raw_review),
        **{key: reconstructed[key] for key in SCOPE_KEYS},
        "recomputed_trade_review_sha256": reconstructed["recomputed_trade_review_sha256"],
        "oms_reported_exit_code": reconstructed["oms_reported_exit_code"],
        "selected_trade_identity_match": reconstructed["selected_trade_identity_match"],
        "selected_trade_quote_match": reconstructed["selected_trade_quote_match"],
        "selected_trade_income_match": reconstructed["selected_trade_income_match"],
        "income_row_count": reconstructed["income_row_count"],
        "comparison_counts": reconstructed["comparison_counts"],
        "selected_funding_count": len(reconstructed["selected_funding_rows"]),
        "other_unreconciled_income_count": len(reconstructed["other_unreconciled_rows"]),
        "income_review_replayed": True,
        "collector_signature_verified": True,
        "database_replayed": False,
        "account_scope_independently_verified": False,
        "capture_source_authenticity_verified": False,
        "capture_coverage_verified": False,
        "actual_funding_reconciled": False,
        "actual_realized_pnl_reconciled": False,
        "actual_wallet_balances_reconciled": False,
        "external_exchange_reconciled": False,
        "regulatory_certification": False,
        "trading_authorization": False,
    }


def prepare_capture(args):
    with ExitStack() as stack:
        capture, _ = reconstruct(args, stack)
        message = capture_message(capture)
    audit.write_exclusive(args.output, message)
    return {"statement": capture, "message_sha256": attest.sha(message),
            "collector_signature_verified": False, "reviewer_signature_verified": False}


def replay_review(args, stack):
    capture, reconstructed = reconstruct(args, stack)
    collector_proof = verify_role(stack, capture_message(capture), args.collector_public_key,
                                  args.collector_signature, capture["collector_key_sha256"])
    raw_review, _ = stack.enter_context(audit.pinned_regular(args.review, MAX_REVIEW, args.review_sha256))
    value = review_statement(capture, reconstructed, raw_review, collector_proof)
    return capture, value, collector_proof


def prepare_review(args):
    with ExitStack() as stack:
        _, value, _ = replay_review(args, stack)
        message = review_message(value)
    audit.write_exclusive(args.output, message)
    return {"statement": value, "message_sha256": attest.sha(message),
            "collector_signature_verified": True, "reviewer_signature_verified": False}


def verify(args):
    with ExitStack() as stack:
        capture, value, collector = replay_review(args, stack)
        reviewer = verify_role(stack, review_message(value), args.reviewer_public_key,
                               args.reviewer_signature, value["reviewer_key_sha256"])
    result = {
        "schema_version": 1, "kind": "binance_usdm_dual_role_income_attestation_verification",
        "collector_statement": capture, "reviewer_statement": value,
        "collector_message_sha256": attest.sha(capture_message(capture)),
        "reviewer_message_sha256": attest.sha(review_message(value)),
        "collector_proof": collector, "reviewer_proof": reviewer,
        "distinct_key_pins_verified": True,
        "collector_signature_verified": True, "reviewer_signature_verified": True,
        "independent_operators_verified": False,
        "actual_source_provenance_verified": False,
        "external_exchange_reconciled": False,
        "regulatory_certification": False,
        "trading_authorization": False,
    }
    if args.output is not None:
        audit.write_exclusive(args.output, audit.canonical(result))
    return result


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    commands = root.add_subparsers(dest="command", required=True)
    for name in ("prepare-capture", "prepare-review", "verify"):
        cmd = commands.add_parser(name)
        for field in ("selection", "report", "trade-evidence", "manifest", "contracts", "income-manifest"):
            cmd.add_argument("--"+field, type=Path, required=True)
            cmd.add_argument("--"+field+"-sha256", required=True)
        cmd.add_argument("--capture-dir", type=Path, required=True)
        cmd.add_argument("--income-dir", type=Path, required=True)
        cmd.add_argument("--collector-key-sha256", required=True)
        cmd.add_argument("--reviewer-key-sha256", required=True)
        cmd.add_argument("--output", type=Path, required=name != "verify")
        if name != "prepare-capture":
            cmd.add_argument("--review", type=Path, required=True)
            cmd.add_argument("--review-sha256", required=True)
            cmd.add_argument("--collector-public-key", type=Path, required=True)
            cmd.add_argument("--collector-signature", type=Path, required=True)
        if name == "verify":
            cmd.add_argument("--reviewer-public-key", type=Path, required=True)
            cmd.add_argument("--reviewer-signature", type=Path, required=True)
    return root


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        result = {"prepare-capture": prepare_capture, "prepare-review": prepare_review,
                  "verify": verify}[args.command](args)
    except (OSError, ValueError, TypeError, OverflowError, RecursionError, subprocess.TimeoutExpired):
        print("USD-M dual-role income attestation refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(audit.canonical(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
