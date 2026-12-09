#!/usr/bin/env python3
"""Verify and independently attest the complete OMS rejected-order projection.

The signature binds retained bytes and checks their internal consistency.
It does not independently replay the journal, prove an exchange refusal,
or establish that the projection was produced by a trusted database.
"""
import argparse
import hashlib
from contextlib import ExitStack
from pathlib import Path
import subprocess
import sys
import uuid

import attest_execution_export as report
import canary_audit as audit

DOMAIN = b"APEXES-SUBMISSION-REFUSAL-EXPORT-SIGNATURE-V1\n"
SCOPE = "recorded_oms_rejected_orders_in_connected_schema"
MAX_ROWS = 100000
KINDS = ("unclassified", "local_health_gate", "gateway_definite_rejection")
require = audit.require


def order_identity(value):
    require(type(value) is str and len(value) == 36, "invalid order identity")
    parsed = uuid.UUID(value)
    require(str(parsed) == value and parsed.int != 0, "noncanonical order identity")
    return parsed.int


BASE_ROW_FIELDS = ("order_id", "instrument", "created_at", "updated_at",
                   "refusal_kind", "refused_at", "gateway_reason_sha256")
REASON_DOMAIN = b"apexes-gateway-submission-refusal-v1\0"
MAX_REASON_BYTES = 4096


def validate_row(row):
    require(type(row) is dict, "invalid row")
    keys = set(row.keys())
    require(keys == set(BASE_ROW_FIELDS) or keys == set(BASE_ROW_FIELDS) | {"gateway_reason"},
            "unexpected fields")
    key = order_identity(row["order_id"])
    instrument = row["instrument"]
    report.exact_fields(instrument, ("venue", "asset_class", "symbol", "side"))
    for field in instrument:
        report.label(instrument[field])
    require(instrument["side"] in ("Buy", "Sell"), "invalid order side")
    start = report.timestamp(row["created_at"])
    end = report.timestamp(row["updated_at"])
    require(start <= end, "noncausal order timestamps")
    kind = row["refusal_kind"]
    at = row["refused_at"]
    digest = row["gateway_reason_sha256"]
    if kind is None:
        require(at is None and digest is None, "partial unclassified provenance")
        kind = "unclassified"
    else:
        require(type(kind) is str and kind in KINDS[1:], "unsupported refusal kind")
        require(start <= report.timestamp(at) <= end, "noncausal refusal timestamp")
        reason = row.get("gateway_reason")
        if kind == "local_health_gate":
            require(digest is None and reason is None, "local refusal has gateway digest")
        else:
            audit.sha(digest)
            if reason is not None:
                require(type(reason) is str, "invalid gateway reason")
                raw = reason.encode("utf-8")
                require(1 <= len(raw) <= MAX_REASON_BYTES, "gateway reason out of bounds")
                if len(raw) < MAX_REASON_BYTES:
                    require(hashlib.sha256(REASON_DOMAIN + raw).hexdigest() == digest,
                            "gateway reason digest mismatch")
    if kind == "unclassified":
        require(row.get("gateway_reason") is None, "unclassified refusal has gateway reason")
    return key, kind


def validate_export(selection_bytes, evidence_bytes):
    selected = report.selected(selection_bytes)
    require(selected.get("window") is None
            and selected.get("expected_journal_sha256") is not None,
            "complete journal selection required")
    evidence = audit.parse(evidence_bytes, report.MAX_REPORT)
    report.exact_fields(evidence, ("schema_version", "scope", "report", "rejected_orders"))
    require(type(evidence["schema_version"]) is int and evidence["schema_version"] == 1
            and evidence["scope"] == SCOPE, "unsupported refusal export")
    # The embedded report is validated using the existing complete-report
    # admission; its canonical digest is derived, not a separate raw-file pin.
    embedded = audit.canonical(evidence["report"])
    base = report.validate_export(selection_bytes, embedded)
    require(base["report_kind"] == "complete", "complete report required")
    value = evidence["report"]["report"]["value"]
    counts = value["order_status_counts"]
    require(type(counts) is dict and set(counts) <=
            {"New", "PartiallyFilled", "Filled", "Cancelled", "Rejected"},
            "invalid order status counts")
    require(sum(report.count(n) for n in counts.values()) == base["snapshot_order_count"],
            "inconsistent order status totals")
    rows = report.rows(evidence["rejected_orders"])
    require(len(rows) <= MAX_ROWS and len(rows) == counts.get("Rejected", 0),
            "rejected-order count differs from complete report")
    totals = dict.fromkeys(KINDS, 0)
    previous = 0
    for row in rows:
        key, kind = validate_row(row)
        require(key > previous, "duplicate or unordered rejected order")
        previous = key
        totals[kind] += 1
    return {
        "schema_version": 1,
        "kind": "restricted_submission_refusal_export_attestation",
        "scope": SCOPE,
        "selection_sha256": report.sha(selection_bytes),
        "evidence_sha256": report.sha(evidence_bytes),
        "evidence_bytes": len(evidence_bytes),
        "embedded_report_canonical_sha256": base["report_sha256"],
        "database_identity_sha256": base["database_identity_sha256"],
        "database": base["database"],
        "schema": base["schema"],
        "journal_sha256": base["journal_sha256"],
        "producer_schema_version": base["producer_schema_version"],
        "reported_exit_code": base["reported_exit_code"],
        "snapshot_order_count": base["snapshot_order_count"],
        "snapshot_fill_count": base["snapshot_fill_count"],
        "snapshot_pre_trade_risk_refusal_count": base["snapshot_refusal_count"],
        "rejected_order_count": len(rows),
        "refusal_kind_counts": totals,
        "database_replayed": False,
        "projection_completeness_independently_verified": False,
        "gateway_reason_preimage_verified": False,
        "exchange_reconciliation_verified": False,
        "regulatory_certification": False,
    }


def message(statement):
    return DOMAIN + audit.canonical(statement)


def read_selected(stack, args):
    selected, _ = stack.enter_context(audit.pinned_regular(
        args.selection, report.MAX_SELECTION, args.selection_sha256))
    evidence, _ = stack.enter_context(audit.pinned_regular(
        args.evidence, report.MAX_REPORT, args.evidence_sha256))
    return validate_export(selected, evidence)


def prepare(args):
    with ExitStack() as stack:
        statement = read_selected(stack, args)
        signed = message(statement)
    audit.write_exclusive(args.output, signed)
    return {"statement": statement, "message_sha256": report.sha(signed),
            "signature_verified": False}


def verify(args):
    with ExitStack() as stack:
        statement = read_selected(stack, args)
        public, _ = stack.enter_context(audit.pinned_regular(args.public_key, audit.MAX_PUBLIC_KEY))
        signature, _ = stack.enter_context(audit.pinned_regular(args.signature, audit.SIGNATURE_BYTES))
        signed = message(statement)
        verified = audit.verify_signature(signed, public, signature, args.signer_key_sha256)
    result = {
        "schema_version": 1,
        "kind": "restricted_submission_refusal_signature_verification",
        "statement": statement,
        "message_sha256": report.sha(signed),
        "signer_key_sha256": verified["reviewer_key_sha256"],
        "signature_sha256": verified["reviewer_signature_sha256"],
        "signature_verified": True,
    }
    if args.output is not None:
        audit.write_exclusive(args.output, audit.canonical(result))
    return result


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    sub = root.add_subparsers(dest="command", required=True)
    for name in ("prepare", "verify"):
        command = sub.add_parser(name)
        for key in ("selection", "evidence"):
            command.add_argument("--"+key, required=True, type=Path)
            command.add_argument("--"+key+"-sha256", required=True)
        command.add_argument("--output", type=Path, required=name == "prepare")
        if name == "verify":
            command.add_argument("--public-key", required=True, type=Path)
            command.add_argument("--signature", required=True, type=Path)
            command.add_argument("--signer-key-sha256", required=True)
    return root


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        result = prepare(args) if args.command == "prepare" else verify(args)
    except (OSError, ValueError, OverflowError, RecursionError, subprocess.TimeoutExpired):
        print("Submission refusal attestation refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(audit.canonical(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
