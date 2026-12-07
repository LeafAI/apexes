#!/usr/bin/env python3
"""Prepare and verify detached signatures over exact restricted OMS exports.

This is independent retention evidence, not a replay of the database, a
statement of exchange completeness, or a regulatory certification.
"""
import argparse
from contextlib import ExitStack
import datetime as dt
import hashlib
from pathlib import Path
import re
import subprocess
import sys

import canary_audit as audit

MAX_REPORT = 64 * 1024 * 1024
MAX_SELECTION = 4096
DOMAIN = b"APEXES-RESTRICTED-EXECUTION-EXPORT-SIGNATURE-V1\n"
FULL_SCOPE = "all_oms_execution_and_refusal_evidence_in_connected_schema"
WINDOW_SCOPE = "recorded_oms_activity_in_connected_schema_window"
FULL_FIELDS = frozenset("""
schema_version scope database schema order_count fill_count working_orders
reservation_breach_orders reservation_breaches pre_trade_risk_refusal_count
pre_trade_risk_refusals unresolved_submissions unpriced_fee_count
order_status_counts submission_state_counts filled_quantity_by_symbol_side
fees_by_asset reconciled exceptions journal_sha256
""".split())
WINDOW_FIELDS = frozenset("""
schema_version scope database schema window snapshot_journal_sha256
snapshot_reconciled snapshot_order_count snapshot_fill_count snapshot_refusal_count
snapshot_exceptions snapshot_reservation_breaches created_order_ids fill_ids
filled_order_ids risk_refusals risk_refusal_counts_by_code amounts
""".split())


def require(condition, reason):
    audit.require(condition, reason)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def exact_fields(obj, keys):
    require(type(obj) is dict and set(obj) == set(keys), "unsupported report fields")


def label(value):
    require(type(value) is str and 0 < len(value) <= 256
            and not any(ord(c) < 32 or 127 <= ord(c) < 160 or 0xD800 <= ord(c) <= 0xDFFF
                        for c in value), "invalid database or schema identity")
    return value


def count(value):
    require(type(value) is int and 0 <= value <= 2**64 - 1, "invalid report count")
    return value


def timestamp(value):
    # Compare at nanosecond precision rather than truncating through datetime.
    require(type(value) is str, "invalid timestamp")
    match = re.fullmatch(
        r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})(?:[.]([0-9]{1,9}))?(Z|[+-][0-9]{2}:[0-9]{2})",
        value)
    require(match is not None, "invalid RFC3339 timestamp")
    main, fraction, offset = match.groups()
    parsed = dt.datetime.fromisoformat(main + ("+00:00" if offset == "Z" else offset))
    # Reject offsets which datetime normalizes (e.g. +00:99).
    if offset != "Z":
        require(int(offset[1:3]) < 24 and int(offset[4:]) < 60, "invalid UTC offset")
    delta = parsed.astimezone(dt.timezone.utc) - dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
    return (delta.days * 86400 + delta.seconds, int((fraction or "").ljust(9, "0")))


def interval(value):
    exact_fields(value, ("start_inclusive", "end_exclusive"))
    start, end = timestamp(value["start_inclusive"]), timestamp(value["end_exclusive"])
    require(start < end, "invalid report window")
    return start, end


def selected(selection_bytes):
    selection = audit.parse(selection_bytes, MAX_SELECTION)
    require(type(selection) is dict
            and {"schema_version", "database_identity_sha256"} <= set(selection)
            and set(selection) <= {"schema_version", "database_identity_sha256",
                                   "window", "expected_journal_sha256"}, "unsupported selection")
    require(type(selection["schema_version"]) is int and selection["schema_version"] == 1,
            "unsupported selection version")
    audit.sha(selection["database_identity_sha256"])
    if selection.get("expected_journal_sha256") is not None:
        audit.sha(selection["expected_journal_sha256"])
    if selection.get("window") is not None:
        interval(selection["window"])
    return selection


def rows(value):
    require(type(value) is list, "invalid report rows")
    return value


def status(reconciled, exceptions):
    require(type(reconciled) is bool, "invalid reconciliation status")
    require(reconciled == (len(rows(exceptions)) == 0), "inconsistent reconciliation status")
    return 0 if reconciled else 2


def validate_export(selection_bytes, report_bytes):
    selection = selected(selection_bytes)
    export = audit.parse(report_bytes, MAX_REPORT)
    exact_fields(export, ("schema_version", "database_identity_sha256", "report"))
    require(type(export["schema_version"]) is int and export["schema_version"] == 1,
            "unsupported export version")
    identity = audit.sha(export["database_identity_sha256"])
    require(identity == selection["database_identity_sha256"], "database selection mismatch")
    tagged = export["report"]
    exact_fields(tagged, ("kind", "value"))
    kind, report = tagged["kind"], tagged["value"]
    require(kind in ("complete", "window"), "unsupported report kind")
    exact_fields(report, FULL_FIELDS if kind == "complete" else WINDOW_FIELDS)
    require(type(report["schema_version"]) is int, "invalid producer version")
    database, schema = label(report["database"]), label(report["schema"])
    window = None
    if kind == "complete":
        require(report["schema_version"] == 3 and report["scope"] == FULL_SCOPE,
                "unsupported complete report producer")
        require(selection.get("window") is None, "complete report differs from window selection")
        entries = rows(report["filled_quantity_by_symbol_side"])
        seen = set()
        for entry in entries:
            exact_fields(entry, ("symbol", "side", "quantity"))
            key = (label(entry["symbol"]), label(entry["side"]))
            require(key not in seen and type(entry["quantity"]) is str,
                    "invalid quantity entry")
            seen.add(key)
        journal = audit.sha(report["journal_sha256"])
        exit_code = status(report["reconciled"], report["exceptions"])
        orders, fills, refusals = (count(report[k]) for k in
                                  ("order_count", "fill_count", "pre_trade_risk_refusal_count"))
        require(count(report["working_orders"]) <= orders
                and count(report["unresolved_submissions"]) <= orders
                and count(report["unpriced_fee_count"]) <= fills
                and count(report["reservation_breach_orders"]) == len(rows(report["reservation_breaches"]))
                and len(report["reservation_breaches"]) <= orders
                and refusals == len(rows(report["pre_trade_risk_refusals"])), "inconsistent full report counts")
    else:
        require(report["schema_version"] == 1 and report["scope"] == WINDOW_SCOPE,
                "unsupported window report producer")
        require(selection.get("window") is not None, "window report differs from complete selection")
        window = report["window"]
        require(interval(window) == interval(selection["window"]), "window selection mismatch")
        journal = audit.sha(report["snapshot_journal_sha256"])
        exit_code = status(report["snapshot_reconciled"], report["snapshot_exceptions"])
        orders, fills, refusals = (count(report[k]) for k in
                                  ("snapshot_order_count", "snapshot_fill_count", "snapshot_refusal_count"))
        require(len(rows(report["created_order_ids"])) <= orders
                and len(rows(report["filled_order_ids"])) <= fills
                and len(rows(report["fill_ids"])) <= fills
                and len(rows(report["risk_refusals"])) <= refusals
                and len(rows(report["snapshot_reservation_breaches"])) <= orders,
                "inconsistent window report counts")
    require(selection.get("expected_journal_sha256") in (None, journal), "journal selection mismatch")
    return {
        "schema_version": 1,
        "kind": "restricted_execution_export_attestation",
        "selection_sha256": sha(selection_bytes),
        "report_sha256": sha(report_bytes),
        "report_bytes": len(report_bytes),
        "database_identity_sha256": identity,
        "database": database,
        "schema": schema,
        "journal_sha256": journal,
        "report_kind": kind,
        "producer_schema_version": report["schema_version"],
        "window": window,
        "reported_exit_code": exit_code,
        "snapshot_order_count": orders,
        "snapshot_fill_count": fills,
        "snapshot_refusal_count": refusals,
        "database_replayed": False,
        "exchange_reconciliation_verified": False,
        "regulatory_certification": False,
    }


def message(statement):
    return DOMAIN + audit.canonical(statement)


def read_selected(stack, args):
    selection_bytes, _ = stack.enter_context(
        audit.pinned_regular(args.selection, MAX_SELECTION, args.selection_sha256))
    report_bytes, _ = stack.enter_context(
        audit.pinned_regular(args.report, MAX_REPORT, args.report_sha256))
    return validate_export(selection_bytes, report_bytes)


def prepare(args):
    with ExitStack() as stack:
        statement = read_selected(stack, args)
        signed_message = message(statement)
    # Never publish an output until pinned input checks have completed.
    audit.write_exclusive(args.output, signed_message)
    return {"statement": statement, "message_sha256": sha(signed_message),
            "signature_verified": False}


def verify(args):
    with ExitStack() as stack:
        statement = read_selected(stack, args)
        public_key, _ = stack.enter_context(audit.pinned_regular(args.public_key, audit.MAX_PUBLIC_KEY))
        signature, _ = stack.enter_context(audit.pinned_regular(args.signature, audit.SIGNATURE_BYTES))
        signed_message = message(statement)
        verified = audit.verify_signature(signed_message, public_key, signature, args.signer_key_sha256)
    receipt = {
        "schema_version": 1,
        "kind": "restricted_execution_export_signature_verification",
        "statement": statement,
        "message_sha256": sha(signed_message),
        "signer_key_sha256": verified["reviewer_key_sha256"],
        "signature_sha256": verified["reviewer_signature_sha256"],
        "signature_verified": True,
    }
    if args.output is not None:
        audit.write_exclusive(args.output, audit.canonical(receipt))
    return receipt


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    sub = root.add_subparsers(dest="command", required=True)
    for name in ("prepare", "verify"):
        command = sub.add_parser(name)
        for key in ("selection", "report"):
            command.add_argument("--" + key, required=True, type=Path)
            command.add_argument("--" + key + "-sha256", required=True)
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
        # Input paths, SQL identities and sensitive report contents do not
        # belong in an error message or a partial verification receipt.
        print("execution export attestation refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(audit.canonical(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
