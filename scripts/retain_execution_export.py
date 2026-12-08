#!/usr/bin/env python3
"""Retain and retrieve exact signed restricted OMS execution exports.

Only an explicitly selected S3-compatible bucket and namespace are used.
No database connection, private signing key or trading authority is needed.
"""
import argparse
import base64
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
import subprocess
import sys

import attest_execution_export as report
import canary_audit as audit
import canary_audit_s3 as s3

require = audit.require
MAX_ARCHIVE = s3.MAX_ARCHIVE_BYTES
KIND = "signed_execution_export_archive"


def encoded(data):
    return base64.b64encode(data).decode("ascii")


def decoded(value, maximum):
    require(type(value) is str and len(value) <= ((maximum + 2) // 3) * 4,
            "invalid archive field size")
    raw = base64.b64decode(value, validate=True)
    require(0 < len(raw) <= maximum and encoded(raw) == value, "noncanonical archive field")
    return raw


def pins(args):
    for name in ("selection_sha256", "report_sha256", "signer_key_sha256"):
        audit.sha(getattr(args, name))


def verify_parts(selection, report_raw, public, signature, args):
    pins(args)
    require(report.sha(selection) == args.selection_sha256
            and report.sha(report_raw) == args.report_sha256, "selected evidence differs")
    selected = report.selected(selection)
    require(selected.get("expected_journal_sha256") is not None,
            "retention requires independently selected journal digest")
    statement = report.validate_export(selection, report_raw)
    signature_result = audit.verify_signature(
        report.message(statement), public, signature, args.signer_key_sha256)
    return statement, signature_result


def build_archive(args):
    pins(args)
    # All bytes are copied from independently selected files before network
    # activity. The existing bounded file checks detect mutation during read.
    with ExitStack() as stack:
        def load(name, maximum, pin=None):
            raw, _ = stack.enter_context(audit.pinned_regular(getattr(args, name), maximum, pin))
            return raw
        selection = load("selection", report.MAX_SELECTION, args.selection_sha256)
        report_raw = load("report", report.MAX_REPORT, args.report_sha256)
        public = load("public_key", audit.MAX_PUBLIC_KEY)
        signature = load("signature", audit.SIGNATURE_BYTES)
        verify_parts(selection, report_raw, public, signature, args)
    raw = audit.canonical({
        "schema_version": 1, "kind": KIND,
        "selection_base64": encoded(selection), "report_base64": encoded(report_raw),
        "public_key_base64": encoded(public), "signature_base64": encoded(signature),
    })
    require(len(raw) <= MAX_ARCHIVE, "archive exceeds size bound")
    return raw


def verify_archive(raw, args):
    require(report.sha(raw) == audit.sha(args.archive_sha256), "archive digest differs")
    value = audit.parse(raw, MAX_ARCHIVE)
    report.exact_fields(value, ("schema_version", "kind", "selection_base64", "report_base64",
                                "public_key_base64", "signature_base64"))
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == KIND and raw == audit.canonical(value),
            "unsupported or noncanonical archive")
    return verify_parts(decoded(value["selection_base64"], report.MAX_SELECTION),
                        decoded(value["report_base64"], report.MAX_REPORT),
                        decoded(value["public_key_base64"], audit.MAX_PUBLIC_KEY),
                        decoded(value["signature_base64"], audit.SIGNATURE_BYTES), args)


def selected_destination(args):
    s3.validate_endpoint(args.endpoint)
    bucket = s3.validate_bucket(args.bucket)
    require(type(args.namespace) is str and s3.NAMESPACE.fullmatch(args.namespace),
            "invalid archive namespace")
    return bucket


def object_key(args, digest):
    return f"apexes-execution-exports/{args.namespace}/{audit.sha(digest)}.json"


def deadline(args, now):
    require(now.tzinfo is not None and now.utcoffset() is not None, "clock must be timezone aware")
    instant = s3._retention_time(args.retain_until)
    require(instant.microsecond == 0, "retention deadline must use whole seconds")
    require(now < instant <= now + timedelta(days=s3.MAX_RETENTION_DAYS),
            "retention deadline outside future bound")
    return instant


def client(args, factory):
    return factory(args.endpoint, args.region, args.credentials_file,
                   ca_file=args.ca_file, ca_sha256=args.ca_sha256)


def receipt(args, key, digest, version, retained, observed, statement, sig, created):
    require(observed.tzinfo is not None and observed < retained,
            "retention expired during review")
    return {
        "schema_version": 1, "kind": "execution_export_object_retention_receipt",
        "endpoint": args.endpoint, "region": args.region, "bucket": args.bucket,
        "object_key": key, "version_id": version, "archive_sha256": digest,
        "selection_sha256": args.selection_sha256, "report_sha256": args.report_sha256,
        "signer_key_sha256": sig["reviewer_key_sha256"],
        "signature_sha256": sig["reviewer_signature_sha256"],
        "journal_sha256": statement["journal_sha256"],
        "reported_exit_code": statement["reported_exit_code"],
        "database_identity_sha256": statement["database_identity_sha256"],
        "report_kind": statement["report_kind"],
        "producer_schema_version": statement["producer_schema_version"],
        "window": statement["window"],
        "snapshot_order_count": statement["snapshot_order_count"],
        "snapshot_fill_count": statement["snapshot_fill_count"],
        "snapshot_refusal_count": statement["snapshot_refusal_count"],
        "signed_message_sha256": report.sha(report.message(statement)),
        "deployment_authorized": False,
        "object_lock_mode": "COMPLIANCE",
        "retain_until": retained.isoformat(),
        "verified_at": observed.isoformat(),
        "uploaded": created, "exact_version_readback_verified": True,
        "signature_verified": True, "provider_retention_reported": True,
        "independent_custody_attested": False, "cross_account_replication_attested": False,
        "database_replayed": False, "exchange_reconciliation_verified": False,
        "regulatory_certification": False, "production_qualified": False,
        "trading_authorized": False,
    }


def archive(args, *, now=None, client_factory=s3.S3Client):
    bucket = selected_destination(args)
    minimum = deadline(args, now or datetime.now(timezone.utc))
    raw = build_archive(args)
    digest = report.sha(raw)
    key = object_key(args, digest)
    # Validate a second time through the receiver's exact parser before
    # any network write. Do not accept a caller-supplied review receipt.
    selected = argparse.Namespace(**vars(args))
    selected.archive_sha256 = digest
    statement, sig = verify_archive(raw, selected)
    remote = client(args, client_factory)
    remote.require_object_lock(bucket)
    version, created = remote.put_locked(
        bucket, key, raw, minimum.strftime("%Y-%m-%dT%H:%M:%S.000Z"), digest)
    if created:
        downloaded, retained = remote.read_locked_version(bucket, key, version, digest, minimum)
        require(downloaded == raw, "archive readback differs")
    else:
        # Conditional collision: identical current bytes and sufficient
        # retention only; never extend, overwrite or delete an existing object.
        version, retained = remote.verify_locked(bucket, key, raw, digest, minimum)
    result = receipt(args, key, digest, version, retained, remote.clock(),
                     statement, sig, created)
    audit.write_exclusive(args.receipt, audit.canonical(result))
    return result


def retrieve(args, *, now=None, client_factory=s3.S3Client):
    bucket = selected_destination(args)
    minimum = deadline(args, now or datetime.now(timezone.utc))
    pins(args)
    digest = audit.sha(args.archive_sha256)
    key = object_key(args, digest)
    # Exact selected version, never a HEAD lookup of whichever object is
    # currently latest. No source DB or original local files required.
    remote = client(args, client_factory)
    remote.require_object_lock(bucket)
    raw, retained = remote.read_locked_version(bucket, key, args.version_id, digest, minimum)
    statement, sig = verify_archive(raw, args)
    result = receipt(args, key, digest, args.version_id, retained, remote.clock(),
                     statement, sig, False)
    audit.write_exclusive(args.receipt, audit.canonical(result))
    return result


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    for name in ("endpoint", "region", "bucket", "namespace", "retain-until",
                 "selection-sha256", "report-sha256", "signer-key-sha256"):
        p.add_argument("--" + name, required=True)
    for name in ("credentials-file", "receipt"):
        p.add_argument("--" + name, required=True, type=Path)
    p.add_argument("--ca-file", type=Path)
    p.add_argument("--ca-sha256")
    sub = p.add_subparsers(dest="action", required=True)
    a = sub.add_parser("archive", allow_abbrev=False)
    for name in ("selection", "report", "public-key", "signature"):
        a.add_argument("--" + name, required=True, type=Path)
    r = sub.add_parser("retrieve", allow_abbrev=False)
    r.add_argument("--archive-sha256", required=True)
    r.add_argument("--version-id", required=True)
    return p


def main():
    args = parser().parse_args()
    try:
        if args.action == "archive":
            archive(args)
        else:
            retrieve(args)
        return 0
    except (ValueError, KeyError, TypeError, OSError, RuntimeError, OverflowError,
            subprocess.SubprocessError, RecursionError):
        print("Execution export retention evidence refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
