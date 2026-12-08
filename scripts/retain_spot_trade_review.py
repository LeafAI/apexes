#!/usr/bin/env python3
"""Retain exact signed Spot trade review preimages in an immutable S3 version.

A receiver needs independent evidence pins and a version selection, not the
original database or capture files. Never claims independent venue custody,
production qualification or trading authority.
"""
import argparse
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
import subprocess
import sys

import attest_execution_export as execution
import attest_spot_trade_review as review
import canary_audit as audit
import canary_audit_s3 as s3
import retain_submission_refusals as retention
import review_spot_trade_aggregates as aggregate
import review_spot_trade_identities as identity

require = audit.require
KIND = "signed_spot_trade_review_archive"
MAX_ARCHIVE = s3.MAX_ARCHIVE_BYTES
# Leave room for base64 expansion, JSON names and per-part padding. This
# intentionally limits combined preimages more than their individual limits.
MAX_PREIMAGES = 70 * 1024 * 1024
PARTS = {
    "selection": execution.MAX_SELECTION,
    "report": execution.MAX_REPORT,
    "trade_evidence": identity.MAX_EVIDENCE,
    "manifest": aggregate.MAX_MANIFEST_BYTES,
    "review": review.MAX_RECEIPT,
    "public_key": audit.MAX_PUBLIC_KEY,
    "signature": audit.SIGNATURE_BYTES,
}
PINNED = ("selection", "report", "trade_evidence", "manifest", "review")


def pins(args):
    for name in PINNED:
        audit.sha(getattr(args, name + "_sha256"))
    audit.sha(args.signer_key_sha256)


class Budget:
    def __init__(self):
        self.size = 0

    def admit(self, raw):
        self.size += len(raw)
        require(self.size <= MAX_PREIMAGES, "combined archive preimages exceed bound")
        return raw


def selected_parts(parts, args):
    pins(args)
    require(set(parts) == set(PARTS), "invalid preimage fields")
    for name, maximum in PARTS.items():
        raw = parts[name]
        require(type(raw) is bytes and 0 < len(raw) <= maximum, "invalid preimage size")
        if name in PINNED:
            require(execution.sha(raw) == getattr(args, name + "_sha256"),
                    "selected preimage differs")


def verify_parts(parts, captures, args):
    """Replay the complete signed comparison from exact bytes, not summaries."""
    selected_parts(parts, args)
    require(type(captures) is dict and 1 <= len(captures) <= aggregate.MAX_CAPTURES,
            "invalid archive capture count")
    budget = Budget()
    for raw in parts.values():
        budget.admit(raw)
    for name, raw in captures.items():
        aggregate.capture_filename(name)
        require(type(raw) is bytes and 0 < len(raw) <= aggregate.MAX_PAGE_BYTES,
                "invalid archive capture size")
        budget.admit(raw)
    consumed = set()

    def load(key, pin):
        require(key in captures and key not in consumed, "missing or repeated selected capture")
        raw = captures[key]
        require(execution.sha(raw) == pin, "selected capture digest differs")
        consumed.add(key)
        return raw

    statement = review.statement(*(parts[name] for name in PINNED), load)
    require(consumed == set(captures), "unselected capture present in archive")
    signature = audit.verify_signature(
        review.message(statement), parts["public_key"], parts["signature"],
        args.signer_key_sha256)
    return statement, signature


def build_archive(args):
    pins(args)
    budget = Budget()
    captures = {}
    with ExitStack() as stack:
        def read(path, maximum, pin=None):
            raw, _ = stack.enter_context(audit.pinned_regular(path, maximum, pin))
            return budget.admit(raw)

        parts = {name: read(getattr(args, name), maximum,
                            getattr(args, name + "_sha256") if name in PINNED else None)
                 for name, maximum in PARTS.items()}
        # Validate the window and manifest before opening any capture path.
        selected = aggregate.manifest(
            parts["manifest"], execution.validate_export(parts["selection"], parts["report"]))
        for capture in aggregate.ordered_captures(selected):
            key = aggregate.capture_key(selected, capture)
            require(key not in captures, "duplicate selected capture")
            captures[key] = read(args.capture_dir / aggregate.capture_filename(key),
                                 aggregate.MAX_PAGE_BYTES, capture["response_sha256"])
        verify_parts(parts, captures, args)
    raw = audit.canonical({
        "schema_version": 1, "kind": KIND,
        "preimages": {name: retention.encoded(data) for name, data in parts.items()},
        "captures": {key: retention.encoded(data) for key, data in captures.items()},
    })
    require(len(raw) <= MAX_ARCHIVE, "archive exceeds size bound")
    return raw


def verify_archive(raw, args):
    require(execution.sha(raw) == audit.sha(args.archive_sha256), "archive digest differs")
    value = audit.parse(raw, MAX_ARCHIVE)
    execution.exact_fields(value, ("schema_version", "kind", "preimages", "captures"))
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == KIND and raw == audit.canonical(value),
            "unsupported or noncanonical archive")
    execution.exact_fields(value["preimages"], tuple(PARTS))
    captures = value["captures"]
    require(type(captures) is dict and 1 <= len(captures) <= aggregate.MAX_CAPTURES,
            "invalid archive capture count")
    # Bound decoded bytes incrementally rather than first materializing
    # arbitrary numbers of individually valid large components.
    budget = Budget()

    def decode(data, maximum):
        return budget.admit(retention.decoded(data, maximum))

    parts = {name: decode(value["preimages"][name], maximum)
             for name, maximum in PARTS.items()}
    pages = {}
    for key, data in captures.items():
        aggregate.capture_filename(key)
        pages[key] = decode(data, aggregate.MAX_PAGE_BYTES)
    return verify_parts(parts, pages, args)


def object_key(args, digest):
    return f"apexes-spot-trade-reviews/{args.namespace}/{audit.sha(digest)}.json"


def receipt(args, key, digest, version, retained, observed, statement, signature, uploaded):
    require(observed.tzinfo is not None and observed < retained,
            "retention expired during review")
    # Embed the reconstructed signed statement, not any external verification
    # receipt. The selected match and exception counts remain visible.
    return {
        "schema_version": 1, "kind": "spot_trade_review_object_retention_receipt",
        "endpoint": args.endpoint, "region": args.region, "bucket": args.bucket,
        "object_key": key, "version_id": version, "archive_sha256": digest,
        "signer_key_sha256": signature["reviewer_key_sha256"],
        "signature_sha256": signature["reviewer_signature_sha256"],
        "statement": statement,
        "object_lock_mode": "COMPLIANCE",
        "retain_until": retained.isoformat(), "verified_at": observed.isoformat(),
        "uploaded": uploaded, "exact_version_readback_verified": True,
        "signature_verified": True, "provider_retention_reported": True,
        "independent_custody_attested": False, "cross_account_replication_attested": False,
        "database_replayed": False, "venue_source_authenticity_verified": False,
        "venue_coverage_verified": False, "external_exchange_reconciled": False,
        "regulatory_certification": False, "production_qualified": False,
        "trading_authorized": False,
    }


def archive(args, *, now=None, client_factory=s3.S3Client):
    bucket = retention.selected_destination(args)
    minimum = retention.deadline(args, now or datetime.now(timezone.utc))
    raw = build_archive(args)
    digest = execution.sha(raw)
    key = object_key(args, digest)
    selected = argparse.Namespace(**vars(args))
    selected.archive_sha256 = digest
    # Run the receiver's parser before sending anything to the destination.
    statement, signature = verify_archive(raw, selected)
    remote = retention.client(args, client_factory)
    remote.require_object_lock(bucket)
    version, created = remote.put_locked(
        bucket, key, raw, minimum.strftime("%Y-%m-%dT%H:%M:%S.000Z"), digest)
    if created:
        downloaded, retained = remote.read_locked_version(bucket, key, version, digest, minimum)
        require(downloaded == raw, "archive readback differs")
    else:
        version, retained = remote.verify_locked(bucket, key, raw, digest, minimum)
    result = receipt(args, key, digest, version, retained, remote.clock(),
                     statement, signature, created)
    audit.write_exclusive(args.receipt, audit.canonical(result))
    return result


def retrieve(args, *, now=None, client_factory=s3.S3Client):
    bucket = retention.selected_destination(args)
    minimum = retention.deadline(args, now or datetime.now(timezone.utc))
    pins(args)
    digest = audit.sha(args.archive_sha256)
    key = object_key(args, digest)
    remote = retention.client(args, client_factory)
    remote.require_object_lock(bucket)
    raw, retained = remote.read_locked_version(bucket, key, args.version_id, digest, minimum)
    statement, signature = verify_archive(raw, args)
    result = receipt(args, key, digest, args.version_id, retained, remote.clock(),
                     statement, signature, False)
    audit.write_exclusive(args.receipt, audit.canonical(result))
    return result


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("endpoint", "region", "bucket", "namespace", "retain-until",
                 *(name.replace("_", "-") + "-sha256" for name in PINNED),
                 "signer-key-sha256"):
        p.add_argument("--" + name, required=True)
    for name in ("credentials-file", "receipt"):
        p.add_argument("--" + name, required=True, type=Path)
    p.add_argument("--ca-file", type=Path)
    p.add_argument("--ca-sha256")
    sub = p.add_subparsers(dest="action", required=True)
    a = sub.add_parser("archive")
    for name in (*PARTS, "capture_dir"):
        a.add_argument("--" + name.replace("_", "-"), required=True, type=Path)
    r = sub.add_parser("retrieve")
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
        print("Spot trade review retention evidence refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
