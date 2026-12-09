#!/usr/bin/env python3
"""Offline verification of retained signed partition replay report preimages.

The selected bundle digest binds the retained bytes, not the execution of
a binary, provenance of the database, or identity of the bundle producer.
"""
import argparse
from contextlib import ExitStack
from pathlib import Path
import struct
import subprocess
import sys

import attest_execution_export as attest
import canary_audit as audit
import replay_execution_export as replay
import review_execution_windows as windows

require = audit.require
MAGIC = b"APEXES-EXECUTION-PARTITION-REPLAY-BUNDLE-V1\n"
LENGTH = struct.Struct(">Q")
MAX_RECEIPT = 256 * 1024
MAX_MEMBERS = windows.MAX_WINDOWS + 1
MAX_BUNDLE = (len(MAGIC) + LENGTH.size * (MAX_MEMBERS + 2)
              + MAX_RECEIPT + windows.MAX_TOTAL_REPORT_BYTES)


def encode(receipt, reports):
    """Deterministic bounded framing; no filenames, compression or archive extraction."""
    metadata = audit.canonical(receipt)
    require(0 < len(metadata) <= MAX_RECEIPT, "bundle receipt exceeds bound")
    require(2 <= len(reports) <= MAX_MEMBERS, "bundle member count outside bounds")
    require(all(type(raw) is bytes and 0 < len(raw) <= attest.MAX_REPORT for raw in reports),
            "bundle report outside bounds")
    require(sum(map(len, reports)) <= windows.MAX_TOTAL_REPORT_BYTES,
            "bundle reports exceed total bound")
    return b"".join([MAGIC, LENGTH.pack(len(reports)), LENGTH.pack(len(metadata)), metadata,
                     *(part for raw in reports for part in (LENGTH.pack(len(raw)), raw))])


def decode(data):
    """Reject truncated, concatenated, oversized or noncanonical framing."""
    require(type(data) is bytes and 0 < len(data) <= MAX_BUNDLE and data.startswith(MAGIC),
            "invalid replay bundle header or size")
    cursor = len(MAGIC)

    def number():
        nonlocal cursor
        require(cursor + LENGTH.size <= len(data), "truncated bundle length")
        size, = LENGTH.unpack_from(data, cursor)
        cursor += LENGTH.size
        return size

    def payload(maximum):
        nonlocal cursor
        size = number()
        require(0 < size <= maximum and cursor + size <= len(data),
                "bundle payload outside bounds")
        raw = data[cursor:cursor + size]
        cursor += size
        return raw

    count = number()
    require(2 <= count <= MAX_MEMBERS, "bundle member count outside bounds")
    metadata = payload(MAX_RECEIPT)
    receipt = audit.parse(metadata, MAX_RECEIPT)
    require(type(receipt) is dict and audit.canonical(receipt) == metadata,
            "noncanonical bundle receipt")
    reports = []
    remaining = windows.MAX_TOTAL_REPORT_BYTES
    for _ in range(count):
        raw = payload(min(attest.MAX_REPORT, remaining))
        reports.append(raw)
        remaining -= len(raw)
    require(cursor == len(data), "trailing bundle bytes")
    return receipt, reports


def member(partition, index, selection, retained, statement, raw, code):
    details = replay.verify_replay(selection, retained, raw, code)
    require(code == (0 if partition["snapshot_reconciled"] else 2),
            "partition replay exit status differs")
    return {
        "index": index, "report_kind": statement["report_kind"],
        **partition["exports"][index], "reported_exit_code": code, **details,
    }


def receipt(partition, exporter_pin, results):
    """One exact producer receipt schema, reconstructed independently at review."""
    return {
        **partition,
        "kind": "selected_signed_execution_partition_replay",
        "exporter_sha256": audit.sha(exporter_pin),
        "exports": results,
        "replayed_export_count": len(results),
        "total_replayed_report_bytes": sum(row["replayed_report_bytes"] for row in results),
        "all_exact_report_bytes_matched": all(row["exact_report_bytes_matched"] for row in results),
        "database_replayed": True,
        "selected_exporter_replay_matched": True,
        "single_shared_database_transaction": False,
        "exporter_build_provenance_verified": False,
        "external_custody_verified": False,
    }


def verify(args):
    for field in ("manifest_sha256", "bundle_sha256", "exporter_sha256",
                  "signer_key_sha256", "database_identity_sha256", "journal_sha256"):
        audit.sha(getattr(args, field))
    # Read the independently selected original signed inventory and bundle
    # under overlapping descriptor scopes; no executor or credentials are needed.
    with ExitStack() as stack:
        raw, _ = stack.enter_context(audit.pinned_regular(args.bundle, MAX_BUNDLE, args.bundle_sha256))
        claimed, reports = decode(raw)
        partition, inputs = stack.enter_context(windows.admitted_partition(args))
        for key in ("signer_key_sha256", "database_identity_sha256", "journal_sha256"):
            require(partition[key] == getattr(args, key), "independent partition pin differs")
        require(len(reports) == len(inputs), "bundle inventory differs")
        # No trust in a claimed result or reported code: derive reconciliation
        # status from the independently verified signed report selection.
        code = 0 if partition["snapshot_reconciled"] else 2
        results = [
            member(partition, index, selection, retained, statement, report, code)
            for index, ((selection, retained, statement), report)
            in enumerate(zip(inputs, reports, strict=True))
        ]
        expected = receipt(partition, args.exporter_sha256, results)
        require(audit.canonical(claimed) == audit.canonical(expected),
                "bundle replay receipt differs from recomputed evidence")
        result = {
            **expected,
            "kind": "offline_execution_partition_replay_bundle_review",
            "bundle_sha256": args.bundle_sha256,
            "retained_replay_receipt_sha256": attest.sha(audit.canonical(claimed)),
            "bundle_byte_count": len(raw),
            "retained_replay_report_preimages_verified": True,
            "producer_receipt_reconstructed": True,
            "producer_reported_database_replayed": True,
            # This reviewer did not execute the exporter. The producer's
            # receipt is a retained claim, not independent proof of execution.
            "database_replayed": False,
            "selected_exporter_replay_matched": False,
            "exporter_execution_independently_verified": False,
            "bundle_producer_identity_verified": False,
        }
    audit.write_exclusive(args.output, audit.canonical(result))
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    for name in ("manifest", "bundle"):
        parser.add_argument("--" + name, type=Path, required=True)
        parser.add_argument("--" + name + "-sha256", required=True)
    for name in ("exporter", "signer-key", "database-identity", "journal"):
        parser.add_argument("--" + name + "-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        result = verify(args)
    except (ValueError, TypeError, KeyError, OSError, OverflowError, RecursionError,
            subprocess.SubprocessError):
        print("execution partition replay bundle review refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(audit.canonical(result))
    return 0 if result["snapshot_reconciled"] else 2


if __name__ == "__main__":
    sys.exit(main())
