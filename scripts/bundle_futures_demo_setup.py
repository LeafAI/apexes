#!/usr/bin/env python3
"""Retain and independently recheck selected non-execution Futures demo evidence.

A bundle preserves exact bytes and external process status, including failed or
missing receipts. It is not evidence of independently verified database or
venue state and never grants ownership, recovery, execution or restart authority.
"""
import argparse
import os
import sys

import bundle_futures_demo_evidence as storage
import review_futures_demo_operator as r
import review_futures_demo_setup as setup

VERSION = "apexes-futures-demo-setup-evidence-v1"
PLAN = "plan.stdout"
RECEIPT = "receipt.stdout"
MANIFEST = "manifest.json"
FIELDS = {"bundle_version", "review"}


def manifest_for(args, plan_bytes, receipt_bytes):
    return {"bundle_version": VERSION,
            "review": setup.summarize(args, plan_bytes, receipt_bytes)}


def result(manifest, digest):
    # Report the complete reconstructed selection, not a boolean that could
    # be mistaken for a successful setup or a live state attestation.
    return {"bundle_version": VERSION, "manifest_sha256": digest,
            **manifest["review"]}


def expected_members(args):
    r.boolean(args.receipt_missing, "receipt missing selection")
    r.require((args.receipt_sha256 is None) == args.receipt_missing,
              "explicit receipt digest")
    if not args.receipt_missing:
        r.digest(args.receipt_sha256, "selected receipt digest")
    return {PLAN, MANIFEST} | (set() if args.receipt_missing else {RECEIPT})


def capture(args):
    expected = expected_members(args)
    r.require((args.receipt is None) == args.receipt_missing, "explicit receipt path")
    plan_bytes = r.read_pinned_bytes(args.plan, args.plan_sha256)
    receipt_bytes = (None if args.receipt_missing else
                     r.read_pinned_bytes(args.receipt, args.receipt_sha256, allow_empty=True))
    manifest = manifest_for(args, plan_bytes, receipt_bytes)
    canonical = storage.encoded(manifest)
    r.require(len(canonical) <= r.MAX_BYTES, "manifest size")
    # No writes or directory creation before the independent selection is
    # validated. Never adopt, clean up, or overwrite an existing destination.
    os.mkdir(args.output, 0o700)
    directory = storage.open_private_directory(args.output)
    try:
        storage.write_member(directory, PLAN, plan_bytes)
        if not args.receipt_missing:
            storage.write_member(directory, RECEIPT, receipt_bytes)
        r.require(set(os.listdir(directory)) == expected - {MANIFEST},
                  "unexpected bundle member before manifest")
        # The manifest is the completion marker, written only after both
        # required artifacts are flushed. Interrupted capture remains an
        # incomplete bundle that verification refuses.
        storage.write_member(directory, MANIFEST, canonical)
        os.fsync(directory)
        r.require(set(os.listdir(directory)) == expected, "bundle membership changed")
    finally:
        os.close(directory)
    return result(manifest, r.sha(canonical))


def verify(args):
    expected = expected_members(args)
    directory = storage.open_private_directory(args.bundle)
    try:
        # Membership and all byte pins are independently selected, never
        # adopted from the manifest. Check before and after reading.
        r.require(set(os.listdir(directory)) == expected, "unexpected or absent bundle member")
        raw_manifest = storage.verify_member(directory, MANIFEST, args.manifest_sha256)
        supplied = r.decode_artifact(raw_manifest)
        r.keys(supplied, FIELDS, "manifest fields")
        r.require(supplied["bundle_version"] == VERSION, "bundle version")
        plan_bytes = storage.verify_member(directory, PLAN, args.plan_sha256)
        receipt_bytes = (None if args.receipt_missing else
                         storage.verify_member(directory, RECEIPT, args.receipt_sha256,
                                               allow_empty=True))
        reconstructed = manifest_for(args, plan_bytes, receipt_bytes)
        canonical = storage.encoded(reconstructed)
        r.require(storage.encoded(supplied) == canonical, "manifest review mismatch")
        r.require(raw_manifest == canonical, "noncanonical manifest")
        r.require(set(os.listdir(directory)) == expected, "bundle membership changed")
        return result(reconstructed, args.manifest_sha256)
    finally:
        os.close(directory)


def selection_arguments(parser):
    parser.add_argument("--action", required=True, choices=sorted(setup.ACTIONS))
    parser.add_argument("--plan-sha256", required=True)
    parser.add_argument("--product", required=True)
    parser.add_argument("--owner-sha256", required=True)
    parser.add_argument("--runtime-database-sha256", required=True)
    parser.add_argument("--migration-database-sha256")
    receipt = parser.add_mutually_exclusive_group(required=True)
    receipt.add_argument("--receipt-sha256")
    receipt.add_argument("--receipt-missing", action="store_true")
    parser.add_argument("--observed-exit-code", type=int, required=True)
    parser.add_argument("--duration-seconds", type=int)
    parser.add_argument("--drain-seconds", type=int)
    parser.add_argument("--max-orders", type=int)
    parser.add_argument("--max-market-events", type=int)
    parser.add_argument("--market-source", choices=["direct", "loopback-relay"])
    parser.add_argument("--drain-policy", choices=["observe-only", "cancel-owned-order"])
    parser.add_argument("--relay-port", type=int)


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    operations = root.add_subparsers(dest="operation", required=True)
    collect = operations.add_parser("capture", help="retain selected exact bytes")
    collect.add_argument("--plan", required=True)
    collect.add_argument("--receipt")
    collect.add_argument("--output", required=True)
    selection_arguments(collect)
    check = operations.add_parser("verify", help="reconstruct independently pinned evidence")
    check.add_argument("--bundle", required=True)
    check.add_argument("--manifest-sha256", required=True)
    selection_arguments(check)
    return root


def main():
    args = parser().parse_args()
    try:
        receipt = capture(args) if args.operation == "capture" else verify(args)
    except r.Refusal as error:
        print("Futures demo setup evidence refused: " + str(error), file=sys.stderr)
        return 1
    except (OSError, ValueError, OverflowError, RecursionError):
        # No raw file path, JSON document, database or credential information.
        print("Futures demo setup evidence refused: storage or encoding failure", file=sys.stderr)
        return 1
    print(storage.encoded(receipt).decode(), end="")
    # Success means the bundle was retained or verified, not that the
    # observed setup succeeded. Consult local_evidence_status and outcome.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
