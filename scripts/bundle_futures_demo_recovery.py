#!/usr/bin/env python3
"""Retain exact original recovery inputs, including failed/missing receipts.

Capture and verify are offline. A complete bundle is not recovery authority,
nor proof of venue provenance. Never adopt digests or status from a manifest.
"""
import argparse
import os
import sys

import bundle_futures_demo_evidence as storage
import review_futures_demo_operator as r
import review_futures_demo_recovery as review

VERSION = "apexes-futures-demo-recovery-evidence-v1"
PLAN = "plan.stdout"
INSPECTION = "inspection.stdout"
AUDIT = "audit.stdout"
MANIFEST = "manifest.json"
RECEIPTS = {"inspection": INSPECTION, "audit": AUDIT}
FIELDS = {
    "bundle_version", "selection", "local_review", "local_evidence_status",
    "original_owner_inspection_required", "authenticated_demo_qualification_claimed",
    "ownership_release_authorized", "strategy_execution_enabled", "resume_authorized",
    "automatic_restart_allowed", "uncommitted_suffix_written", "owner_marker_changed",
    "exchange_provenance_verified",
}


def select_receipt(args, name):
    missing = r.boolean(getattr(args, name + "_missing"), name + " missing")
    digest = getattr(args, name + "_sha256")
    status = r.integer(getattr(args, name + "_exit_code"), 0, 255, name + " exit code")
    r.require((digest is None) == missing, name + " digest selection")
    if not missing:
        r.digest(digest, name + " digest")
    return missing, digest, status


def expected_members(args):
    return {PLAN, MANIFEST} | {
        file for name, file in RECEIPTS.items() if not select_receipt(args, name)[0]
    }


def summarize(args, plan_bytes, inspection_bytes, audit_bytes):
    # A malformed original plan or owner selection is never admitted, even
    # when the operator emitted only a failed or missing receipt.
    review.selected_plan(args, plan_bytes)
    selection = {
        "product": args.product, "plan_sha256": args.plan_sha256,
        "owner_sha256": args.owner_sha256,
        "runtime_database_sha256": args.runtime_database_sha256,
        "epoch": args.epoch, "session_id": args.session_id,
    }
    receipts = {"inspection": inspection_bytes, "audit": audit_bytes}
    missing_any, failed_any = False, False
    for name, content in receipts.items():
        missing, digest, status = select_receipt(args, name)
        r.require((content is None) == missing, name + " bytes selection")
        if not missing:
            r.require(len(content) <= r.MAX_BYTES and r.sha(content) == digest,
                      name + " selected bytes")
        selection[name] = {
            "missing": missing, "sha256": digest,
            "bytes": None if missing else len(content), "observed_exit_code": status,
        }
        missing_any |= missing
        failed_any |= status != 0
    consistency = None
    if missing_any:
        evidence_status = "receipt_missing"
    elif failed_any:
        evidence_status = "process_failed"
    else:
        try:
            consistency = review.review(args, plan_bytes, inspection_bytes, audit_bytes)
        except r.Refusal:
            evidence_status = "receipt_unusable"
        else:
            evidence_status = "local_consistent"
    return {
        "bundle_version": VERSION, "selection": selection,
        "local_review": consistency, "local_evidence_status": evidence_status,
        # Even a positive local review must not implicitly admit another run.
        "original_owner_inspection_required": True,
        "authenticated_demo_qualification_claimed": False,
        "ownership_release_authorized": False, "strategy_execution_enabled": False,
        "resume_authorized": False, "automatic_restart_allowed": False,
        "uncommitted_suffix_written": False, "owner_marker_changed": False,
        "exchange_provenance_verified": False,
    }


def result(manifest, pin):
    # Never emit raw order/fill or account data; selection and summary only.
    return {**manifest, "manifest_sha256": pin}


def capture(args):
    expected = expected_members(args)
    plan = r.read_pinned_bytes(args.plan, args.plan_sha256, private=True)
    receipts = {}
    for name, _ in RECEIPTS.items():
        missing, digest, _ = select_receipt(args, name)
        path = getattr(args, name)
        r.require((path is None) == missing, name + " path selection")
        receipts[name] = (None if missing else r.read_pinned_bytes(
            path, digest, allow_empty=True, private=True))
    manifest = summarize(args, plan, receipts["inspection"], receipts["audit"])
    canonical = storage.encoded(manifest)
    r.require(len(canonical) <= r.MAX_BYTES, "manifest size")
    # New private directory only, no overwrites or adoption of an incomplete
    # capture. The canonical manifest is written last as completion marker.
    os.mkdir(args.output, 0o700)
    directory = storage.open_private_directory(args.output)
    try:
        storage.write_member(directory, PLAN, plan)
        for name, file in RECEIPTS.items():
            if receipts[name] is not None:
                storage.write_member(directory, file, receipts[name])
        r.require(set(os.listdir(directory)) == expected - {MANIFEST},
                  "unexpected bundle member before manifest")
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
        r.require(set(os.listdir(directory)) == expected, "unexpected or absent bundle member")
        manifest_bytes = storage.verify_member(directory, MANIFEST, args.manifest_sha256)
        manifest = r.decode_artifact(manifest_bytes)
        r.keys(manifest, FIELDS, "recovery manifest fields")
        r.require(manifest["bundle_version"] == VERSION, "recovery manifest version")
        # All pins, receipt presence and statuses are supplied independently;
        # a self-consistent replacement bundle cannot choose its own run.
        plan = storage.verify_member(directory, PLAN, args.plan_sha256)
        receipts = {}
        for name, file in RECEIPTS.items():
            missing, digest, _ = select_receipt(args, name)
            receipts[name] = (None if missing else storage.verify_member(
                directory, file, digest, allow_empty=True))
        reconstructed = summarize(args, plan, receipts["inspection"], receipts["audit"])
        canonical = storage.encoded(reconstructed)
        r.require(storage.encoded(manifest) == canonical, "manifest review mismatch")
        r.require(manifest_bytes == canonical, "noncanonical recovery manifest")
        r.require(set(os.listdir(directory)) == expected, "bundle membership changed")
        return result(reconstructed, args.manifest_sha256)
    finally:
        os.close(directory)


def selection_arguments(parser):
    for key in ("product", "plan-sha256", "owner-sha256", "runtime-database-sha256",
                "session-id"):
        parser.add_argument("--" + key, required=True)
    parser.add_argument("--epoch", required=True, type=int)
    for name in RECEIPTS:
        selected = parser.add_mutually_exclusive_group(required=True)
        selected.add_argument("--" + name + "-sha256")
        selected.add_argument("--" + name + "-missing", action="store_true")
        parser.add_argument("--" + name + "-exit-code", required=True, type=int)


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    commands = root.add_subparsers(dest="operation", required=True)
    collect = commands.add_parser("capture", help="retain exact selected private receipts")
    collect.add_argument("--plan", required=True)
    collect.add_argument("--inspection")
    collect.add_argument("--audit")
    collect.add_argument("--output", required=True)
    selection_arguments(collect)
    check = commands.add_parser("verify", help="reconstruct independently pinned evidence")
    check.add_argument("--bundle", required=True)
    check.add_argument("--manifest-sha256", required=True)
    selection_arguments(check)
    return root


def main():
    args = parser().parse_args()
    try:
        outcome = capture(args) if args.operation == "capture" else verify(args)
    except r.Refusal as error:
        print("Futures recovery evidence refused: " + str(error), file=sys.stderr)
        return 1
    except (OSError, ValueError, OverflowError, RecursionError):
        print("Futures recovery evidence refused: storage or encoding failure", file=sys.stderr)
        return 1
    print(storage.encoded(outcome).decode(), end="")
    # Success means the evidence was retained or verified, not that the
    # operator succeeded, the owner is releasable, or the exchange is safe.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
