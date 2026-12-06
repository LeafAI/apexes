#!/usr/bin/env python3
"""Retain or independently recheck local Futures demo process artifacts.

Never executes the operator, queries a venue/database, or authorizes recovery.
Inputs are previously selected plan/report bytes and externally observed status.
"""
import argparse
import json
import os
import stat
import sys

import review_futures_demo_operator as r

VERSION = "apexes-futures-demo-evidence-v1"
PLAN = "plan.json"
REPORT = "report.stdout"
MANIFEST = "manifest.json"
FIELDS = {
    "bundle_version", "plan_sha256", "report_sha256", "report_bytes",
    "owner_sha256", "runtime_database_sha256", "strategy_sha256",
    "observed_exit_code", "market_source", "execution_contract",
    "local_evidence_status", "local_review", "operator_inspection_required",
    "authenticated_demo_qualification_claimed", "ownership_release_authorized",
    "automatic_restart_allowed",
}
CONTRACT_FIELDS = {
    "duration_seconds", "drain_seconds", "max_orders", "max_market_events",
    "drain_policy", "relay_port",
}


def encoded(value):
    return (json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n").encode()


def summarize(args, plan_bytes, report_bytes):
    r.require(r.sha(plan_bytes) == args.plan_sha256, "plan digest mismatch")
    plan = r.decode_artifact(plan_bytes)
    r.validate_plan(plan)
    selected = r.contract(args)
    observed = r.integer(args.observed_exit_code, 0, 255, "observed process status")
    if report_bytes is None:
        r.require(args.report_sha256 is None, "missing report digest")
        evidence_status, review = "report_missing", None
    else:
        r.require(r.sha(report_bytes) == args.report_sha256, "report digest mismatch")
        # Malformed, empty, inconsistent or interrupted outputs remain evidence
        # of the observed process, never evidence of a clean or released owner.
        try:
            review = r.review_values(args, plan, r.decode_artifact(report_bytes))
        except r.Refusal:
            review = None
        evidence_status = "local_consistent" if review is not None else "report_unusable"
    return {
        "bundle_version": VERSION,
        "plan_sha256": args.plan_sha256,
        "report_sha256": args.report_sha256,
        "report_bytes": None if report_bytes is None else len(report_bytes),
        "owner_sha256": plan["owner_sha256"],
        "runtime_database_sha256": plan["runtime_database_sha256"],
        "strategy_sha256": plan["strategy_sha256"],
        "observed_exit_code": observed,
        "market_source": args.market_source,
        "execution_contract": selected,
        "local_evidence_status": evidence_status,
        "local_review": review,
        "operator_inspection_required": (
            review is None or review["operator_recovery_required_as_reported"]
        ),
        "authenticated_demo_qualification_claimed": False,
        "ownership_release_authorized": False,
        "automatic_restart_allowed": False,
    }


def open_private_directory(path):
    # The final directory and member files must not be symlinks.
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        mode = os.fstat(fd)
        r.require(stat.S_ISDIR(mode.st_mode), "bundle directory required")
        r.require(mode.st_uid == os.geteuid() and mode.st_mode & 0o077 == 0,
                  "private owner-only bundle directory required")
        return fd
    except BaseException:
        os.close(fd)
        raise


def write_member(directory, name, data):
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    with os.fdopen(os.open(name, flags, 0o600, dir_fd=directory), "wb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def capture(args):
    r.require((args.report is None) == args.report_missing, "explicit report selection")
    r.require((args.report_sha256 is None) == args.report_missing, "explicit report digest")
    plan_bytes = r.read_pinned_bytes(args.plan, args.plan_sha256)
    report_bytes = (None if args.report_missing else
                    r.read_pinned_bytes(args.report, args.report_sha256, allow_empty=True))
    manifest = summarize(args, plan_bytes, report_bytes)
    manifest_bytes = encoded(manifest)
    # Validate every input before writing. Refuse an existing destination,
    # even an empty directory. A manifest is the final completion marker;
    # an interrupted write may leave an incomplete directory, never a receipt.
    os.mkdir(args.output, 0o700)
    directory = open_private_directory(args.output)
    try:
        write_member(directory, PLAN, plan_bytes)
        if report_bytes is not None:
            write_member(directory, REPORT, report_bytes)
        write_member(directory, MANIFEST, manifest_bytes)
        os.fsync(directory)
    finally:
        os.close(directory)
    return result(manifest, r.sha(manifest_bytes))


def verify_member(directory, name, expected, *, allow_empty=False):
    return r.read_pinned_bytes(name, expected, allow_empty=allow_empty,
                               dir_fd=directory, private=True)


def verify(args):
    directory = open_private_directory(args.bundle)
    try:
        manifest_bytes = verify_member(directory, MANIFEST, args.manifest_sha256)
        manifest = r.decode_artifact(manifest_bytes)
        r.keys(manifest, FIELDS, "manifest fields")
        r.require(manifest["bundle_version"] == VERSION, "bundle version")
        r.digest(manifest["plan_sha256"], "plan digest")
        report_digest = manifest["report_sha256"]
        if report_digest is not None:
            r.digest(report_digest, "report digest")
        expected = {PLAN, MANIFEST} | ({REPORT} if report_digest is not None else set())
        r.require(set(os.listdir(directory)) == expected, "unexpected or absent bundle member")
        selected = r.keys(manifest["execution_contract"], CONTRACT_FIELDS, "execution contract")
        # Independent pins are mandatory in the CLI. Never let a
        # self-consistent rewritten manifest silently replace the selected run.
        r.require(manifest["plan_sha256"] == args.plan_sha256 and
                  report_digest == args.report_sha256, "selected artifact digest mismatch")
        r.require(manifest["observed_exit_code"] == args.observed_exit_code and
                  manifest["market_source"] == args.market_source and
                  encoded(selected) == encoded(r.contract(args)), "selected run mismatch")
        plan_bytes = verify_member(directory, PLAN, args.plan_sha256)
        report_bytes = (None if report_digest is None else
                        verify_member(directory, REPORT, report_digest, allow_empty=True))
        reconstructed = summarize(args, plan_bytes, report_bytes)
        # Byte equality of canonical encodings distinguishes bool/int and
        # detects all contradictory claims, not only a hand-picked subset.
        r.require(encoded(reconstructed) == encoded(manifest), "manifest review mismatch")
        r.require(encoded(manifest) == manifest_bytes, "noncanonical manifest")
        r.require(set(os.listdir(directory)) == expected, "bundle membership changed")
        return result(reconstructed, args.manifest_sha256)
    finally:
        os.close(directory)


def result(manifest, manifest_digest):
    return {
        "bundle_version": VERSION,
        "manifest_sha256": manifest_digest,
        "local_evidence_status": manifest["local_evidence_status"],
        "observed_exit_code": manifest["observed_exit_code"],
        "operator_inspection_required": manifest["operator_inspection_required"],
        "authenticated_demo_qualification_claimed": False,
        "ownership_release_authorized": False,
        "automatic_restart_allowed": False,
    }


def run_arguments(parser):
    parser.add_argument("--plan-sha256", required=True)
    report = parser.add_mutually_exclusive_group(required=True)
    report.add_argument("--report-sha256")
    report.add_argument("--report-missing", action="store_true")
    parser.add_argument("--observed-exit-code", type=int, required=True)
    parser.add_argument("--duration-seconds", type=int, required=True)
    parser.add_argument("--drain-seconds", type=int, required=True)
    parser.add_argument("--max-orders", type=int, required=True)
    parser.add_argument("--max-market-events", type=int, required=True)
    parser.add_argument("--market-source", choices=["direct", "loopback-relay"], required=True)
    parser.add_argument("--drain-policy", choices=["observe-only", "cancel-owned-order"], required=True)
    parser.add_argument("--relay-port", type=int)


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    actions = root.add_subparsers(dest="action", required=True)
    collect = actions.add_parser("capture", help="retain selected exact bytes in a new private directory")
    collect.add_argument("--plan", required=True)
    collect.add_argument("--report")
    collect.add_argument("--output", required=True)
    run_arguments(collect)
    check = actions.add_parser("verify", help="verify independently selected local evidence")
    check.add_argument("--bundle", required=True)
    check.add_argument("--manifest-sha256", required=True)
    run_arguments(check)
    return root


def main():
    args = parser().parse_args()
    try:
        receipt = capture(args) if args.action == "capture" else verify(args)
    except r.Refusal as error:
        print("Futures demo evidence bundle refused: " + str(error), file=sys.stderr)
        return 1
    except (OSError, ValueError, OverflowError, RecursionError):
        # Do not leak paths, filesystem details or selected artifact data.
        print("Futures demo evidence bundle refused: storage or encoding failure", file=sys.stderr)
        return 1
    print(encoded(receipt).decode(), end="")
    # Exit zero means retention/verification succeeded, NOT that the
    # observed process was successful or its local report was usable.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
