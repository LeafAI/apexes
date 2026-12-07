#!/usr/bin/env python3
"""Private custody of a terminal journal reconciliation attempt.

Retain exact independent original inputs, observed stdout and process outcomes,
including interrupted or failed attempts. Offline evidence never authorizes a
retry, release, new order, or strategy restart.
"""
import argparse
import os
import sys

import bundle_futures_demo_evidence as storage
import review_futures_demo_operator as r
import review_futures_demo_recovery as recovery
import review_futures_demo_terminal as terminal

VERSION = "apexes-futures-demo-terminal-custody-v1"
REQUIRED = {
    "plan": "plan.stdout", "inspection": "inspection.stdout", "audit": "audit.stdout",
}
OPTIONAL = {"receipt": "reconciliation.stdout", "post_inspection": "post-inspection.stdout"}
MANIFEST = "manifest.json"
DENIED = terminal.DENIED | {
    "database_commit_independently_verified", "exchange_provenance_verified",
    "automatic_retry_allowed", "journal_write_authorized",
}
FIELDS = DENIED | {
    "bundle_version", "selection", "attempt", "post_attempt_inspection",
    "receipt_review", "receipt_status", "post_inspection_status", "local_evidence_status",
    "original_owner_inspection_required", "offline_custody_only",
}


def select_optional(args, name):
    missing = r.boolean(getattr(args, name + "_missing"), name + " missing")
    pin = getattr(args, name + "_sha256")
    code = getattr(args, name + "_exit_code")
    unknown = r.boolean(getattr(args, name + "_exit_unknown"), name + " unknown exit")
    r.require((pin is None) == missing, name + " digest selection")
    if pin is not None:
        r.digest(pin, name + " SHA-256")
    r.require((code is None) == unknown, name + " process status selection")
    if not unknown:
        r.integer(code, 0, 255, name + " observed exit code")
    return missing, pin, code


def describe(args, name, raw):
    missing, pin, code = select_optional(args, name)
    r.require((raw is None) == missing, name + " bytes selection")
    if raw is not None:
        r.require(len(raw) <= r.MAX_BYTES and r.sha(raw) == pin, name + " selected bytes")
    return {"missing": missing, "sha256": pin, "bytes": None if missing else len(raw),
            "observed_exit_code": code, "exit_status_unknown": code is None}


def preliminary_status(raw, descriptor):
    if raw is None:
        return "missing"
    if descriptor["exit_status_unknown"]:
        return "exit_unknown"
    if descriptor["observed_exit_code"] != 0:
        return "process_failed"
    return None


def post_status(args, plan_bytes, local_bytes, audit_bytes, post_bytes, descriptor):
    initial = preliminary_status(post_bytes, descriptor)
    if initial is not None:
        return initial
    try:
        plan, before, after, original = map(r.decode_artifact,
                                          (plan_bytes, local_bytes, post_bytes, audit_bytes))
        recovery.validate_local(args, plan, after)
        r.require(storage.encoded(after) == post_bytes, "canonical post-inspection stdout")
    except (r.Refusal, ArithmeticError, KeyError, TypeError, ValueError):
        return "unusable"
    if post_bytes == local_bytes:
        return "original_snapshot_observed"
    try:
        # This compares to the independently selected hypothetical terminal
        # transition, not to a fabricated or receipt-selected exchange audit.
        terminal.verify_after(args, plan, before, after, original)
    except (r.Refusal, ArithmeticError, KeyError, TypeError, ValueError):
        return "divergent_snapshot_observed"
    return "selected_terminal_projection_observed"


def summarize(args, plan_bytes, local_bytes, audit_bytes, receipt_bytes, post_bytes):
    selection = terminal.selected(args, plan_bytes, local_bytes, audit_bytes)
    attempt = describe(args, "receipt", receipt_bytes)
    post = describe(args, "post_inspection", post_bytes)
    receipt_status = preliminary_status(receipt_bytes, attempt)
    review = None
    if receipt_status is None:
        try:
            review = terminal.verify(args, plan_bytes, local_bytes, audit_bytes, receipt_bytes)
        except (r.Refusal, ArithmeticError, KeyError, TypeError, ValueError):
            receipt_status = "unusable"
        else:
            receipt_status = "locally_consistent"
    observed = post_status(args, plan_bytes, local_bytes, audit_bytes, post_bytes, post)
    if review is not None:
        if observed in ("original_snapshot_observed", "selected_terminal_projection_observed",
                        "divergent_snapshot_observed"):
            if (observed == "selected_terminal_projection_observed" and
                    post["sha256"] == review["committed_inspection_sha256"]):
                outcome = "receipt_and_post_inspection_locally_agree"
            else:
                outcome = "receipt_and_post_inspection_disagree"
        else:
            outcome = "consistent_receipt_post_inspection_required"
    elif observed == "selected_terminal_projection_observed":
        outcome = "selected_projection_observed_receipt_unverified"
    elif observed == "original_snapshot_observed":
        outcome = "original_snapshot_observed_receipt_unverified"
    else:
        outcome = "attempt_outcome_unresolved"
    return {
        "bundle_version": VERSION,
        "selection": selection,
        "attempt": attempt,
        "post_attempt_inspection": post,
        "receipt_review": review,
        "receipt_status": receipt_status,
        "post_inspection_status": observed,
        "local_evidence_status": outcome,
        "offline_custody_only": True,
        "original_owner_inspection_required": True,
        **dict.fromkeys(DENIED, False),
    }


def members(args):
    return set(REQUIRED.values()) | {MANIFEST} | {
        filename for name, filename in OPTIONAL.items() if not select_optional(args, name)[0]
    }


def result(manifest, pin):
    return {**manifest, "manifest_sha256": pin}


def capture(args):
    expected = members(args)
    inputs = {}
    for name in REQUIRED:
        inputs[name] = r.read_pinned_bytes(getattr(args, name), getattr(args, name + "_sha256"),
                                          private=True)
    for name in OPTIONAL:
        missing, pin, _ = select_optional(args, name)
        path = getattr(args, name)
        r.require((path is None) == missing, name + " path selection")
        inputs[name] = (None if missing else r.read_pinned_bytes(path, pin, allow_empty=True,
                                                               private=True))
    manifest = summarize(args, *inputs.values())
    raw = storage.encoded(manifest)
    r.require(len(raw) <= r.MAX_BYTES, "manifest size")
    # Write only a new directory; an interrupted capture remains incomplete
    # and must never be adopted or overwritten by a later attempt.
    os.mkdir(args.output, 0o700)
    directory = storage.open_private_directory(args.output)
    try:
        for name, filename in {**REQUIRED, **OPTIONAL}.items():
            if inputs[name] is not None:
                storage.write_member(directory, filename, inputs[name])
        r.require(set(os.listdir(directory)) == expected - {MANIFEST}, "unexpected member")
        storage.write_member(directory, MANIFEST, raw)
        os.fsync(directory)
        r.require(set(os.listdir(directory)) == expected, "bundle membership changed")
    finally:
        os.close(directory)
    return result(manifest, r.sha(raw))


def verify(args):
    expected = members(args)
    directory = storage.open_private_directory(args.bundle)
    try:
        r.require(set(os.listdir(directory)) == expected, "unexpected or absent bundle member")
        original = storage.verify_member(directory, MANIFEST, args.manifest_sha256)
        manifest = r.decode_artifact(original)
        r.keys(manifest, FIELDS, "terminal custody manifest fields")
        r.require(manifest["bundle_version"] == VERSION, "terminal custody manifest version")
        inputs = {}
        for name, filename in REQUIRED.items():
            inputs[name] = storage.verify_member(directory, filename, getattr(args, name + "_sha256"))
        for name, filename in OPTIONAL.items():
            missing, pin, _ = select_optional(args, name)
            inputs[name] = (None if missing else storage.verify_member(directory, filename, pin,
                                                                     allow_empty=True))
        reconstructed = summarize(args, *inputs.values())
        canonical = storage.encoded(reconstructed)
        r.require(original == canonical, "terminal custody manifest review mismatch")
        r.require(set(os.listdir(directory)) == expected, "bundle membership changed")
        return result(reconstructed, args.manifest_sha256)
    finally:
        os.close(directory)


def selection_arguments(parser):
    for name in REQUIRED:
        parser.add_argument("--" + name + "-sha256", required=True)
    for key in ("product", "owner-sha256", "runtime-database-sha256", "session-id"):
        parser.add_argument("--" + key, required=True)
    parser.add_argument("--epoch", type=int, required=True)
    for name in ("inspection", "audit"):
        parser.add_argument("--" + name + "-exit-code", type=int, required=True)
    for name in OPTIONAL:
        flag = name.replace("_", "-")
        presence = parser.add_mutually_exclusive_group(required=True)
        presence.add_argument("--" + flag + "-sha256")
        presence.add_argument("--" + flag + "-missing", action="store_true")
        status = parser.add_mutually_exclusive_group(required=True)
        status.add_argument("--" + flag + "-exit-code", type=int)
        status.add_argument("--" + flag + "-exit-unknown", action="store_true")


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    commands = root.add_subparsers(dest="operation", required=True)
    collect = commands.add_parser("capture")
    for name in REQUIRED:
        collect.add_argument("--" + name, required=True)
    for name in OPTIONAL:
        collect.add_argument("--" + name.replace("_", "-"))
    collect.add_argument("--output", required=True)
    selection_arguments(collect)
    check = commands.add_parser("verify")
    check.add_argument("--bundle", required=True)
    check.add_argument("--manifest-sha256", required=True)
    selection_arguments(check)
    return root


def main():
    args = parser().parse_args()
    try:
        outcome = capture(args) if args.operation == "capture" else verify(args)
        raw = storage.encoded(outcome)
    except r.Refusal as error:
        print("Terminal custody refused: " + str(error), file=sys.stderr)
        return 1
    except (OSError, ArithmeticError, TypeError, KeyError, ValueError, RecursionError):
        print("Terminal custody refused: storage or encoding failure", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(raw)
    return 0


if __name__ == "__main__":
    sys.exit(main())
