#!/usr/bin/env python3
"""Review two independently retained flat-journal history observations.

This is an offline candidate report, not ownership finalization or an
authorization. It never uses the network, database, credentials or a lease.
"""
import argparse
import copy
import os
import sys

import bundle_futures_demo_evidence as storage
import rehearse_futures_demo_recovery as rehearsal
import review_futures_demo_operator as r
import review_futures_demo_recovery as v

VERSION = "apexes-futures-demo-flat-readiness-v1"
BUNDLE_VERSION = "apexes-futures-demo-flat-readiness-bundle-v1"
INPUTS = {
    "plan": "plan.stdout",
    "inspection": "inspection.stdout",
    "audit": "audit.stdout",
    "repeat_inspection": "repeat-inspection.stdout",
    "repeat_audit": "repeat-audit.stdout",
}
REPORT = "readiness.json"
MANIFEST = "manifest.json"
DENIED = v.NON_AUTHORITY | {
    "database_commit_independently_verified", "exchange_provenance_verified",
    "recovery_finalization_authorized", "journal_write_authorized",
    "automatic_retry_allowed", "all_symbol_conditional_history_verified",
    "exclusive_account_use_verified",
}


def exact_input(args, name, raw):
    pin = getattr(args, name + "_sha256")
    r.digest(pin, name + " independently selected SHA-256")
    r.require(0 < len(raw) <= r.MAX_BYTES and r.sha(raw) == pin,
              name + " selected bytes")
    if name != "plan":
        r.integer(getattr(args, name + "_exit_code"), 0, 0,
                  name + " observed process status")


def canonical_input(raw, field):
    decoded = r.decode_artifact(raw)
    r.require(storage.encoded(decoded) == raw, field + " canonical native stdout required")
    return decoded


def stable_history(history):
    """Exclude only the observation end bounds. Keep every other field."""
    selected = copy.deepcopy(history)
    for observation in (selected["income_audit"]["income_observation"],
                        selected["order_history_observation"]):
        del observation["first_end_ms"]
        del observation["second_end_ms"]
    return selected


def check_flat(args, plan, local_raw, audit_raw):
    # Existing review independently verifies all nested history and exact
    # projected accounting, plus storage-compatible journal arithmetic.
    result = rehearsal.replay(args, plan, local_raw, audit_raw)
    local = canonical_input(local_raw, "inspection")
    history = canonical_input(audit_raw, "history")
    known = history["income_audit"]["known_order_audit"]
    account = known["observed_account"]
    baseline = local["startup_baseline"]
    r.require(baseline is not None, "original startup baseline required")
    r.require(v.amount(baseline["available_usdt"], "startup available") ==
              v.amount(baseline["wallet_usdt"], "startup wallet"),
              "startup baseline must be fully available")
    r.require(result["pending_order_transition"] is None and
              local["pending_order"] is None and known["pending_client_order"] is None,
              "no original pending order permitted")
    r.require(result["durable_projection"] == result["hypothetical_projection"] and
              result["hypothetical_delta"]["trade_count"] == 0 and
              result["original_terminal_order_count"] == len(local["orders"]),
              "complete durable terminal journal required")
    r.require(result["disposition"] == "terminal_flat_projection" and
              v.amount(account["position_quantity"], "observed position") == 0 and
              v.amount(account["isolated_wallet"], "observed isolated wallet") == 0,
              "flat terminal account required")
    r.require(known["wallet_baseline_arithmetic_agrees"] is True and
              v.amount(account["available_usdt"], "available wallet") ==
              v.amount(account["wallet_usdt"], "observed wallet") ==
              v.amount(known["expected_wallet_usdt"], "expected wallet"),
              "flat account wallet must be fully available")
    return result, local, history


def observe_window(history):
    income = history["income_audit"]["income_observation"]
    orders = history["order_history_observation"]
    return {
        "start_ms": income["start_ms"],
        "income_first_end_ms": income["first_end_ms"],
        "income_second_end_ms": income["second_end_ms"],
        "history_first_end_ms": orders["first_end_ms"],
        "history_second_end_ms": orders["second_end_ms"],
    }


def review(args, inputs):
    for name in INPUTS:
        exact_input(args, name, inputs[name])
    first, first_local, first_history = check_flat(
        args, inputs["plan"], inputs["inspection"], inputs["audit"])
    second_args = copy.copy(args)
    for name in ("inspection", "audit"):
        for suffix in ("_sha256", "_exit_code"):
            setattr(second_args, name + suffix, getattr(args, "repeat_" + name + suffix))
    second, second_local, second_history = check_flat(
        second_args, inputs["plan"], inputs["repeat_inspection"], inputs["repeat_audit"])
    r.require(inputs["inspection"] == inputs["repeat_inspection"] and
              v.exact_equal(first_local, second_local), "original durable journal changed")
    first_window, second_window = map(observe_window, (first_history, second_history))
    # Both audits cover the same original baseline. Their new end-point
    # observations must be temporally distinct, not a reused receipt.
    r.require(second_window["income_first_end_ms"] > first_window["history_second_end_ms"],
              "repeat audit must follow the complete first observation")
    r.require(args.audit_sha256 != args.repeat_audit_sha256,
              "distinct history receipt required")
    first_stable, second_stable = map(stable_history, (first_history, second_history))
    r.require(v.exact_equal(first_stable, second_stable),
              "stable full history or account observation changed")
    r.require(first["durable_projection"] == second["durable_projection"],
              "terminal projection changed")
    account = first_history["income_audit"]["known_order_audit"]["observed_account"]
    return {
        "readiness_version": VERSION,
        "selection": {
            "product": args.product,
            "owner_sha256": args.owner_sha256,
            "runtime_database_sha256": args.runtime_database_sha256,
            "epoch": args.epoch,
            "session_id": args.session_id,
            **{name + "_sha256": getattr(args, name + "_sha256") for name in INPUTS},
            **{name + "_exit_code": getattr(args, name + "_exit_code")
               for name in INPUTS if name != "plan"},
        },
        "first_observation": first_window,
        "repeat_observation": second_window,
        "stable_history_sha256": r.sha(storage.encoded(first_stable)),
        "first_rehearsal_sha256": r.sha(storage.encoded(first)),
        "repeat_rehearsal_sha256": r.sha(storage.encoded(second)),
        "terminal_order_count": len(first_local["orders"]),
        "durable_projection": first["durable_projection"],
        "observed_wallet_usdt": account["wallet_usdt"],
        "observed_available_usdt": account["available_usdt"],
        "original_phase": first_local["phase"],
        "disposition": ("flat_terminal_history_candidate" if first_local["orders"]
                        else "flat_empty_journal_candidate"),
        "local_flat_readiness_consistency_verified": True,
        "offline_candidate_only": True,
        "fresh_authenticated_finalization_required": True,
        "original_owner_inspection_required": True,
        **dict.fromkeys(DENIED, False),
    }


def load_paths(args):
    return {name: r.read_pinned_bytes(getattr(args, name),
                                     getattr(args, name + "_sha256"), private=True)
            for name in INPUTS}


def report_bytes(args, inputs):
    raw = storage.encoded(review(args, inputs))
    r.require(0 < len(raw) <= r.MAX_BYTES, "readiness report size")
    return raw


def members():
    return set(INPUTS.values()) | {REPORT, MANIFEST}


def manifest(args, inputs, raw):
    return {
        "bundle_version": BUNDLE_VERSION,
        "selection": {name: {"sha256": getattr(args, name + "_sha256"),
                             "bytes": len(inputs[name]),
                             **({"observed_exit_code": getattr(args, name + "_exit_code")}
                                if name != "plan" else {})}
                      for name in INPUTS},
        "readiness_sha256": r.sha(raw),
        "readiness_bytes": len(raw),
        "offline_custody_only": True,
        "original_owner_inspection_required": True,
        **dict.fromkeys(DENIED, False),
    }


def capture(args):
    inputs = load_paths(args)
    raw = report_bytes(args, inputs)
    index = storage.encoded(manifest(args, inputs, raw))
    r.require(len(index) <= r.MAX_BYTES, "readiness manifest size")
    os.mkdir(args.output, 0o700)
    directory = storage.open_private_directory(args.output)
    try:
        for name, filename in INPUTS.items():
            storage.write_member(directory, filename, inputs[name])
        storage.write_member(directory, REPORT, raw)
        r.require(set(os.listdir(directory)) == members() - {MANIFEST},
                  "unexpected member before manifest")
        storage.write_member(directory, MANIFEST, index)
        os.fsync(directory)
        r.require(set(os.listdir(directory)) == members(), "bundle membership changed")
    finally:
        os.close(directory)
    return {**manifest(args, inputs, raw), "manifest_sha256": r.sha(index)}


def verify_bundle(args):
    directory = storage.open_private_directory(args.bundle)
    try:
        r.require(set(os.listdir(directory)) == members(), "unexpected or absent bundle member")
        inputs = {name: storage.verify_member(directory, filename,
                                               getattr(args, name + "_sha256"))
                  for name, filename in INPUTS.items()}
        original = storage.verify_member(directory, REPORT, args.readiness_sha256)
        index = storage.verify_member(directory, MANIFEST, args.manifest_sha256)
        raw = report_bytes(args, inputs)
        reconstructed = manifest(args, inputs, raw)
        r.require(original == raw, "readiness report reconstruction mismatch")
        r.require(index == storage.encoded(reconstructed), "readiness manifest reconstruction mismatch")
        r.require(set(os.listdir(directory)) == members(), "bundle membership changed")
        return {**reconstructed, "manifest_sha256": args.manifest_sha256}
    finally:
        os.close(directory)


def selection_args(parser, paths):
    for name in INPUTS:
        flag = name.replace("_", "-")
        if paths:
            parser.add_argument("--" + flag, required=True)
        parser.add_argument("--" + flag + "-sha256", required=True)
        if name != "plan":
            parser.add_argument("--" + flag + "-exit-code", required=True, type=int)
    for field in ("product", "owner-sha256", "runtime-database-sha256", "session-id"):
        parser.add_argument("--" + field, required=True)
    parser.add_argument("--epoch", required=True, type=int)


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    actions = root.add_subparsers(dest="operation", required=True)
    selection_args(actions.add_parser("review"), True)
    verify = actions.add_parser("verify")
    selection_args(verify, True)
    verify.add_argument("--readiness", required=True)
    verify.add_argument("--readiness-sha256", required=True)
    collect = actions.add_parser("capture")
    selection_args(collect, True)
    collect.add_argument("--output", required=True)
    check = actions.add_parser("verify-bundle")
    selection_args(check, False)
    check.add_argument("--bundle", required=True)
    check.add_argument("--readiness-sha256", required=True)
    check.add_argument("--manifest-sha256", required=True)
    return root


def main():
    args = parser().parse_args()
    try:
        if args.operation == "capture":
            raw = storage.encoded(capture(args))
        elif args.operation == "verify-bundle":
            raw = storage.encoded(verify_bundle(args))
        else:
            raw = report_bytes(args, load_paths(args))
            if args.operation == "verify":
                original = r.read_pinned_bytes(args.readiness, args.readiness_sha256,
                                               private=True)
                r.require(original == raw, "readiness report reconstruction mismatch")
    except r.Refusal as error:
        print("Flat readiness refused: " + str(error), file=sys.stderr)
        return 1
    except (OSError, ArithmeticError, TypeError, KeyError, ValueError, RecursionError):
        print("Flat readiness refused: storage or encoding failure", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(raw)
    return 0


if __name__ == "__main__":
    sys.exit(main())
