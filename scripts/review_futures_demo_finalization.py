#!/usr/bin/env python3
"""Select prior archive-backed history and review finalization/readback.

Offline consistency only. Retain every original pin and process status
independently. A positive report does not establish actual database commit,
exchange provenance, exclusive account use or permission to restart.
"""
import argparse
import copy
import sys

import bundle_futures_demo_evidence as storage
import review_futures_demo_archived_audit as archived
import review_futures_demo_flat_readiness as flat
import review_futures_demo_operator as r
import review_futures_demo_paired_audit as paired
import review_futures_demo_recovery as v
import review_futures_demo_terminal as terminal

SELECTION_VERSION = "apexes-futures-demo-finalization-selection-v1"
VERSION = "apexes-futures-demo-finalization-v1"
IDLE_VERSION = "apexes-futures-demo-finalized-archive-v1"
DENIED = (archived.DENIED - {"owner_marker_changed", "active_journal_deleted"}) | {
    "database_commit_independently_verified",
}
IDLE_TRUE = {"archive_readback_verified", "active_journal_empty",
             "startup_baseline_absent", "original_owner_inspection_required"}
IDLE_FIELDS = DENIED | IDLE_TRUE | {
    "finalized_archive_version", "action", "identity", "original_epoch",
    "original_session_id", "archive_sha256", "archive_bytes", "order_count",
    "fill_count", "idle_epoch",
}
TRUE = {"dedicated_account_operator_confirmed", "delivery_sequences_unchanged",
        "original_marker_transition_reported", "active_journal_cleared_reported",
        "original_owner_inspection_required"}
FIELDS = DENIED | TRUE | {
    "finalization_version", "action", "confirmed_inspection_sha256",
    "confirmed_history_selection_sha256", "confirmed_history_not_before_ms",
    "fresh_paired_audit", "finalized_inspection", "removed_orders", "removed_fills",
}


def select(args, inputs):
    verified = archived.review(args, *inputs)
    value = r.decode_artifact(inputs[-1])
    history = value["paired_flat_audit"]
    first, repeat = (history[k] for k in ("first_history_audit", "repeat_history_audit"))
    pin = terminal.selection_pin(first)
    r.require(terminal.selection_pin(repeat) == pin, "prior stable history differs")
    bound = repeat["order_history_observation"]["second_end_ms"]
    return {
        "selection_version": SELECTION_VERSION,
        "product": args.product, "owner_sha256": args.owner_sha256,
        "runtime_database_sha256": args.runtime_database_sha256,
        "epoch": args.epoch, "session_id": args.session_id,
        **{key + "_sha256": getattr(args, key + "_sha256") for key in archived.INPUTS},
        **{key: verified[key] for key in ("archive_sha256", "archive_bytes",
                                        "order_count", "fill_count", "durable_projection")},
        "confirmed_history_selection_sha256": pin,
        "confirmed_history_not_before_ms": bound,
        "dedicated_account_confirmation_required": True,
        "explicit_finalization_confirmation_required": True,
        "original_owner_inspection_required": True,
        **dict.fromkeys(DENIED, False),
    }


def pinned(args, key, raw):
    pin = getattr(args, key + "_sha256")
    r.digest(pin, key + " SHA-256")
    r.require(0 < len(raw) <= r.MAX_BYTES and r.sha(raw) == pin, key + " selected bytes")
    r.integer(getattr(args, key + "_exit_code"), 0, 0, key + " process status")
    return flat.canonical_input(raw, key)


def validate_idle(selected, retained, value):
    r.keys(value, IDLE_FIELDS, "finalized inspection fields")
    r.require(value["finalized_archive_version"] == IDLE_VERSION and
              value["action"] == "inspect-finalized-archive", "finalized inspection version/action")
    v.flags(value, IDLE_TRUE, DENIED)
    expected = {
        "identity": retained["identity"], "original_epoch": selected["epoch"],
        "idle_epoch": selected["epoch"], "original_session_id": selected["session_id"],
        **{key: selected[key] for key in ("archive_sha256", "archive_bytes", "order_count", "fill_count")},
    }
    for key, val in expected.items():
        r.require(v.exact_equal(value[key], val), "finalized inspection differs: " + key)


def verify(args, inputs, receipt_bytes, readback_bytes):
    selected = select(args, inputs)
    receipt = pinned(args, "finalization", receipt_bytes)
    readback = pinned(args, "readback", readback_bytes)
    retained = r.decode_artifact(inputs[2])
    r.keys(receipt, FIELDS, "finalization receipt fields")
    r.require(receipt["finalization_version"] == VERSION and
              receipt["action"] == "finalize-archived-flat", "finalization receipt version/action")
    v.flags(receipt, TRUE, DENIED)
    for key, val in {
        "confirmed_inspection_sha256": args.inspection_sha256,
        "confirmed_history_selection_sha256": selected["confirmed_history_selection_sha256"],
        "confirmed_history_not_before_ms": selected["confirmed_history_not_before_ms"],
        "removed_orders": selected["order_count"], "removed_fills": selected["fill_count"],
    }.items():
        r.require(v.exact_equal(receipt[key], val), "finalization selection differs: " + key)
    fresh = receipt["fresh_paired_audit"]
    inner = copy.copy(args)
    nested = storage.encoded(fresh)
    inner.paired_audit_sha256 = r.sha(nested)
    inner.paired_audit_exit_code = args.finalization_exit_code
    candidate = paired.review(inner, inputs[0], inputs[1], nested)
    for key in ("first_history_audit", "repeat_history_audit"):
        r.require(terminal.selection_pin(fresh[key]) == selected["confirmed_history_selection_sha256"],
                  "fresh stable history differs")
    r.require(candidate["first_observation"]["income_first_end_ms"] >
              selected["confirmed_history_not_before_ms"], "fresh history overlaps prior selection")
    r.require(v.exact_equal(candidate["durable_projection"], selected["durable_projection"]),
              "fresh durable projection differs")
    validate_idle(selected, retained, receipt["finalized_inspection"])
    validate_idle(selected, retained, readback)
    r.require(v.exact_equal(receipt["finalized_inspection"], readback),
              "independent finalized readback differs")
    return {
        "review_version": "apexes-futures-demo-finalization-review-v1",
        "selection_sha256": r.sha(storage.encoded(selected)),
        "finalization_sha256": args.finalization_sha256,
        "readback_sha256": args.readback_sha256,
        "archive_sha256": args.archive_sha256, "idle_epoch": selected["epoch"],
        "local_finalization_receipt_consistency_verified": True,
        "separately_pinned_readback_matches": True,
        "original_owner_inspection_required": True,
        "automatic_retry_allowed": False,
        **dict.fromkeys(DENIED, False),
    }


def cli():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    for action in ("select", "verify"):
        sub = actions.add_parser(action)
        keys = archived.INPUTS + (("finalization", "readback") if action == "verify" else ())
        for key in keys:
            flag = key.replace("_", "-")
            sub.add_argument("--" + flag, required=True)
            sub.add_argument("--" + flag + "-sha256", required=True)
            if key != "plan":
                sub.add_argument("--" + flag + "-exit-code", required=True, type=int)
        for key in ("product", "owner-sha256", "runtime-database-sha256", "session-id", "archive-sha256"):
            sub.add_argument("--" + key, required=True)
        sub.add_argument("--epoch", type=int, required=True)
    args = parser.parse_args()
    def read(key):
        return r.read_pinned_bytes(getattr(args, key), getattr(args, key + "_sha256"), private=True)
    try:
        inputs = tuple(read(k) for k in archived.INPUTS)
        value = (select(args, inputs) if args.action == "select" else
                 verify(args, inputs, read("finalization"), read("readback")))
        raw = storage.encoded(value)
    except r.Refusal as error:
        print("Finalization review refused: " + str(error), file=sys.stderr)
        return 1
    except (OSError, ArithmeticError, KeyError, TypeError, ValueError, RecursionError):
        print("Finalization review refused: invalid evidence", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(raw)
    return 0


if __name__ == "__main__":
    sys.exit(cli())
