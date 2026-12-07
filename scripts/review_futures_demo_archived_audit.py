#!/usr/bin/env python3
"""Review independently pinned preservation and archive-backed audit receipts.

The archive digest identifies a reported local snapshot. This offline
review cannot read the database, authenticate the venue, verify the lock,
or authorize release, deletion or restart.
"""
import argparse
import copy
import sys

import bundle_futures_demo_evidence as storage
import review_futures_demo_flat_readiness as flat
import review_futures_demo_operator as r
import review_futures_demo_paired_audit as paired
import review_futures_demo_recovery as v

VERSION = "apexes-futures-demo-archived-flat-audit-v1"
ARCHIVE_VERSION = "apexes-futures-demo-local-archive-receipt-v1"
REVIEW_VERSION = "apexes-futures-demo-archived-flat-review-v1"
ARCHIVE_DENIED = v.AUTHORITY | {
    "complete_exchange_history_verified", "atomic_exchange_snapshot_verified",
    "active_journal_deleted",
}
DENIED = ARCHIVE_DENIED | {
    "all_symbol_conditional_history_verified", "exclusive_account_use_verified",
}
ARCHIVE_FIELDS = ARCHIVE_DENIED | {
    "local_archive_version", "action", "identity", "epoch", "session_id",
    "archive_sha256", "archive_bytes", "order_count", "fill_count",
    "local_archive_readback_verified", "original_owner_inspection_required",
}
FIELDS = DENIED | {
    "archived_audit_version", "action", "archive", "confirmed_inspection_sha256",
    "paired_flat_audit", "archive_and_live_journal_rechecked_under_same_guard",
    "original_owner_inspection_required",
}
INPUTS = ("plan", "inspection", "preservation", "archived_audit")


def validate_archive(args, plan, local, value, action):
    r.keys(value, ARCHIVE_FIELDS, "archive receipt fields")
    r.require(value["local_archive_version"] == ARCHIVE_VERSION and value["action"] == action,
              "archive receipt version/action")
    v.flags(value, {"local_archive_readback_verified", "original_owner_inspection_required"},
            ARCHIVE_DENIED)
    identity = {key: plan[key] for key in (
        "product", "schema", "owner_sha256", "strategy_sha256",
        "migration_database_sha256", "runtime_database_sha256")}
    identity["plan_sha256"] = args.plan_sha256
    r.require(v.exact_equal(value["identity"], identity), "archive receipt identity differs")
    r.require(value["epoch"] == args.epoch and value["session_id"] == args.session_id,
              "archive marker differs")
    r.digest(value["archive_sha256"], "archive snapshot digest")
    r.require(value["archive_sha256"] == args.archive_sha256, "independent archive digest differs")
    r.integer(value["archive_bytes"], 1, 2 * 1024 * 1024, "archive byte count")
    r.require(r.integer(value["order_count"], 0, 20, "archive order count") == len(local["orders"]),
              "archive order count differs")
    r.require(r.integer(value["fill_count"], 0, 999, "archive fill count") ==
              sum(len(order["fills"]) for order in local["orders"]), "archive fill count differs")


def review(args, *inputs):
    for key, raw in zip(INPUTS, inputs, strict=True):
        pin = getattr(args, key + "_sha256")
        r.digest(pin, key + " SHA-256")
        r.require(0 < len(raw) <= r.MAX_BYTES and r.sha(raw) == pin, key + " selected bytes")
        if key != "plan":
            r.integer(getattr(args, key + "_exit_code"), 0, 0, key + " process status")
    plan, inspection, preservation, archived = inputs
    r.digest(args.archive_sha256, "independently selected archive snapshot digest")
    selected_plan = r.decode_artifact(plan)
    local = flat.canonical_input(inspection, "original inspection")
    retained = flat.canonical_input(preservation, "preservation receipt")
    observed = flat.canonical_input(archived, "archived audit")
    r.keys(observed, FIELDS, "archived audit fields")
    r.require(observed["archived_audit_version"] == VERSION and observed["action"] == "audit-archived-flat",
              "archived audit version/action")
    v.flags(observed, {"archive_and_live_journal_rechecked_under_same_guard",
                       "original_owner_inspection_required"}, DENIED)
    r.require(observed["confirmed_inspection_sha256"] == args.inspection_sha256,
              "original inspection digest differs")
    validate_archive(args, selected_plan, local, retained, "preserve-local-archive")
    validate_archive(args, selected_plan, local, observed["archive"], "inspect-local-archive")
    expected = {**retained, "action": "inspect-local-archive"}
    r.require(v.exact_equal(expected, observed["archive"]), "archived readback differs from preservation receipt")
    nested = storage.encoded(observed["paired_flat_audit"])
    inner = copy.copy(args)
    inner.paired_audit_sha256 = r.sha(nested)
    inner.paired_audit_exit_code = args.archived_audit_exit_code
    candidate = paired.review(inner, plan, inspection, nested)
    return {
        "review_version": REVIEW_VERSION,
        **{key + "_sha256": getattr(args, key + "_sha256") for key in INPUTS},
        "archive_sha256": args.archive_sha256,
        "archive_bytes": retained["archive_bytes"],
        "order_count": retained["order_count"], "fill_count": retained["fill_count"],
        "derived_paired_audit_sha256": inner.paired_audit_sha256,
        "paired_review_sha256": r.sha(storage.encoded(candidate)),
        "local_archive_receipt_consistency_verified": True,
        "archive_database_independently_verified": False,
        "archive_and_live_journal_same_guard_independently_verified": False,
        "fresh_authenticated_finalization_required": True,
        "original_owner_inspection_required": True,
        "durable_projection": candidate["durable_projection"],
        "disposition": candidate["disposition"],
        **dict.fromkeys(flat.DENIED | DENIED, False),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in INPUTS:
        flag = key.replace("_", "-")
        parser.add_argument("--" + flag, required=True)
        parser.add_argument("--" + flag + "-sha256", required=True)
        if key != "plan":
            parser.add_argument("--" + flag + "-exit-code", required=True, type=int)
    for key in ("product", "owner-sha256", "runtime-database-sha256", "session-id", "archive-sha256"):
        parser.add_argument("--" + key, required=True)
    parser.add_argument("--epoch", type=int, required=True)
    args = parser.parse_args()
    try:
        raw = storage.encoded(review(args, *[
            r.read_pinned_bytes(getattr(args, key), getattr(args, key + "_sha256"), private=True)
            for key in INPUTS
        ]))
    except r.Refusal as error:
        print("Archived audit review refused: " + str(error), file=sys.stderr)
        return 1
    except (OSError, ArithmeticError, KeyError, TypeError, ValueError, RecursionError):
        print("Archived audit review refused: invalid evidence", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(raw)
    return 0


if __name__ == "__main__":
    sys.exit(main())
