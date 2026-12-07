#!/usr/bin/env python3
"""Offline review of the native same-lock paired flat history report.

Independently pin the original inspection and entire paired stdout. Nested
audits are reconstructed from that one stdout, not presented as independently
captured processes. No database, exchange access or authorization.
"""
import argparse
import copy
import sys

import bundle_futures_demo_evidence as storage
import review_futures_demo_flat_readiness as flat
import review_futures_demo_operator as r
import review_futures_demo_recovery as v

VERSION = "apexes-futures-demo-paired-flat-audit-v1"
REVIEW_VERSION = "apexes-futures-demo-paired-flat-review-v1"
DENIED = v.NON_AUTHORITY | {
    "all_symbol_conditional_history_verified", "exclusive_account_use_verified",
}
FIELDS = DENIED | {
    "flat_audit_version", "action", "local_snapshot", "first_history_audit",
    "repeat_history_audit", "final_account", "same_guard_repeated_flat_history_observed",
    "original_owner_inspection_required",
}
ACCOUNT_FIELDS = {"wallet_usdt", "available_usdt", "position_quantity", "isolated_wallet"}


def review(args, plan, inspection, paired):
    for key, raw in (("plan", plan), ("inspection", inspection), ("paired_audit", paired)):
        pin = getattr(args, key + "_sha256")
        r.digest(pin, key + " SHA-256")
        r.require(0 < len(raw) <= r.MAX_BYTES and r.sha(raw) == pin,
                  key + " selected bytes")
    for key in ("inspection", "paired_audit"):
        r.integer(getattr(args, key + "_exit_code"), 0, 0, key + " process status")
    local = flat.canonical_input(inspection, "original inspection")
    report = flat.canonical_input(paired, "paired audit")
    r.keys(report, FIELDS, "paired audit fields")
    r.require(report["flat_audit_version"] == VERSION and report["action"] == "audit-recovery-flat",
              "paired audit version/action")
    v.flags(report, {"same_guard_repeated_flat_history_observed",
                     "original_owner_inspection_required"}, DENIED)
    r.require(v.exact_equal(report["local_snapshot"], local), "paired original snapshot differs")
    first, repeat = (storage.encoded(report[key]) for key in
                     ("first_history_audit", "repeat_history_audit"))
    selected = copy.copy(args)
    inputs = {"plan": plan, "inspection": inspection, "repeat_inspection": inspection,
              "audit": first, "repeat_audit": repeat}
    for key, raw in inputs.items():
        setattr(selected, key + "_sha256", r.sha(raw))
        if key != "plan":
            setattr(selected, key + "_exit_code", 0)
    # These inner hashes/status values only bind the nested portions of the
    # independently pinned single stdout. They do not establish two distinct
    # process exits or independent post-attempt inspections.
    readiness = flat.review(selected, inputs)
    final = r.keys(report["final_account"], ACCOUNT_FIELDS, "final account fields")
    observed = report["repeat_history_audit"]["income_audit"]["known_order_audit"]["observed_account"]
    for field in ACCOUNT_FIELDS:
        r.require(v.amount(final[field], field) == v.amount(observed[field], field),
                  "final account differs: " + field)
    return {
        "review_version": REVIEW_VERSION,
        "plan_sha256": args.plan_sha256,
        "inspection_sha256": args.inspection_sha256,
        "paired_audit_sha256": args.paired_audit_sha256,
        "paired_audit_exit_code": args.paired_audit_exit_code,
        "derived_first_history_sha256": selected.audit_sha256,
        "derived_repeat_history_sha256": selected.repeat_audit_sha256,
        "derived_readiness_sha256": r.sha(storage.encoded(readiness)),
        "local_paired_receipt_consistency_verified": True,
        "single_paired_stdout_only": True,
        "same_guard_observation_reported": True,
        "same_guard_observation_independently_verified": False,
        "separate_inspections_independently_verified": False,
        "fresh_authenticated_finalization_required": True,
        "original_owner_inspection_required": True,
        "disposition": readiness["disposition"],
        "durable_projection": readiness["durable_projection"],
        "first_observation": readiness["first_observation"],
        "repeat_observation": readiness["repeat_observation"],
        "observed_wallet_usdt": readiness["observed_wallet_usdt"],
        **dict.fromkeys(flat.DENIED, False),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("plan", "inspection", "paired-audit"):
        parser.add_argument("--" + name, required=True)
        parser.add_argument("--" + name + "-sha256", required=True)
        if name != "plan":
            parser.add_argument("--" + name + "-exit-code", type=int, required=True)
    for name in ("product", "owner-sha256", "runtime-database-sha256", "session-id"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--epoch", required=True, type=int)
    args = parser.parse_args()
    try:
        raw = storage.encoded(review(args, *[
            r.read_pinned_bytes(getattr(args, key), getattr(args, key + "_sha256"), private=True)
            for key in ("plan", "inspection", "paired_audit")
        ]))
    except r.Refusal as error:
        print("Paired audit review refused: " + str(error), file=sys.stderr)
        return 1
    except (OSError, ArithmeticError, KeyError, TypeError, ValueError, RecursionError):
        print("Paired audit review refused: invalid evidence", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(raw)
    return 0


if __name__ == "__main__":
    sys.exit(main())
