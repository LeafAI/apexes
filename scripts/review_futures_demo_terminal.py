#!/usr/bin/env python3
"""Select independently reviewed terminal recovery and review the commit receipt.

Offline only; neither result grants exchange, write, release or restart authority.
All source pins and observed process statuses must be independently retained.
"""
import argparse
import copy
import json
import sys

import bundle_futures_demo_evidence as storage
import rehearse_futures_demo_recovery as rehearsal
import review_futures_demo_operator as r
import review_futures_demo_recovery as v

SELECTION_VERSION = "apexes-futures-demo-terminal-selection-v1"
RECEIPT_VERSION = "apexes-futures-demo-terminal-reconciliation-v1"
REVIEW_VERSION = "apexes-futures-demo-terminal-review-v1"
DENIED = v.AUTHORITY | {
    "complete_exchange_history_verified", "atomic_exchange_snapshot_verified",
}
FIELDS = DENIED | {
    "terminal_reconciliation_version", "action", "identity",
    "confirmed_inspection_sha256", "confirmed_history_selection_sha256",
    "confirmed_pending_order", "confirmed_history_not_before_ms", "fresh_history_audit", "committed_inspection",
    "committed_inspection_sha256", "newly_committed_fill_count",
    "terminal_journal_commit_readback_verified", "original_owner_inspection_required",
}


def selection_pin(history):
    r.require(history["action"] == "audit-recovery-history", "bounded history required")
    selection = copy.deepcopy(history)
    for observation in (selection["income_audit"]["income_observation"],
                        selection["order_history_observation"]):
        del observation["first_end_ms"]
        del observation["second_end_ms"]
    raw = json.dumps({"selection_version": SELECTION_VERSION, "history": selection},
                     sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                     allow_nan=False).encode("utf-8")
    return r.sha(raw)


def selected(args, plan_bytes, local_bytes, audit_bytes):
    projected = rehearsal.replay(args, plan_bytes, local_bytes, audit_bytes)
    transition = projected["pending_order_transition"]
    r.require(transition is not None, "original pending order required")
    local = r.decode_artifact(local_bytes)
    history = r.decode_artifact(audit_bytes)
    r.require(local["startup_baseline"] is not None, "original startup baseline required")
    # Match the native pretty-printed inspection including the final newline.
    r.require(storage.encoded(local) == local_bytes, "native canonical inspection stdout required")
    return {
        "selection_version": SELECTION_VERSION,
        "product": args.product,
        "plan_sha256": args.plan_sha256,
        "owner_sha256": args.owner_sha256,
        "runtime_database_sha256": args.runtime_database_sha256,
        "epoch": args.epoch,
        "session_id": args.session_id,
        "confirmed_inspection_sha256": args.inspection_sha256,
        "confirmed_history_selection_sha256": selection_pin(history),
        "confirmed_pending_order": transition["client_order_id"],
        "confirmed_history_not_before_ms": history["order_history_observation"]["second_end_ms"],
        "original_audit_sha256": args.audit_sha256,
        "hypothetical_projection": projected["hypothetical_projection"],
        "offline_selection_only": True,
        "fresh_authenticated_reconciliation_required": True,
        "original_owner_inspection_required": True,
        "journal_write_authorized": False,
        "exchange_provenance_verified": False,
        **dict.fromkeys(DENIED, False),
    }


def same_amount(left, right, field):
    r.require(v.amount(left, field) == v.amount(right, field), field)


def verify_after(args, plan, before, after, fresh):
    v.validate_local(args, plan, after)
    r.require(after["pending_order"] is None, "committed pending marker")
    for key in ("identity", "phase", "epoch", "session_id", "startup_baseline"):
        r.require(v.exact_equal(before[key], after[key]), "unchanged owner " + key)
    prior = before["orders"]
    orders = v.sequence(after["orders"], v.MAX_ORDERS, "committed order count")
    r.require(len(orders) == len(prior) and len(orders) > 0, "committed order count")
    r.require(v.exact_equal(orders[:-1], prior[:-1]), "historical terminal rows changed")
    original, current = prior[-1], orders[-1]
    known = fresh["income_audit"]["known_order_audit"]
    remote = known["remote_known_orders"][-1]
    r.keys(current, v.ORDER_FIELDS, "committed pending order fields")
    for key in ("client_order_id", "side", "order_type", "quantity", "price",
                "reduce_only", "created_at_ms"):
        r.require(v.exact_equal(current[key], original[key]), "immutable pending " + key)
    r.require(current["client_order_id"] == before["pending_order"] and
              current["exchange_order_id"] == str(remote["exchange_order_id"]) and
              current["status"] == remote["status"] and current["status"] in v.TERMINAL and
              current["submission"] == "Accepted" and
              current["updated_at_ms"] == max(original["updated_at_ms"], remote["updated_at_ms"]),
              "committed terminal identity or state")
    same_amount(current["filled_quantity"], remote["executed_quantity"], "committed quantity")
    fills = v.sequence(current["fills"], v.MAX_FILLS, "committed fill count")
    prefix, suffix = original["fills"], remote["uncommitted_suffix"]
    r.require(len(fills) == len(prefix) + len(suffix), "committed suffix count")
    r.require(v.exact_equal(fills[:len(prefix)], prefix), "durable pending prefix changed")
    ids = {fill["fill_id"] for order in prior for fill in order["fills"]}
    for fill, trade in zip(fills[len(prefix):], suffix):
        r.keys(fill, v.TRADE_FIELDS | {"fill_id"}, "committed suffix fields")
        identity = v.identifier(fill["fill_id"], "new durable fill identity")
        r.require(identity not in ids, "duplicate durable fill identity")
        ids.add(identity)
        for key in ("exchange_trade_id", "filled_at_ms"):
            r.integer(fill[key], 1, v.I64, "committed " + key)
            r.require(fill[key] == trade[key], "committed " + key)
        for key in ("quantity", "price", "fee_usdt", "realized_pnl_usdt"):
            same_amount(fill[key], trade[key], "committed " + key)
    for key in ("signed_quantity", "realized_pnl_usdt", "fees_usdt"):
        same_amount(after[key], known["remote_projection"][key], "committed " + key)
    return len(suffix)


def verify(args, plan_bytes, local_bytes, audit_bytes, receipt_bytes):
    selection = selected(args, plan_bytes, local_bytes, audit_bytes)
    r.integer(args.receipt_exit_code, 0, 0, "reconciliation process status")
    r.digest(args.receipt_sha256, "selected reconciliation receipt SHA-256")
    r.require(r.sha(receipt_bytes) == args.receipt_sha256, "selected reconciliation receipt bytes")
    receipt = r.decode_artifact(receipt_bytes)
    r.keys(receipt, FIELDS, "terminal reconciliation receipt fields")
    r.require(receipt["terminal_reconciliation_version"] == RECEIPT_VERSION and
              receipt["action"] == "reconcile-terminal", "terminal receipt version/action")
    v.flags(receipt, {"terminal_journal_commit_readback_verified",
                      "original_owner_inspection_required"}, DENIED)
    before = r.decode_artifact(local_bytes)
    r.require(v.exact_equal(receipt["identity"], before["identity"]), "committed receipt identity")
    for key in ("confirmed_inspection_sha256", "confirmed_history_selection_sha256",
                "confirmed_pending_order", "confirmed_history_not_before_ms"):
        r.require(receipt[key] == selection[key], "confirmed " + key)
    fresh = receipt["fresh_history_audit"]
    fresh_bytes = storage.encoded(fresh)
    fresh_args = copy.copy(args)
    fresh_args.audit_sha256 = r.sha(fresh_bytes)
    rehearsal.replay(fresh_args, plan_bytes, local_bytes, fresh_bytes)
    r.require(selection_pin(fresh) == selection["confirmed_history_selection_sha256"],
              "fresh terminal selection changed")
    r.require(fresh["income_audit"]["income_observation"]["first_end_ms"] >=
              selection["confirmed_history_not_before_ms"], "fresh audit predates original history")
    original = r.decode_artifact(audit_bytes)
    # The fresh audit may have later end bounds only; no earlier observation
    # may be presented as fresh. Equal millisecond timestamps are possible.
    for path in (("income_audit", "income_observation"), ("order_history_observation",)):
        old, new = original, fresh
        for key in path:
            old, new = old[key], new[key]
        r.require(new["first_end_ms"] >= old["first_end_ms"] and
                  new["second_end_ms"] >= old["second_end_ms"], "fresh history bounds regressed")
    after = receipt["committed_inspection"]
    after_bytes = storage.encoded(after)
    r.require(r.sha(after_bytes) == receipt["committed_inspection_sha256"],
              "committed inspection digest mismatch")
    count = verify_after(args, r.decode_artifact(plan_bytes), before, after, fresh)
    r.require(r.integer(receipt["newly_committed_fill_count"], 0, v.MAX_FILLS,
                        "new committed fill count") == count, "new committed fill count mismatch")
    # The offline reviewer cannot establish that stdout came from the native
    # binary or that the database is still unchanged.
    return {
        "review_version": REVIEW_VERSION,
        "selection": selection,
        "receipt_sha256": args.receipt_sha256,
        "fresh_history_sha256": fresh_args.audit_sha256,
        "committed_inspection_sha256": receipt["committed_inspection_sha256"],
        "newly_committed_fill_count": count,
        "local_commit_receipt_consistency_verified": True,
        "database_commit_independently_verified": False,
        "exchange_provenance_verified": False,
        "original_owner_inspection_required": True,
        **dict.fromkeys(DENIED, False),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="operation", required=True)
    rehearsal.selection_arguments(actions.add_parser("select"))
    verify_parser = actions.add_parser("verify")
    rehearsal.selection_arguments(verify_parser)
    for key in ("receipt", "receipt-sha256"):
        verify_parser.add_argument("--" + key, required=True)
    verify_parser.add_argument("--receipt-exit-code", type=int, required=True)
    args = parser.parse_args()
    try:
        inputs = [r.read_pinned_bytes(getattr(args, key), getattr(args, key + "_sha256"),
                                      private=True) for key in ("plan", "inspection", "audit")]
        if args.operation == "select":
            result = selected(args, *inputs)
        else:
            receipt = r.read_pinned_bytes(args.receipt, args.receipt_sha256, private=True)
            result = verify(args, *inputs, receipt)
        raw = storage.encoded(result)
    except (r.Refusal, ArithmeticError, TypeError, KeyError, ValueError) as error:
        detail = str(error) if isinstance(error, r.Refusal) else "invalid terminal evidence"
        print("Terminal recovery review refused: " + detail, file=sys.stderr)
        return 1
    sys.stdout.buffer.write(raw)
    return 0


if __name__ == "__main__":
    sys.exit(main())
