#!/usr/bin/env python3
"""Reconstruct a proposed terminal journal transition from pinned history evidence.

Offline only. No exchange request, database write, fill UUID assignment, lease,
owner release or execution authority. Retain output privately.
"""
import argparse
from decimal import Decimal, localcontext
import sys

import bundle_futures_demo_evidence as storage
import review_futures_demo_operator as r
import review_futures_demo_recovery as v

VERSION = "apexes-futures-demo-recovery-rehearsal-v1"
# Match the PostgreSQL numeric(38,10) columns, not the unconstrained PnL column.
MAX_DB_ABS = Decimal(10) ** 28
# PostgreSQL accepts a broader timestamp range than this application needs.
# Restrict this offline rehearsal to positive, interoperable UTC milliseconds.
MAX_TIME = 253402300799999
DENIED = v.NON_AUTHORITY | {
    "exchange_provenance_verified", "database_transition_executed",
    "recovery_finalization_authorized", "fill_identifiers_allocated",
}


def canonical(value):
    if not value:
        return "0"
    return format(value.normalize(), "f")


def db_amount(raw, field):
    value = v.amount(raw, field)
    r.require(abs(value) < MAX_DB_ABS and value.normalize().as_tuple().exponent >= -10,
              field + " not exactly representable in journal")
    return value


def journal_time(value, field):
    return r.integer(value, 1, MAX_TIME, field)


def inspect_order(order, remote):
    """Validate extra storage constraints beyond read-only evidence consistency."""
    for key in ("quantity", "filled_quantity"):
        db_amount(order[key], key)
    if order["price"] is not None:
        db_amount(order["price"], "limit price")
    for key in ("created_at_ms", "updated_at_ms"):
        journal_time(order[key], key)
    updated = journal_time(remote["updated_at_ms"], "remote update")
    r.require(updated >= order["updated_at_ms"] - 2000,
              "remote update regresses durable journal")
    db_amount(remote["executed_quantity"], "terminal quantity")
    for fill in order["fills"] + remote["uncommitted_suffix"]:
        for key in ("quantity", "price", "fee_usdt"):
            db_amount(fill[key], "fill " + key)
        journal_time(fill["filled_at_ms"], "fill timestamp")
    return updated


def values(projection):
    return {
        "signed_quantity": canonical(projection.position),
        "realized_pnl_usdt": canonical(projection.pnl),
        "fees_usdt": canonical(projection.fees),
        "trade_count": projection.count,
    }


def replay(args, plan_bytes, local_bytes, audit_bytes):
    # Recompute the complete nested known-order, income and history review.
    # Never consume an operator-supplied summary or adopt embedded pins.
    result = v.review(args, plan_bytes, local_bytes, audit_bytes)
    r.require(result.get("audit_scope") == "audit-recovery-history",
              "complete bounded history receipt required")
    local = r.decode_artifact(local_bytes)
    history = r.decode_artifact(audit_bytes)
    known = history["income_audit"]["known_order_audit"]
    before, after = v.Projection(), v.Projection()
    transition = None
    retained_orders = 0
    with localcontext() as context:
        context.prec = 100
        for order, remote, trades in v.owned_trades(local, known):
            updated = inspect_order(order, remote)
            qty = v.positive(order["quantity"], "order quantity")
            for projection in (before, after):
                projection.begin(order["side"], order["reduce_only"], qty)
            for trade in order["fills"]:
                before.trade(trade, order)
                after.trade(trade, order, updated)
            suffix = remote["uncommitted_suffix"]
            for trade in suffix:
                after.trade(trade, order, updated)
            if order["status"] in v.TERMINAL:
                # Preserve the exact durable terminal row, even if an exchange
                # observation was timestamped later. No historical rewrite.
                retained_orders += 1
                continue
            r.require(transition is None and local["pending_order"] == order["client_order_id"],
                      "one original pending order required")
            # An accepted-but-working order can become terminal with no new
            # fills. A previously unaccepted zero-fill cancellation also needs
            # an identity and terminal delivery sequence, not a fabricated fill.
            transition = {
                "client_order_id": order["client_order_id"],
                "expected_order_sha256": r.sha(storage.encoded(order)),
                "expected_status": order["status"],
                "expected_submission": order["submission"],
                "expected_exchange_order_id": order["exchange_order_id"],
                "expected_filled_quantity": order["filled_quantity"],
                "expected_updated_at_ms": order["updated_at_ms"],
                "proposed_exchange_order_id": str(remote["exchange_order_id"]),
                "proposed_status": remote["status"],
                "proposed_submission": "Accepted",
                "proposed_filled_quantity": remote["executed_quantity"],
                "proposed_updated_at_ms": max(order["updated_at_ms"], updated),
                "terminal_sequence_required": True,
                "committed_prefix_count": len(order["fills"]),
                "proposed_suffix_count": len(suffix),
                # Bind exact selected preimages; no raw order/fill payload in
                # the report, no generated database identity or SQL.
                "proposed_suffix_sha256": r.sha(storage.encoded(suffix)),
            }
        before.matches(local)
        after.matches(known["remote_projection"])
        r.require(after.count - before.count == result["uncommitted_fill_count"],
                  "rehearsal suffix count")
        r.require((transition is None) == (local["pending_order"] is None),
                  "original pending marker")
        r.require(retained_orders + int(transition is not None) == len(local["orders"]),
                  "terminal order count")
        delta = {
            "signed_quantity": canonical(v.bounded_decimal(after.position - before.position,
                                                           "position delta overflow")),
            "realized_pnl_usdt": canonical(v.bounded_decimal(after.pnl - before.pnl,
                                                            "PnL delta overflow")),
            "fees_usdt": canonical(v.bounded_decimal(after.fees - before.fees,
                                                     "fee delta overflow")),
            "trade_count": after.count - before.count,
        }
        disposition = "terminal_flat_projection" if after.position == 0 else "terminal_nonflat_projection"
        return {
            "rehearsal_version": VERSION,
            "selection": {key: result[key] for key in (
                "product", "plan_sha256", "inspection_sha256", "audit_sha256",
                "owner_sha256", "runtime_database_sha256", "epoch", "session_id")},
            "review_sha256": r.sha(storage.encoded(result)),
            "audit_scope": result["audit_scope"],
            "original_phase": local["phase"],
            "projected_phase": local["phase"],
            "original_terminal_order_count": retained_orders,
            "projected_terminal_order_count": len(local["orders"]),
            "pending_order_transition": transition,
            "durable_projection": values(before),
            "hypothetical_projection": values(after),
            "hypothetical_delta": delta,
            "disposition": disposition,
            "projected_pending_order": None,
            "offline_rehearsal_only": True,
            "fresh_authenticated_reconciliation_required": True,
            "original_owner_inspection_required": True,
            **dict.fromkeys(DENIED, False),
        }


def selection_arguments(parser):
    for name in ("plan", "inspection", "audit"):
        parser.add_argument("--" + name, required=True)
        parser.add_argument("--" + name + "-sha256", required=True)
    for name in ("product", "owner-sha256", "runtime-database-sha256", "session-id"):
        parser.add_argument("--" + name, required=True)
    for name in ("epoch", "inspection-exit-code", "audit-exit-code"):
        parser.add_argument("--" + name, required=True, type=int)


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    actions = root.add_subparsers(dest="operation", required=True)
    selection_arguments(actions.add_parser("rehearse", help="reconstruct a hypothetical transition"))
    verify = actions.add_parser("verify", help="reconstruct an independently pinned rehearsal")
    selection_arguments(verify)
    verify.add_argument("--rehearsal", required=True)
    verify.add_argument("--rehearsal-sha256", required=True)
    return root


def main():
    args = parser().parse_args()
    try:
        inputs = [r.read_pinned_bytes(getattr(args, key), getattr(args, key + "_sha256"),
                                      private=True) for key in ("plan", "inspection", "audit")]
        raw = storage.encoded(replay(args, *inputs))
        r.require(0 < len(raw) <= r.MAX_BYTES, "rehearsal size")
        if args.operation == "verify":
            original = r.read_pinned_bytes(args.rehearsal, args.rehearsal_sha256, private=True)
            r.require(original == raw, "rehearsal differs from independently reconstructed result")
    except (r.Refusal, ArithmeticError) as error:
        # Do not leak exception details from unexpected decimal failures.
        detail = str(error) if isinstance(error, r.Refusal) else "exact arithmetic refused"
        print("Recovery rehearsal refused: " + detail, file=sys.stderr)
        return 1
    sys.stdout.buffer.write(raw)
    return 0


if __name__ == "__main__":
    sys.exit(main())
