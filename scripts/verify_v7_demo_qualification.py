#!/usr/bin/env python3
"""Offline consistency review of independently pinned V7 Demo receipts.

No network, credentials, database access, execution or restart. A passing
review is not independent authentication of the origin of the input bytes.
"""
import argparse
import hashlib
import json
import re
import sys
from decimal import Decimal, InvalidOperation
from pathlib import Path
from uuid import UUID

MAX_BYTES = 16 * 1024 * 1024
PIN = re.compile(r"[0-9a-f]{64}")
IDENTITY_KEYS = ("product", "schema", "owner_sha256", "strategy_sha256",
                 "runtime_database_sha256", "plan_sha256")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def object_pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON field")
        result[key] = value
    return result


def load(path, expected):
    require(PIN.fullmatch(expected), "invalid independent SHA-256 pin")
    with Path(path).open("rb") as file:
        data = file.read(MAX_BYTES + 1)
    require(0 < len(data) <= MAX_BYTES, "receipt size refused")
    require(hashlib.sha256(data).hexdigest() == expected, "receipt digest mismatch")
    result = json.loads(data, object_pairs_hook=object_pairs)
    require(isinstance(result, dict), "receipt must be an object")
    return result


def amount(value):
    require(isinstance(value, str), "expected exact Decimal string")
    result = Decimal(value)
    require(result.is_finite(), "nonfinite amount")
    return result


def count(value):
    require(type(value) is int and value >= 0, "invalid count")
    return value


def digest(value):
    require(isinstance(value, str) and PIN.fullmatch(value), "invalid digest")
    return value


def identity(value):
    result = {key: value[key] for key in IDENTITY_KEYS}
    require(result["product"] == "binance-usdm-demo", "wrong product")
    require(isinstance(result["schema"], str) and result["schema"], "missing schema")
    for key in IDENTITY_KEYS[2:]:
        digest(result[key])
    return result


def audit(value):
    require(value["action"] == "audit-v7-runtime", "wrong audit action")
    require(value["latest_checkpoint_verified"] is True
            and value["bounded_current_account_reconciled"] is True,
            "latest checkpoint or authenticated reconciliation missing")
    require(value["resume_authorized"] is False
            and value["automatic_restart_allowed"] is False
            and value["owner_marker_changed"] is False,
            "audit claims unexpected authority")
    seq = count(value["checkpoint_sequence"])
    require(seq > 0, "empty checkpoint chain")
    head = digest(value["checkpoint_sha256"])
    local = value["local"]
    require(local["checkpoint_prefix_verified"] is True
            and local["pending_order"] is False
            and local["resume_authorized"] is False
            and count(local["durable_suffix_orders"]) == 0
            and count(local["durable_suffix_funding"]) == 0
            and count(value["remote_funding_suffix"]) == 0,
            "unresolved checkpoint, order or funding suffix")
    funding = value["authenticated"]
    known = funding["known_order_audit"]
    snapshot = known["local_snapshot"]
    original = identity(snapshot["identity"])
    epoch = count(snapshot["epoch"])
    session = str(UUID(snapshot["session_id"]))
    require(epoch > 0 and UUID(session).int != 0
            and snapshot["phase"] == "execution_unresolved"
            and snapshot["pending_order"] is None,
            "original armed owner missing")
    require(known["epoch"] == epoch and known["session_id"] == session,
            "audit epoch/session mismatch")
    require(known["authenticated_known_order_and_account_audit_completed"] is True
            and count(known["remote_projection"]["uncommitted_fill_count"]) == 0
            and funding["bounded_funding_wallet_reconciled"] is True,
            "missing authenticated account evidence")
    wallet, position = amount(local["current_wallet_usdt"]), amount(local["current_position"])
    require(wallet >= 0 and wallet == amount(funding["wallet_after_funding_usdt"])
            and position == amount(funding["signed_position"])
            == amount(snapshot["signed_quantity"]),
            "wallet or position disagreement")
    history = value["bounded_history"]
    start, first, second = (count(history[k]) for k in
                           ("start_ms", "first_end_ms", "second_end_ms"))
    require(0 < start <= first <= second and second - start < 48 * 3600 * 1000,
            "history outside 48-hour qualified window")
    orders = snapshot["orders"]
    require(isinstance(orders, list) and 0 < len(orders) <= 20
            and count(history["order_count"]) == len(orders)
            and len(known["remote_known_orders"]) == len(orders),
            "order history count mismatch")
    order_ids, trade_ids = set(), set()
    net = Decimal(0)
    for order, remote in zip(orders, known["remote_known_orders"]):
        oid = str(UUID(order["client_order_id"]))
        eid = str(order["exchange_order_id"])
        require(oid not in order_ids and UUID(oid).int != 0
                and eid.isdigit() and int(eid) > 0
                and remote["client_order_id"] == oid
                and str(remote["exchange_order_id"]) == eid
                and remote["uncommitted_suffix"] == []
                and remote["status"] == order["status"] in ("Filled", "Cancelled")
                and order["submission"] == "Accepted"
                and order["order_type"] == "Market"
                and order["side"] in ("Buy", "Sell"), "invalid terminal order")
        order_ids.add(oid)
        filled = amount(order["filled_quantity"])
        require(0 <= filled <= amount(order["quantity"])
                and filled == amount(remote["executed_quantity"]), "fill quantity mismatch")
        total = Decimal(0)
        for fill in order["fills"]:
            tid = count(fill["exchange_trade_id"])
            quantity = amount(fill["quantity"])
            require(tid > 0 and tid not in trade_ids and quantity > 0
                    and start <= count(fill["filled_at_ms"]) <= second
                    and amount(fill["price"]) > 0 and amount(fill["fee_usdt"]) >= 0,
                    "invalid committed trade")
            trade_ids.add(tid)
            total += quantity
        require(total == filled, "durable fill total mismatch")
        signed = filled if order["side"] == "Buy" else -filled
        if order["reduce_only"] is True:
            require(net * signed <= 0 and abs(signed) <= abs(net),
                    "invalid reduce-only transition")
        else:
            require(order["reduce_only"] is False and net == 0,
                    "unexpected nonflat opening")
        net += signed
    require(net == position and count(history["trade_count"]) == len(trade_ids),
            "reconstructed position or trade count mismatch")
    require(count(history["funding_count"]) == len(funding["funding_payments"])
            == len(snapshot.get("v7_funding", [])), "funding count mismatch")
    return {"identity": original, "epoch": epoch, "session": session, "sequence": seq,
            "head": head, "wallet": wallet, "position": position, "orders": orders,
            "funding": snapshot.get("v7_funding", []), "end_ms": second,
            "trade_count": len(trade_ids)}


def verify(before, restart, after):
    a, b = audit(before), audit(after)
    require(a["identity"] == b["identity"] == identity(restart["identity"]),
            "owner, plan or runtime database changed")
    require((a["epoch"], a["session"]) == (b["epoch"], b["session"])
            == (restart["resumed_original_epoch"], restart["resumed_original_session"]),
            "restart changed original epoch/session")
    require(restart["action"] == "resume-v7"
            and restart["selected_checkpoint_sequence"] == a["sequence"]
            and restart["selected_checkpoint_sha256"] == a["head"]
            and amount(restart["confirmed_signed_position"]) == a["position"],
            "restart did not select audited checkpoint")
    require(a["position"] != 0 and b["position"] == 0,
            "need actual nonflat restart followed by reconciled flat state")
    require(b["sequence"] > a["sequence"] and b["end_ms"] >= a["end_ms"]
            and b["orders"][:len(a["orders"])] == a["orders"]
            and b["funding"][:len(a["funding"])] == a["funding"],
            "checkpoint or original journal continuity failed")
    suffix = b["orders"][len(a["orders"]):]
    require(suffix and all(o["reduce_only"] is True for o in suffix)
            and b["trade_count"] > a["trade_count"], "no actual settled reducing suffix")
    counts = restart["counts"]
    require(restart["strategy_execution_enabled"] is True
            and restart["callback_error"] is None
            and restart["stop_reason"] in ("requested", "duration", "order_limit", "market_limit")
            and restart["last_local_snapshot"]["pending_order"] is None
            and amount(restart["last_local_snapshot"]["position_quantity"]) == b["position"]
            and count(counts["uncertain_acknowledgments"]) == 0
            and count(counts["dispatch_attempts"]) == len(suffix)
            and count(counts["terminal_receipts"]) == len(suffix)
            and count(counts["terminal_notifications"]) == len(suffix),
            "restart run lacks complete terminal evidence")
    return {"receipt_consistency_verified": True, "product": "binance-usdm-demo",
            "owner_sha256": a["identity"]["owner_sha256"], "epoch": a["epoch"],
            "session_id": a["session"], "nonflat_restart_position": str(a["position"]),
            "final_position": str(b["position"]), "terminal_order_suffix": len(suffix),
            "committed_trades": b["trade_count"], "funding_payments": len(b["funding"]),
            "authenticated_evidence_provenance_independently_verified": False,
            "actual_testnet_qualification_claimed": False, "resume_authorized": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("before", "restart", "after"):
        parser.add_argument("--" + name, required=True)
        parser.add_argument("--" + name + "-sha256", required=True)
    args = parser.parse_args()
    try:
        receipts = [load(getattr(args, name), getattr(args, name + "_sha256"))
                    for name in ("before", "restart", "after")]
        print(json.dumps(verify(*receipts), indent=2, sort_keys=True))
    except (OSError, ValueError, KeyError, TypeError, InvalidOperation, AttributeError) as exc:
        print("V7 qualification evidence refused: " + str(exc), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
