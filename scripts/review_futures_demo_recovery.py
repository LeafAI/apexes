#!/usr/bin/env python3
"""Review independently pinned native Futures demo recovery evidence offline.

This is a consistency check, not proof of provenance, exchange completeness,
or permission to change the owner, write fills, place orders, or resume.
"""
import argparse
import json
import re
import sys
import uuid
from decimal import Decimal, localcontext

import review_futures_demo_operator as r

VERSION = "apexes-futures-demo-recovery-review-v1"
LOCAL_VERSION = "apexes-futures-demo-native-recovery-v1"
AUDIT_VERSION = "apexes-futures-demo-authenticated-recovery-v1"
MAX_ORDERS = 20
MAX_FILLS = 10_000
I64 = 2**63 - 1
AUTHORITY = set("""
owner_marker_changed ownership_reserved strategy_execution_enabled
authenticated_demo_qualification_claimed ownership_release_authorized
resume_authorized automatic_restart_allowed
""".split())
LOCAL_FIELDS = AUTHORITY | set("""
recovery_report_version action identity phase epoch session_id signed_quantity
realized_pnl_usdt fees_usdt pending_order orders startup_baseline
database_snapshot_only exchange_verified
""".split())
AUDIT_FIELDS = AUTHORITY | set("""
audit_report_version action local_snapshot epoch session_id remote_known_orders
pending_client_order remote_projection observed_account
wallet_baseline_arithmetic_agrees expected_wallet_usdt
authenticated_known_order_and_account_audit_completed
complete_exchange_history_verified atomic_exchange_snapshot_verified
uncommitted_suffix_written
""".split())
ORDER_FIELDS = set("""
client_order_id exchange_order_id status submission side order_type quantity
price filled_quantity reduce_only created_at_ms updated_at_ms fills
""".split())
REMOTE_FIELDS = set("""
client_order_id exchange_order_id status executed_quantity updated_at_ms
uncommitted_suffix
""".split())
TRADE_FIELDS = set("""
exchange_trade_id quantity price fee_usdt realized_pnl_usdt filled_at_ms
""".split())
IDENTITY_FIELDS = {
    "product", "schema", "owner_sha256", "strategy_sha256",
    "migration_database_sha256", "runtime_database_sha256",
}
TERMINAL = {"Filled", "Cancelled"}


def identifier(value, field):
    r.require(type(value) is str, field)
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError):
        raise r.Refusal(field) from None
    r.require(parsed.int != 0 and str(parsed) == value, field)
    return value


def amount(value, field, minimum=None):
    # Rust Decimal preserves trailing zeroes in these report fields.
    result = r.exact_decimal(value, field, canonical=False)
    r.require(minimum is None or result >= minimum, field)
    return result


def positive(value, field):
    result = amount(value, field)
    r.require(result > 0, field)
    return result


def sequence(value, maximum, field):
    r.require(type(value) is list and len(value) <= maximum, field)
    return value


def flags(obj, true, false):
    for key in true:
        r.require(obj[key] is True, key)
    for key in false:
        r.require(obj[key] is False, key)


def exact_equal(left, right):
    # Python equality treats booleans as integers. Compare JSON types too.
    try:
        return json.dumps(left, sort_keys=True) == json.dumps(right, sort_keys=True)
    except (RecursionError, ValueError):
        raise r.Refusal("snapshot comparison refused") from None


def timestamp(value, field):
    return r.integer(value, 1, I64, field)


def bounded_decimal(value, field):
    # Refuse any result outside the exact representable Rust Decimal range.
    normalized = value.normalize()
    digits = int("".join(map(str, normalized.as_tuple().digits)))
    exponent = normalized.as_tuple().exponent
    r.require(exponent >= -28 and digits * 10**max(exponent, 0) <= 2**96 - 1,
              field)
    return value


def check_quantity(status, filled, qty):
    valid = {
        "New": filled == 0,
        "PartiallyFilled": 0 < filled < qty,
        "Filled": filled == qty,
        "Cancelled": 0 <= filled < qty,
    }
    r.require(valid.get(status, False), "order status and quantity")


def selected_plan(args, plan_bytes):
    r.require(args.product == r.PRODUCT, "selected product")
    for key in ("plan_sha256", "owner_sha256", "runtime_database_sha256"):
        r.digest(getattr(args, key), "selected " + key)
    r.require(r.sha(plan_bytes) == args.plan_sha256, "selected plan bytes")
    plan = r.decode_artifact(plan_bytes)
    r.validate_plan(plan)
    r.require(plan["owner_sha256"] == args.owner_sha256, "selected owner")
    r.require(plan["runtime_database_sha256"] == args.runtime_database_sha256,
              "selected runtime database")
    r.integer(args.epoch, 1, I64, "selected epoch")
    identifier(args.session_id, "selected session")
    return plan


def validate_local(args, plan, local):
    r.keys(local, LOCAL_FIELDS, "local snapshot fields")
    r.require(local["recovery_report_version"] == LOCAL_VERSION and
              local["action"] == "inspect-recovery" and
              local["phase"] == "execution_unresolved", "original unresolved snapshot")
    expected = {key: plan[key] for key in IDENTITY_FIELDS}
    expected["plan_sha256"] = args.plan_sha256
    r.require(exact_equal(local["identity"], expected), "original identity")
    r.integer(local["epoch"], 1, I64, "local epoch")
    r.require(local["epoch"] == args.epoch and
              local["session_id"] == args.session_id, "original epoch/session")
    flags(local, {"database_snapshot_only"}, AUTHORITY | {"exchange_verified"})
    baseline = local["startup_baseline"]
    if baseline is not None:
        r.keys(baseline, {"owner_sha256", "epoch", "session_id", "wallet_usdt",
                          "available_usdt", "observed_at_ms"}, "startup baseline fields")
        r.integer(baseline["epoch"], 1, I64, "baseline epoch")
        r.require(baseline["owner_sha256"] == args.owner_sha256 and
                  baseline["epoch"] == args.epoch and
                  baseline["session_id"] == args.session_id, "startup baseline identity")
        wallet = amount(baseline["wallet_usdt"], "startup wallet", 0)
        available = amount(baseline["available_usdt"], "startup available", 0)
        r.require(available <= wallet, "startup balance")
        timestamp(baseline["observed_at_ms"], "startup time")


class Projection:
    def __init__(self):
        self.position = self.pnl = self.fees = Decimal(0)
        self.last_id = self.last_time = None
        self.count = 0

    def begin(self, side, reducing, qty):
        opposite = (self.position > 0 and side == "Sell" or
                    self.position < 0 and side == "Buy")
        r.require((reducing and opposite and qty <= abs(self.position)) or
                  (not reducing and not opposite), "reduce-only order scope")

    def trade(self, trade, order, remote_time=None):
        qty = positive(trade["quantity"], "fill quantity")
        price = positive(trade["price"], "fill price")
        fee = amount(trade["fee_usdt"], "fill fee", 0)
        pnl = amount(trade["realized_pnl_usdt"], "fill realized PnL")
        trade_id = r.integer(trade["exchange_trade_id"], 1, I64, "trade identity")
        at = timestamp(trade["filled_at_ms"], "fill time")
        self.count += 1
        r.require(self.count <= MAX_FILLS, "fill count bound")
        r.require(self.last_id is None or trade_id > self.last_id, "trade identity order")
        r.require(self.last_time is None or at >= self.last_time, "trade chronology")
        r.require(at >= order["created_at_ms"] - 2000, "fill before order")
        ceiling = order["updated_at_ms"] + 2000 if remote_time is None else remote_time
        r.require(at <= ceiling, "fill after observation")
        if order["price"] is not None:
            limit = positive(order["price"], "order price")
            r.require(price <= limit if order["side"] == "Buy" else price >= limit,
                      "limit fill price")
        reducing = order["reduce_only"]
        r.require(reducing or pnl == 0, "opening realized PnL")
        r.require(not reducing or qty <= abs(self.position), "reduce-only fill scope")
        signed = qty if order["side"] == "Buy" else -qty
        self.position = bounded_decimal(self.position + signed, "position overflow")
        self.pnl = bounded_decimal(self.pnl + pnl, "PnL overflow")
        self.fees = bounded_decimal(self.fees + fee, "fee overflow")
        self.last_id, self.last_time = trade_id, at
        return qty

    def matches(self, value):
        r.require(self.position == amount(value["signed_quantity"], "reported position")
                  and self.pnl == amount(value["realized_pnl_usdt"], "reported PnL")
                  and self.fees == amount(value["fees_usdt"], "reported fees", 0),
                  "projection mismatch")


def project(local, remote_orders):
    orders = sequence(local["orders"], MAX_ORDERS, "local order count")
    remote_orders = sequence(remote_orders, MAX_ORDERS, "remote order count")
    r.require(len(orders) == len(remote_orders), "known order count")
    local_p, remote_p = Projection(), Projection()
    order_ids, local_exchanges, remote_exchanges, fill_ids = set(), set(), set(), set()
    pending = last_order_time = None
    missing = 0
    for order, remote in zip(orders, remote_orders):
        r.keys(order, ORDER_FIELDS, "durable order fields")
        r.keys(remote, REMOTE_FIELDS, "remote order fields")
        order_id = identifier(order["client_order_id"], "client order identity")
        r.require(order_id not in order_ids and pending is None, "durable order sequence")
        order_ids.add(order_id)
        r.require(remote["client_order_id"] == order_id, "remote client order identity")
        created = timestamp(order["created_at_ms"], "order creation")
        updated = timestamp(order["updated_at_ms"], "order update")
        remote_updated = timestamp(remote["updated_at_ms"], "remote update")
        r.require(created <= updated and
                  (last_order_time is None or created >= last_order_time - 2000),
                  "order chronology")
        r.require(remote_updated >= created - 2000, "remote order chronology")
        last_order_time = updated
        baseline = local["startup_baseline"]
        r.require(baseline is None or created >= baseline["observed_at_ms"],
                  "order predates startup baseline")
        side = r.enum(order["side"], {"Buy", "Sell"}, "order side")
        kind = r.enum(order["order_type"], {"Market", "Limit"}, "order type")
        if kind == "Market":
            r.require(order["price"] is None, "market price")
        else:
            positive(order["price"], "limit price")
        reducing = r.boolean(order["reduce_only"], "reduce-only")
        qty = positive(order["quantity"], "order quantity")
        filled = amount(order["filled_quantity"], "local filled quantity", 0)
        status = r.enum(order["status"], TERMINAL | {"New", "PartiallyFilled"},
                        "local order status")
        check_quantity(status, filled, qty)
        submission = r.enum(order["submission"], {"Submitting", "Uncertain", "Accepted"},
                            "submission state")
        exchange = order["exchange_order_id"]
        if exchange is None:
            r.require(submission != "Accepted" and status == "New", "unaccepted order")
        else:
            r.require(type(exchange) is str and re.fullmatch(r"[1-9][0-9]{0,18}", exchange)
                      and int(exchange) <= I64 and submission == "Accepted",
                      "durable exchange identity")
            r.require(exchange not in local_exchanges, "duplicate durable exchange order")
            local_exchanges.add(exchange)
        if status not in TERMINAL:
            pending = order_id
        remote_id = r.integer(remote["exchange_order_id"], 1, I64, "remote exchange identity")
        r.require(remote_id not in remote_exchanges and
                  (exchange is None or exchange == str(remote_id)), "remote exchange identity")
        remote_exchanges.add(remote_id)
        remote_status = r.enum(remote["status"], TERMINAL, "remote terminal status")
        executed = amount(remote["executed_quantity"], "remote executed quantity", 0)
        check_quantity(remote_status, executed, qty)
        suffix = sequence(remote["uncommitted_suffix"], 999, "uncommitted fill suffix")
        r.require(executed >= filled and
                  (status not in TERMINAL or (status == remote_status and not suffix)),
                  "terminal durable history")
        local_p.begin(side, reducing, qty)
        remote_p.begin(side, reducing, qty)
        local_total = remote_total = Decimal(0)
        prefix = sequence(order["fills"], 999, "durable fill prefix")
        r.require(len(prefix) + len(suffix) < 1000, "per-order fill bound")
        for trade in prefix:
            r.keys(trade, TRADE_FIELDS | {"fill_id"}, "durable fill fields")
            fid = identifier(trade["fill_id"], "durable fill identity")
            r.require(fid not in fill_ids, "duplicate durable fill")
            fill_ids.add(fid)
            local_total += local_p.trade(trade, order)
            remote_total += remote_p.trade(trade, order, remote_updated)
        for trade in suffix:
            r.keys(trade, TRADE_FIELDS, "remote fill fields")
            remote_total += remote_p.trade(trade, order, remote_updated)
        r.require(local_total == filled and remote_total == executed, "order fill totals")
        missing += len(suffix)
    r.require(local["pending_order"] == pending, "local pending identity")
    local_p.matches(local)
    return remote_p, missing


def review(args, plan_bytes, local_bytes, audit_bytes):
    plan = selected_plan(args, plan_bytes)
    for key, content in (("inspection_sha256", local_bytes), ("audit_sha256", audit_bytes)):
        r.digest(getattr(args, key), "selected " + key)
        r.require(r.sha(content) == getattr(args, key), "selected " + key + " bytes")
    for key in ("inspection_exit_code", "audit_exit_code"):
        r.integer(getattr(args, key), 0, 0, key)
    local, audit = r.decode_artifact(local_bytes), r.decode_artifact(audit_bytes)
    validate_local(args, plan, local)
    r.keys(audit, AUDIT_FIELDS, "audit fields")
    r.require(audit["audit_report_version"] == AUDIT_VERSION and
              audit["action"] == "audit-recovery", "authenticated audit version/action")
    r.integer(audit["epoch"], 1, I64, "audit epoch")
    r.require(audit["epoch"] == args.epoch and audit["session_id"] == args.session_id and
              exact_equal(audit["local_snapshot"], local), "audit original snapshot")
    flags(audit, {"authenticated_known_order_and_account_audit_completed"},
          AUTHORITY | {"complete_exchange_history_verified", "atomic_exchange_snapshot_verified",
                       "uncommitted_suffix_written"})
    r.require(audit["pending_client_order"] == local["pending_order"], "audit pending identity")
    with localcontext() as context:
        context.prec = 100
        projection, missing = project(local, audit["remote_known_orders"])
        reported = r.keys(audit["remote_projection"], {
            "signed_quantity", "realized_pnl_usdt", "fees_usdt", "uncommitted_fill_count",
        }, "remote projection fields")
        projection.matches(reported)
        r.integer(reported["uncommitted_fill_count"], 0, MAX_FILLS, "reported suffix count")
        r.require(reported["uncommitted_fill_count"] == missing, "suffix count mismatch")
        account = r.keys(audit["observed_account"], {
            "wallet_usdt", "available_usdt", "position_quantity", "isolated_wallet",
        }, "observed account fields")
        wallet = amount(account["wallet_usdt"], "observed wallet", 0)
        amount(account["available_usdt"], "observed available", 0)
        isolated = amount(account["isolated_wallet"], "observed isolated wallet", 0)
        r.require(amount(account["position_quantity"], "observed position") == projection.position,
                  "observed position mismatch")
        r.require((plan["margin_mode"] != "cross" and projection.position != 0) or isolated == 0,
                  "observed isolated wallet scope")
        baseline = local["startup_baseline"]
        if baseline is None:
            r.require(audit["expected_wallet_usdt"] is None and
                      audit["wallet_baseline_arithmetic_agrees"] is False, "absent wallet baseline")
        else:
            expected = bounded_decimal(amount(baseline["wallet_usdt"], "startup wallet")
                                       + projection.pnl, "wallet overflow")
            expected = bounded_decimal(expected - projection.fees, "wallet overflow")
            r.require(expected >= 0 and wallet == expected and
                      amount(audit["expected_wallet_usdt"], "expected wallet", 0) == expected and
                      audit["wallet_baseline_arithmetic_agrees"] is True, "wallet baseline mismatch")
    return {
        "review_version": VERSION, "product": r.PRODUCT,
        "plan_sha256": args.plan_sha256, "inspection_sha256": args.inspection_sha256,
        "audit_sha256": args.audit_sha256, "owner_sha256": args.owner_sha256,
        "runtime_database_sha256": args.runtime_database_sha256,
        "epoch": args.epoch, "session_id": args.session_id,
        "local_consistency_only": True, "known_order_count": len(local["orders"]),
        "uncommitted_fill_count": missing, "wallet_baseline_arithmetic_agrees": baseline is not None,
        "exchange_provenance_verified": False, "complete_exchange_history_verified": False,
        "atomic_exchange_snapshot_verified": False, "uncommitted_suffix_written": False,
        **dict.fromkeys(AUTHORITY, False),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("plan", "inspection", "audit"):
        parser.add_argument("--" + key, required=True)
        parser.add_argument("--" + key + "-sha256", required=True)
    for key in ("product", "owner-sha256", "runtime-database-sha256", "session-id"):
        parser.add_argument("--" + key, required=True)
    for key in ("epoch", "inspection-exit-code", "audit-exit-code"):
        parser.add_argument("--" + key, required=True, type=int)
    args = parser.parse_args()
    try:
        contents = [r.read_pinned_bytes(getattr(args, key), getattr(args, key + "_sha256"),
                                        private=True)
                    for key in ("plan", "inspection", "audit")]
        result = review(args, *contents)
    except r.Refusal as error:
        print("Recovery review refused: " + str(error), file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
