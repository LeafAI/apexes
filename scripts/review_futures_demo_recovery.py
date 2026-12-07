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
INCOME_VERSION = "apexes-futures-demo-income-audit-v1"
HISTORY_VERSION = "apexes-futures-demo-history-audit-v1"
SCOPED_VERSION = "apexes-futures-demo-recovery-review-v2"
INCOME_WINDOW = 7 * 24 * 60 * 60 * 1000
HISTORY_WINDOW = 48 * 60 * 60 * 1000
MAX_HISTORY_ROWS = 999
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
NON_AUTHORITY = AUTHORITY | {
    "complete_exchange_history_verified", "atomic_exchange_snapshot_verified",
    "uncommitted_suffix_written",
}
INCOME_AGREEMENT = "bounded_account_wide_income_observations_agree"
HISTORY_AGREEMENT = "bounded_order_history_observations_agree"
INCOME_FIELDS = NON_AUTHORITY | {
    "income_audit_report_version", "action", "known_order_audit",
    "income_observation", INCOME_AGREEMENT,
}
HISTORY_FIELDS = NON_AUTHORITY | {
    "history_audit_report_version", "action", "income_audit",
    "order_history_observation", HISTORY_AGREEMENT,
}
HISTORY_SCOPES = {
    "regular_orders_account_wide_requested",
    "trade_and_conditional_history_selected_symbol_only",
    "income_rechecked_at_both_history_bounds",
}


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
    # The selected digest is always for the complete outer receipt, not a
    # reserialized nested report. Dispatch only after exact-byte admission.
    r.require(type(audit) is dict, "audit object")
    action = audit.get("action")
    if action == "audit-recovery-income":
        known, scope = review_income(args, plan, local, audit)
    elif action == "audit-recovery-history":
        known, scope = review_history(args, plan, local, audit)
    else:
        return review_known(args, plan, local, audit)
    return {**known, "review_version": SCOPED_VERSION,
            "audit_scope": action, "bounded_receipt_consistency": scope}


def review_known(args, plan, local, audit):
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



def window(observation, baseline, maximum, minimum_end=None):
    start = timestamp(observation["start_ms"], "observation start")
    first = timestamp(observation["first_end_ms"], "first observation end")
    second = timestamp(observation["second_end_ms"], "second observation end")
    r.require(start == baseline and start <= first <= second
              and second - start < maximum
              and (minimum_end is None or minimum_end <= first),
              "observation window")
    # Both repeated reads were reported equal, so every retained row
    # must have fit the earlier interval, not just the later one.
    return start, first


def owned_trades(local, known):
    for order, remote in zip(local["orders"], known["remote_known_orders"]):
        yield order, remote, order["fills"] + remote["uncommitted_suffix"]


def review_income(args, plan, local, audit):
    r.keys(audit, INCOME_FIELDS, "income audit fields")
    r.require(audit["income_audit_report_version"] == INCOME_VERSION and
              audit["action"] == "audit-recovery-income", "income version/action")
    flags(audit, {INCOME_AGREEMENT}, NON_AUTHORITY)
    known = audit["known_order_audit"]
    result = review_known(args, plan, local, known)
    baseline = local["startup_baseline"]
    r.require(baseline is not None and result["wallet_baseline_arithmetic_agrees"],
              "income requires original wallet baseline")
    income = r.keys(audit["income_observation"], {
        "start_ms", "first_end_ms", "second_end_ms", "rows",
        "commission_usdt", "realized_pnl_usdt",
    }, "income observation fields")
    start, end = window(income, baseline["observed_at_ms"], INCOME_WINDOW)
    expected = {}
    with localcontext() as context:
        context.prec = 100
        for _, _, trades in owned_trades(local, known):
            for trade in trades:
                tid = trade["exchange_trade_id"]
                r.require(start <= trade["filled_at_ms"] <= end, "income trade window")
                expected[(tid, "COMMISSION")] = -amount(trade["fee_usdt"], "trade fee", 0)
                expected[(tid, "REALIZED_PNL")] = amount(trade["realized_pnl_usdt"], "trade PnL")
        matched, transactions = set(), set()
        previous = None
        totals = {"COMMISSION": Decimal(0), "REALIZED_PNL": Decimal(0)}
        rows = sequence(income["rows"], MAX_HISTORY_ROWS, "income page bound")
        for row in rows:
            r.keys(row, {"income_type", "transaction_id", "exchange_trade_id",
                         "amount_usdt", "time_ms"}, "income row fields")
            kind = r.enum(row["income_type"], set(totals), "income type")
            txn = r.integer(row["transaction_id"], 1, I64, "income transaction identity")
            tid = r.integer(row["exchange_trade_id"], 1, I64, "income trade identity")
            at = timestamp(row["time_ms"], "income time")
            value = amount(row["amount_usdt"], "income amount")
            key, tx = (tid, kind), (kind, txn)
            r.require(start <= at <= end, "income row window")
            r.require(tx not in transactions and key not in matched and
                      key in expected and expected[key] == value,
                      "income row contradicts owned trades")
            r.require(previous is None or previous < tx, "income row order")
            previous = tx
            matched.add(key)
            transactions.add(tx)
            totals[kind] = bounded_decimal(totals[kind] + value, "income total overflow")
        r.require(all(value == 0 or key in matched for key, value in expected.items()),
                  "required nonzero income row missing")
        fees, pnl = -totals["COMMISSION"], totals["REALIZED_PNL"]
        projection = known["remote_projection"]
        r.require(fees == amount(income["commission_usdt"], "income commission", 0)
                  == amount(projection["fees_usdt"], "known commission", 0)
                  and pnl == amount(income["realized_pnl_usdt"], "income realized PnL")
                  == amount(projection["realized_pnl_usdt"], "known realized PnL"),
                  "income totals mismatch")
    return result, {
        "income_row_count": len(rows),
        "owned_trade_count": len(expected) // 2,
        "income_start_ms": start,
        "income_first_end_ms": end,
        "income_second_end_ms": income["second_end_ms"],
        "income_receipt_locally_consistent": True,
        "order_history_receipt_locally_consistent": False,
    }


def review_history(args, plan, local, audit):
    r.keys(audit, HISTORY_FIELDS, "history audit fields")
    r.require(audit["history_audit_report_version"] == HISTORY_VERSION and
              audit["action"] == "audit-recovery-history", "history version/action")
    flags(audit, {HISTORY_AGREEMENT}, NON_AUTHORITY)
    income = audit["income_audit"]
    result, scope = review_income(args, plan, local, income)
    known = income["known_order_audit"]
    history = r.keys(audit["order_history_observation"], {
        "start_ms", "first_end_ms", "second_end_ms", "orders",
    } | HISTORY_SCOPES, "history observation fields")
    flags(history, HISTORY_SCOPES, set())
    start, end = window(history, scope["income_start_ms"], HISTORY_WINDOW,
                        scope["income_second_end_ms"])
    orders = sequence(history["orders"], MAX_HISTORY_ROWS, "history order page bound")
    r.require(len(orders) == len(local["orders"]), "history order count")
    count = 0
    for observed, (order, remote, trades) in zip(orders, owned_trades(local, known)):
        r.keys(observed, {
            "client_order_id", "exchange_order_id", "status", "executed_quantity",
            "created_at_ms", "updated_at_ms", "exchange_trade_ids",
        }, "history order fields")
        identity = identifier(observed["client_order_id"], "history client order")
        exchange_id = r.integer(observed["exchange_order_id"], 1, I64, "history exchange order")
        status = r.enum(observed["status"], TERMINAL, "history terminal status")
        quantity = amount(observed["executed_quantity"], "history executed quantity", 0)
        created = timestamp(observed["created_at_ms"], "history order creation")
        updated = timestamp(observed["updated_at_ms"], "history order update")
        r.require(identity == order["client_order_id"] and
                  exchange_id == remote["exchange_order_id"] and status == remote["status"] and
                  quantity == amount(remote["executed_quantity"], "known executed quantity", 0) and
                  updated == remote["updated_at_ms"], "history order identity or state")
        r.require(start <= created <= updated <= end and
                  created >= order["created_at_ms"] - 2000, "history order window")
        ids = sequence(observed["exchange_trade_ids"], MAX_HISTORY_ROWS, "history trade page bound")
        for tid in ids:
            r.integer(tid, 1, I64, "history trade identity")
        r.require(ids == [trade["exchange_trade_id"] for trade in trades],
                  "history trade identities mismatch")
        count += len(ids)
        r.require(count <= MAX_HISTORY_ROWS, "history total trade page bound")
        # The venue trade timestamps are checked against its own creation
        # time as well as the independently retained durable order time.
        r.require(all(created <= trade["filled_at_ms"] <= updated for trade in trades),
                  "history order/fill chronology")
    return result, {
        **scope, "history_start_ms": start, "history_first_end_ms": end,
        "history_second_end_ms": history["second_end_ms"],
        "history_order_count": len(orders), "history_trade_count": count,
        "order_history_receipt_locally_consistent": True,
        "regular_orders_account_wide_requested_in_receipt": True,
        "trade_and_conditional_history_selected_symbol_only_in_receipt": True,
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
