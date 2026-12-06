#!/usr/bin/env python3
"""Review a selected local Futures demo operator report, never authorize recovery.

The inputs are exact, independently selected bytes and externally observed
process status. No database, credential, exchange, or network access.
"""
import argparse
import hashlib
import json
import os
import re
import stat
import sys
import uuid
from decimal import Decimal

PRODUCT = "binance-usdm-demo"
VERSION = "apexes-futures-demo-operator-v1"
MAX_BYTES = 256 * 1024
PLAN_FIELDS = set("""
product schema owner_sha256 source_sha256 strategy_sha256 configuration_sha256
credential_sha256 migration_database_sha256 runtime_database_sha256 symbol
leverage margin_mode minimum_available_usdt max_order_notional_usdt
max_position_notional_usdt fee_reserve_rate parameters strategy_execution_enabled
""".split())
IDENTITY_FIELDS = set("""
product schema owner_sha256 runtime_database_sha256 strategy_sha256 plan_sha256
market_source execution_contract
""".split())
COMMON = set("""
report_version identity strategy_execution_enabled stop_reason stop_detail
read_only_lease_released operator_recovery_required automatic_restart_allowed
authenticated_demo_qualification_claimed
""".split())
ACTIVE = COMMON | set("""
drain drain_detail cancellation callback_error callback_detail counts
last_local_snapshot exit_code
""".split())
STARTUP = COMMON | {"ownership_claimed"}
COUNT_FIELDS = set("""
market_observations market_callbacks suppressed_market_observations dispatch_attempts
abandoned_decisions uncertain_acknowledgments private_updates terminal_receipts
terminal_notifications
""".split())
SNAPSHOT_FIELDS = set("""
state pending_order verified_exchange_id cancel_attempted position_quantity durable_unresolved
""".split())
NORMAL = {"requested", "duration", "order_limit", "market_limit"}
DETAIL_REASONS = {"market_failure", "dispatch_failure", "lifecycle_failure"}
ACTIVE_REASONS = NORMAL | DETAIL_REASONS | {"private_limit", "callback_deadline"}


class Refusal(ValueError):
    """A selected artifact failed a specific local consistency check."""


def require(ok, field):
    if not ok:
        raise Refusal(field)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def digest(value, field):
    require(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value), field)
    return value


def keys(value, expected, field):
    require(type(value) is dict and set(value) == expected, field)
    return value


def integer(value, low, high, field):
    require(type(value) is int and low <= value <= high, field)
    return value


def boolean(value, field):
    require(type(value) is bool, field)
    return value


def enum(value, allowed, field):
    require(isinstance(value, str) and value in allowed, field)
    return value


def exact_decimal(value, field, canonical=True):
    require(isinstance(value, str) and len(value) <= 60 and
            re.fullmatch(r"-?(0|[1-9][0-9]*)(\.[0-9]{1,28})?", value), field)
    digits = value.lstrip("-").replace(".", "")
    require(int(digits) <= 2**96 - 1, field)
    number = Decimal(value)
    if canonical:
        require(not (number == 0 and value.startswith("-")), field)
        require("." not in value or not value.endswith("0"), field)
    return number


def pairs(entries):
    result = {}
    for key, value in entries:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def reject_constant(_):
    raise Refusal("nonfinite JSON")


def decode_artifact(data):
    try:
        require(0 < len(data) <= MAX_BYTES, "artifact size")
        return json.loads(data.decode("utf-8"), object_pairs_hook=pairs,
                          parse_constant=reject_constant)
    except (UnicodeError, json.JSONDecodeError, RecursionError, OverflowError):
        raise Refusal("artifact JSON decode failed") from None
    except ValueError as error:
        if isinstance(error, Refusal):
            raise
        raise Refusal("artifact JSON decode failed") from None


def read_pinned_bytes(path, expected, *, allow_empty=False, dir_fd=None, private=False):
    digest(expected, "selected SHA-256")
    minimum = 0 if allow_empty else 1
    try:
        flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(path, flags, dir_fd=dir_fd)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            require(stat.S_ISREG(info.st_mode), "regular artifact required")
            if private:
                require(info.st_uid == os.geteuid() and info.st_mode & 0o077 == 0
                        and info.st_nlink == 1, "private regular bundle member required")
            require(minimum <= info.st_size <= MAX_BYTES, "artifact size")
            data = stream.read(MAX_BYTES + 1)
        require(minimum <= len(data) <= MAX_BYTES, "artifact size")
        require(sha(data) == expected, "artifact SHA-256 mismatch")
        return data
    except OSError:
        raise Refusal("artifact read or JSON decode failed") from None


def load_pinned(path, expected):
    return decode_artifact(read_pinned_bytes(path, expected))


def validate_plan(plan):
    keys(plan, PLAN_FIELDS, "plan fields")
    require(plan["product"] == PRODUCT and plan["strategy_execution_enabled"] is False,
            "nontrading demo plan")
    for field in PLAN_FIELDS:
        if field.endswith("_sha256"):
            digest(plan[field], field)
    require(plan["schema"] == "apexes_futures_demo_" + plan["credential_sha256"][:40],
            "canonical owner schema")
    require(plan["migration_database_sha256"] != plan["runtime_database_sha256"],
            "database roles must differ")
    require(isinstance(plan["symbol"], str) and
            re.fullmatch(r"[A-Z0-9]{1,14}USDT", plan["symbol"]), "symbol")
    integer(plan["leverage"], 1, 5, "leverage")
    enum(plan["margin_mode"], {"isolated", "cross"}, "margin_mode")
    minimum = exact_decimal(plan["minimum_available_usdt"], "minimum balance")
    order = exact_decimal(plan["max_order_notional_usdt"], "order cap")
    position = exact_decimal(plan["max_position_notional_usdt"], "position cap")
    fee = exact_decimal(plan["fee_reserve_rate"], "fee reserve")
    require(minimum > 0 and 0 < order <= position <= 1000 and
            Decimal("0.01") <= fee <= Decimal("0.05"), "plan risk bounds")
    params = plan["parameters"]
    require(type(params) is dict and len(params) <= 32, "plan parameters")
    for key, value in params.items():
        require(re.fullmatch(r"[A-Za-z0-9_]{1,64}", key), "parameter name")
        exact_decimal(value, "parameter decimal")
    # Independent reconstruction of the current Rust domain-separated identities.
    strategy_bytes = json.dumps({
        "domain": "apexes-futures-demo-operator-v1",
        "source_sha256": plan["source_sha256"],
        "parameters": dict(sorted(params.items())),
    }, separators=(",", ":"), ensure_ascii=True).encode()
    require(sha(strategy_bytes) == plan["strategy_sha256"], "strategy identity")
    config_bytes = ":".join([
        "apexes-futures-dispatch-v1", plan["strategy_sha256"],
        plan["max_order_notional_usdt"], plan["max_position_notional_usdt"],
        plan["fee_reserve_rate"],
    ]).encode()
    require(sha(config_bytes) == plan["configuration_sha256"], "configuration identity")
    owner_bytes = "\0".join([
        "apexes:binance-usdm-demo-owner:v1", plan["credential_sha256"],
        plan["configuration_sha256"], plan["symbol"], str(plan["leverage"]),
        plan["margin_mode"], plan["minimum_available_usdt"],
    ]).encode()
    require(sha(owner_bytes) == plan["owner_sha256"], "owner identity")


def contract(args):
    result = {
        "duration_seconds": integer(args.duration_seconds, 1, 3600, "duration"),
        "drain_seconds": integer(args.drain_seconds, 1, 120, "drain duration"),
        "max_orders": integer(args.max_orders, 1, 100, "order limit"),
        "max_market_events": integer(args.max_market_events, 1, 100000, "market limit"),
        "drain_policy": enum(args.drain_policy, {"observe-only", "cancel-owned-order"},
                             "drain policy"),
        "relay_port": args.relay_port,
    }
    if args.market_source == "direct":
        require(args.relay_port is None, "direct mode forbids relay port")
    elif args.market_source == "loopback-relay":
        integer(args.relay_port, 1, 65535, "relay port")
    else:
        raise Refusal("market source")
    return result


def check_detail(value, present, field):
    if present:
        require(isinstance(value, str) and 0 < len(value) <= 4096 and
                not any(ord(c) < 32 for c in value), field)
    else:
        require(value is None, field)


def validate_startup(report):
    keys(report, STARTUP, "startup report fields")
    reason = enum(report["stop_reason"], {
        "requested_before_claim", "requested_after_claim",
        "requested_after_startup", "market_startup_failed",
        "ownership_claim_refused", "session_startup_refused",
        "execution_startup_refused",
    }, "startup stop reason")
    failures = {"market_startup_failed", "ownership_claim_refused",
                "session_startup_refused", "execution_startup_refused"}
    check_detail(report["stop_detail"], reason in failures, "startup detail")
    claimed = report["ownership_claimed"]
    released = report["read_only_lease_released"]
    if reason == "ownership_claim_refused":
        require(claimed is None, "unknown ownership claim required")
        require(not released, "release with unknown ownership")
    else:
        boolean(claimed, "ownership claimed")
        require(claimed == (reason != "requested_before_claim"), "startup claim mismatch")
        require(not released or claimed, "startup release without claim")
    if reason in {"session_startup_refused", "execution_startup_refused"}:
        require(not released, "release without confirmed shutdown")
    require(report["operator_recovery_required"] == (claimed is not False and not released),
            "startup recovery flag")
    if reason == "requested_before_claim":
        return 0, "local_not_started"
    if reason == "ownership_claim_refused":
        return 1, "local_ownership_unknown"
    if reason in failures:
        return 1, "local_startup_failure"
    return (0, "local_read_only_release") if released else (1, "local_startup_failure")


def validate_active(report, selected):
    keys(report, ACTIVE, "active report fields")
    reason = enum(report["stop_reason"], ACTIVE_REASONS, "stop reason")
    check_detail(report["stop_detail"], reason in DETAIL_REASONS, "stop detail")
    drain = enum(report["drain"], {"read_only_released", "armed_retained",
                                   "unresolved", "failed"}, "drain")
    check_detail(report["drain_detail"], drain == "failed", "drain detail")
    cancellation = enum(report["cancellation"], {"not_attempted", "already_settled",
                                                "acknowledged", "uncertain"}, "cancellation")
    if selected["drain_policy"] == "observe-only":
        require(cancellation == "not_attempted", "observe-only cancellation")
    callback = report["callback_error"]
    if callback is not None:
        enum(callback, {"lifecycle_failure", "callback_deadline"}, "callback error")
    check_detail(report["callback_detail"], callback == "lifecycle_failure", "callback detail")
    if reason in {"lifecycle_failure", "callback_deadline"}:
        require(callback == reason, "active callback failure not retained")
    c = keys(report["counts"], COUNT_FIELDS, "counter fields")
    for field in COUNT_FIELDS:
        integer(c[field], 0, 101026, field)
    require(c["market_observations"] <= selected["max_market_events"], "market observation limit")
    require(c["market_callbacks"] + c["suppressed_market_observations"]
            <= c["market_observations"], "market accounting")
    # Only one observation may fail before its callback/suppression accounting.
    gap = c["market_observations"] - c["market_callbacks"] - c["suppressed_market_observations"]
    require(gap <= 1 and (gap == 0 or reason in {"lifecycle_failure", "callback_deadline"}),
            "market accounting gap")
    # Attempts and abandoned decisions are disjoint outcomes of market callbacks.
    require(c["dispatch_attempts"] <= selected["max_orders"] and
            c["dispatch_attempts"] + c["abandoned_decisions"] <= c["market_callbacks"] and
            c["abandoned_decisions"] <= 1, "dispatch accounting")
    require(c["uncertain_acknowledgments"] <= c["dispatch_attempts"], "uncertain ACK accounting")
    require(c["terminal_notifications"] <= c["terminal_receipts"] <= c["private_updates"] and
            c["terminal_receipts"] <= c["dispatch_attempts"], "terminal accounting")
    if reason == "order_limit":
        require(c["dispatch_attempts"] == selected["max_orders"], "order limit reason")
    elif reason == "market_limit":
        require(c["market_observations"] == selected["max_market_events"], "market limit reason")
    elif reason == "private_limit":
        require(c["private_updates"] >= 100000, "private limit reason")
    if cancellation != "not_attempted":
        require(c["dispatch_attempts"] > 0, "cancellation without dispatch")
    if cancellation == "already_settled":
        require(c["terminal_receipts"] > 0, "settled cancellation lacks terminal receipt")

    snapshot = keys(report["last_local_snapshot"], SNAPSHOT_FIELDS, "snapshot fields")
    enum(snapshot["state"], {"draining", "stopped"}, "snapshot state")
    armed = boolean(snapshot["durable_unresolved"], "durable marker")
    cancel_attempted = boolean(snapshot["cancel_attempted"], "cancel attempted")
    quantity = exact_decimal(snapshot["position_quantity"], "position quantity", canonical=False)
    pending = snapshot["pending_order"]
    exchange_id = snapshot["verified_exchange_id"]
    if pending is None:
        require(exchange_id is None and not cancel_attempted, "order fields without pending order")
    else:
        try:
            require(isinstance(pending, str) and str(uuid.UUID(pending)) == pending,
                    "pending order UUID")
        except (ValueError, AttributeError):
            raise Refusal("pending order UUID") from None
        require(armed and c["dispatch_attempts"] > 0, "pending order without dispatch/marker")
        if exchange_id is not None:
            integer(exchange_id, 1, 2**63 - 1, "exchange order ID")
        require(not cancel_attempted or exchange_id is not None, "cancel without verified order")
    if quantity != 0:
        require(armed, "nonflat without durable marker")
    if drain in {"read_only_released", "armed_retained"}:
        require(pending is None, "quiet drain with pending order")
        require(armed == (drain == "armed_retained"), "drain marker mismatch")
    if not armed:
        require(quantity == 0, "unarmed nonflat snapshot")
    if drain == "read_only_released":
        require(c["terminal_receipts"] == 0, "terminal execution in read-only release")
    released = drain == "read_only_released" and not armed
    require(report["read_only_lease_released"] == released and
            report["operator_recovery_required"] == (not released), "release/recovery flags")
    exit_code = 1
    if reason in NORMAL and callback is None and pending is None:
        if released:
            exit_code = 0
        elif drain == "armed_retained" and armed:
            exit_code = 3
    require(integer(report["exit_code"], 0, 3, "reported exit code") == exit_code,
            "reported exit code mismatch")
    category = {0: "local_read_only_release", 3: "local_armed_retained",
                1: "local_execution_failure"}[exit_code]
    return exit_code, category


def review(args):
    return review_values(args, load_pinned(args.plan, args.plan_sha256),
                         load_pinned(args.report, args.report_sha256))


def review_values(args, plan, report):
    """Review already pinned/decoded bytes without reopening the artifacts."""
    selected = contract(args)
    observed = integer(args.observed_exit_code, 0, 3, "observed exit code")
    require(observed in {0, 1, 3}, "observed exit code")
    validate_plan(plan)
    require(type(report) is dict, "report object")
    require(report.get("report_version") == VERSION, "report version")
    identity = keys(report.get("identity"), IDENTITY_FIELDS, "report identity fields")
    for field in ("product", "schema", "owner_sha256", "runtime_database_sha256", "strategy_sha256"):
        require(identity[field] == plan[field], "report/plan identity mismatch: " + field)
    require(identity["plan_sha256"] == args.plan_sha256, "exact plan bytes not bound")
    require(identity["market_source"] == args.market_source, "selected market source mismatch")
    reported = keys(identity["execution_contract"], set(selected), "execution contract fields")
    # Python bool and int compare equal; compare exact types as well.
    require(all(type(reported[k]) is type(v) and reported[k] == v
                for k, v in selected.items()), "selected execution contract mismatch")
    for field in ("strategy_execution_enabled", "read_only_lease_released", "operator_recovery_required"):
        boolean(report.get(field), field)
    require(report.get("automatic_restart_allowed") is False and
            report.get("authenticated_demo_qualification_claimed") is False, "prohibited authority claim")
    if report["strategy_execution_enabled"]:
        code, category = validate_active(report, selected)
    else:
        code, category = validate_startup(report)
    require(code == observed, "observed process exit status mismatch")
    return {
        "review_version": VERSION,
        "plan_sha256": args.plan_sha256,
        "report_sha256": args.report_sha256,
        "owner_sha256": plan["owner_sha256"],
        "observed_exit_code": observed,
        "local_report_consistent": True,
        "local_outcome": category,
        "operator_recovery_required_as_reported": report["operator_recovery_required"],
        "startup_ownership_claim_as_reported": (
            "not_applicable" if report["strategy_execution_enabled"]
            else {True: "claimed", False: "not_claimed", None: "unknown"}[
                report["ownership_claimed"]]
        ),
        "authenticated_demo_qualification_claimed": False,
        "ownership_release_authorized": False,
        "automatic_restart_allowed": False,
    }


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--plan", required=True)
    p.add_argument("--plan-sha256", required=True)
    p.add_argument("--report", required=True)
    p.add_argument("--report-sha256", required=True)
    p.add_argument("--observed-exit-code", type=int, required=True)
    p.add_argument("--duration-seconds", type=int, required=True)
    p.add_argument("--drain-seconds", type=int, required=True)
    p.add_argument("--max-orders", type=int, required=True)
    p.add_argument("--max-market-events", type=int, required=True)
    p.add_argument("--market-source", choices=["direct", "loopback-relay"], required=True)
    p.add_argument("--drain-policy", choices=["observe-only", "cancel-owned-order"], required=True)
    p.add_argument("--relay-port", type=int)
    return p


def main():
    try:
        result = review(parser().parse_args())
    except Refusal as error:
        # The message contains only fixed field names, not artifact data.
        print("Futures demo report review refused: " + str(error), file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
