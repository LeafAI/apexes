#!/usr/bin/env python3
"""Independently review pinned non-execution Futures demo process receipts.

Local consistency only: this never contacts a database or venue, reserves
ownership, or authorizes execution, release, recovery or restart.
"""
import argparse
import json
import sys

import review_futures_demo_operator as r

VERSION = "apexes-futures-demo-setup-review-v1"
SETUP_VERSION = "apexes-futures-demo-setup-v1"
SETUP = {"provision", "observe"}
CONTRACT = {"prepare-execute", "check-runtime"}
ACTIONS = SETUP | CONTRACT
IDENTITY = {"product", "schema", "owner_sha256", "strategy_sha256",
            "migration_database_sha256", "runtime_database_sha256"}
AUTHORITY = {"strategy_execution_enabled", "authenticated_demo_qualification_claimed",
             "ownership_release_authorized", "automatic_restart_allowed"}
SETUP_BASE = AUTHORITY | {"setup_report_version", "action", "identity",
                          "schema", "owner_sha256"}
PREPARE = AUTHORITY | {"preparation_version", "identity", "offline_preparation_only"}
RUNTIME = AUTHORITY | {"runtime_preflight_version", "identity", "observed_idle_epoch",
                       "runtime_claim_prerequisites_observed",
                       "read_only_database_inspection", "ownership_reserved",
                       "exchange_state_verified"}
CONTRACT_ARGS = ("duration_seconds", "drain_seconds", "max_orders", "max_market_events",
                 "market_source", "drain_policy", "relay_port")


def selected_plan(args, plan_bytes):
    r.enum(args.action, ACTIONS, "selected action")
    r.require(args.product == r.PRODUCT, "selected product")
    r.digest(args.owner_sha256, "selected owner")
    r.digest(args.runtime_database_sha256, "selected runtime database")
    r.digest(args.plan_sha256, "selected plan")
    r.require(r.sha(plan_bytes) == args.plan_sha256, "selected plan bytes")
    plan = r.decode_artifact(plan_bytes)
    r.validate_plan(plan)
    r.require(args.owner_sha256 == plan["owner_sha256"], "selected owner mismatch")
    r.require(args.runtime_database_sha256 == plan["runtime_database_sha256"],
              "selected runtime database mismatch")
    if args.action == "provision":
        r.digest(args.migration_database_sha256, "selected migration database")
        r.require(args.migration_database_sha256 == plan["migration_database_sha256"],
                  "selected migration database mismatch")
    else:
        r.require(args.migration_database_sha256 is None, "unexpected migration selection")
    if args.action in CONTRACT:
        selected = r.contract(args)
    else:
        r.require(all(getattr(args, field) is None for field in CONTRACT_ARGS),
                  "setup forbids execution contract")
        selected = None
    return plan, selected


def exact_identity(identity, expected):
    r.keys(identity, set(expected), "receipt identity fields")
    for field, value in expected.items():
        if type(value) is dict:
            exact_identity(identity[field], value)
        else:
            r.require(type(identity[field]) is type(value) and identity[field] == value,
                      "receipt identity mismatch: " + field)


def require_flags(receipt, expected):
    for name, value in expected.items():
        r.require(receipt[name] is value, "receipt flag: " + name)


def validate_receipt(args, plan, selected, receipt):
    if args.action in SETUP:
        extra = ({"provisioned", "runtime_grants_required"} if args.action == "provision"
                 else {"flat_start_verified", "read_only_lease_released"})
        r.keys(receipt, SETUP_BASE | extra, "setup receipt fields")
        r.require(receipt["setup_report_version"] == SETUP_VERSION, "setup receipt version")
        r.require(receipt["action"] == args.action, "setup receipt action")
        expected = {field: plan[field] for field in IDENTITY}
        expected["plan_sha256"] = args.plan_sha256
        exact_identity(receipt["identity"], expected)
        for field in ("schema", "owner_sha256"):
            r.require(receipt[field] == plan[field], "duplicate setup identity: " + field)
        require_flags(receipt, dict.fromkeys(extra, True))
        category = ("local_provision_report" if args.action == "provision"
                    else "local_observation_report")
    else:
        if args.action == "prepare-execute":
            r.keys(receipt, PREPARE, "preparation receipt fields")
            r.require(receipt["preparation_version"] == r.VERSION, "preparation version")
            require_flags(receipt, {"offline_preparation_only": True})
            category = "local_preparation_report"
        else:
            r.keys(receipt, RUNTIME, "runtime preflight receipt fields")
            r.require(receipt["runtime_preflight_version"] == r.VERSION,
                      "runtime preflight version")
            require_flags(receipt, {
                "runtime_claim_prerequisites_observed": True,
                "read_only_database_inspection": True,
                "ownership_reserved": False,
                "exchange_state_verified": False,
            })
            r.integer(receipt["observed_idle_epoch"], 0, 2**63 - 2, "observed idle epoch")
            category = "local_runtime_preflight_report"
        expected = {k: plan[k] for k in IDENTITY - {"migration_database_sha256"}}
        expected.update(plan_sha256=args.plan_sha256, market_source=args.market_source,
                        execution_contract=selected)
        exact_identity(receipt["identity"], expected)
    require_flags(receipt, dict.fromkeys(AUTHORITY, False))
    return category


def summarize(args, plan_bytes, receipt_bytes):
    plan, selected = selected_plan(args, plan_bytes)
    observed = r.integer(args.observed_exit_code, 0, 255, "observed process status")
    r.boolean(args.receipt_missing, "receipt missing selection")
    r.require((receipt_bytes is None) == args.receipt_missing, "explicit receipt selection")
    category = None
    epoch = None
    if args.receipt_missing:
        r.require(args.receipt_sha256 is None, "unexpected receipt digest")
        status = "receipt_missing"
    else:
        r.digest(args.receipt_sha256, "selected receipt")
        r.require(len(receipt_bytes) <= r.MAX_BYTES and
                  r.sha(receipt_bytes) == args.receipt_sha256, "selected receipt bytes")
        if observed != 0:
            # A positive-looking report never overrides an external failure.
            status = "process_failed"
        else:
            try:
                receipt = r.decode_artifact(receipt_bytes)
                category = validate_receipt(args, plan, selected, receipt)
            except r.Refusal:
                status = "receipt_unusable"
            else:
                status = "local_consistent"
                if args.action == "check-runtime":
                    epoch = receipt["observed_idle_epoch"]
    return {
        "review_version": VERSION,
        "action": args.action,
        "plan_sha256": args.plan_sha256,
        "receipt_sha256": args.receipt_sha256,
        "receipt_bytes": None if receipt_bytes is None else len(receipt_bytes),
        "observed_exit_code": observed,
        **{key: plan[key] for key in IDENTITY},
        "market_source": args.market_source,
        "execution_contract": selected,
        "local_evidence_status": status,
        "local_outcome": category,
        "observed_idle_epoch_as_reported": epoch,
        # A failed setup can leave durable state; preflight never reserves it.
        "inspect_original_owner_required": (
            args.action in SETUP and status != "local_consistent"),
        "database_state_independently_verified": False,
        "exchange_state_independently_verified": False,
        "runtime_ownership_reserved": False,
        **dict.fromkeys(AUTHORITY, False),
    }


def review(args):
    r.require((args.receipt is None) == args.receipt_missing, "explicit receipt path")
    r.require((args.receipt_sha256 is None) == args.receipt_missing, "explicit receipt digest")
    plan_bytes = r.read_pinned_bytes(args.plan, args.plan_sha256)
    receipt_bytes = (None if args.receipt_missing else
                     r.read_pinned_bytes(args.receipt, args.receipt_sha256, allow_empty=True))
    return summarize(args, plan_bytes, receipt_bytes)


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--action", required=True, choices=sorted(ACTIONS))
    p.add_argument("--plan", required=True)
    p.add_argument("--plan-sha256", required=True)
    p.add_argument("--product", required=True)
    p.add_argument("--owner-sha256", required=True)
    p.add_argument("--runtime-database-sha256", required=True)
    p.add_argument("--migration-database-sha256")
    receipt = p.add_mutually_exclusive_group(required=True)
    receipt.add_argument("--receipt")
    receipt.add_argument("--receipt-missing", action="store_true")
    p.add_argument("--receipt-sha256")
    p.add_argument("--observed-exit-code", type=int, required=True)
    p.add_argument("--duration-seconds", type=int)
    p.add_argument("--drain-seconds", type=int)
    p.add_argument("--max-orders", type=int)
    p.add_argument("--max-market-events", type=int)
    p.add_argument("--market-source", choices=["direct", "loopback-relay"])
    p.add_argument("--drain-policy", choices=["observe-only", "cancel-owned-order"])
    p.add_argument("--relay-port", type=int)
    return p


def main():
    try:
        result = review(parser().parse_args())
    except r.Refusal as error:
        print("Futures demo setup review refused: " + str(error), file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0 if result["local_evidence_status"] == "local_consistent" else 2


if __name__ == "__main__":
    raise SystemExit(main())
