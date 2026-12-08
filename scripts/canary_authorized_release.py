#!/usr/bin/env python3
"""Apply shadow promotion/rollback only with independently signed approvals.

This coordinator verifies two distinct Ed25519 approvals and the selected
release bytes inside the same SQLite write transaction as the policy change.
It remains a shadow-policy tool: it never switches a live process or enables
real-money execution.
"""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import sqlite3
import sys
import time

import canary_approval as approval
import canary_audit as audit
import canary_artifacts
import canary_release as policy


def read_bundle(stack, args):
    registry = approval.document(stack, args.registry)
    statement = approval.document(stack, args.statement)
    return {
        "registry": registry,
        "statement": statement,
        "actor_key": approval.read_inputs(stack, args.actor_key, audit.MAX_PUBLIC_KEY),
        "actor_signature": approval.read_inputs(stack, args.actor_signature, audit.SIGNATURE_BYTES),
        "reviewer_key": approval.read_inputs(stack, args.reviewer_key, audit.MAX_PUBLIC_KEY),
        "reviewer_signature": approval.read_inputs(stack, args.reviewer_signature, audit.SIGNATURE_BYTES),
    }


def request_intent(args):
    """Parse only caller-selected inputs; rollback target is transaction-owned."""
    policy.require(args.action in ("promote", "rollback"), "invalid authorization action")
    intent = {"kind": args.action, "actor": args.actor, "reviewer": args.reviewer}
    if args.action == "promote":
        health = policy.read_document(args.health)
        policy.require(type(health) is dict and "transport" in health,
                       "approved promotion requires transport-bound authenticated health evidence")
        intent["health"] = health
    return intent


def build_intent(state, args):
    command = dict(request_intent(args), generation=state["generation"])
    if args.action == "rollback":
        target = state["stable"] if state["candidate"] is not None else state["previous"]
        policy.require(target is not None, "no rollback target")
        command["target"] = target
    return command


def authorization_callback(bundle, args, now):
    def verify(current, command, _updated):
        policy.require(audit.canonical(command) == audit.canonical(bundle["statement"]["command"]),
                       "signed statement does not match the command under transaction")
        return approval.verify(
            bundle["statement"], current, bundle["registry"], args.operation,
            args.registry_sha256, bundle["actor_key"], bundle["actor_signature"],
            bundle["reviewer_key"], bundle["reviewer_signature"], now)
    return verify


def execute(args, now=None):
    now = int(time.time()) if now is None else now
    genesis = policy.release(policy.read_document(args.genesis_release))
    journal = policy.Journal.open_existing(args.database, genesis)
    if args.action == "approval-command":
        state = policy.Journal.inspect_existing(args.database, genesis)
        return {"command": build_intent(state, args), "deployment_authorized": False}
    # Validate each input's path and bytes before opening the policy write
    # transaction. The verified bytes remain immutable in memory throughout
    # both in-transaction signature checks; context cleanup must not be able
    # to report an input-path change after SQLite has already committed.
    with ExitStack() as stack:
        bundle = read_bundle(stack, args)
    intent = request_intent(args)
    callback = authorization_callback(bundle, args, now)

    def verify_artifacts(updated):
        selected = updated["stable"]
        return canary_artifacts.verify_release_root(args.artifact_root, selected)

    def verify_historical(before, command, decision, committed_at):
        # A historical retry proves the original decision, not current
        # authorization. Recheck the actual signatures at the retained time.
        return authorization_callback(bundle, args, committed_at)(before, command, decision)

    result = journal.apply_intent(
        args.operation, intent, now, precommit_check=verify_artifacts,
        authorization_check=callback, historical_authorization_check=verify_historical)
    return {"deployment_authorized": False, "shadow_policy_only": True, **result}


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True, type=Path)
    parser.add_argument("--genesis-release", required=True, type=Path)
    parser.add_argument("--artifact-root", required=True, type=Path)
    sub = parser.add_subparsers(dest="action", required=True)
    for action in ("promote", "rollback"):
        command = sub.add_parser(action)
        command.add_argument("--operation", required=True)
        command.add_argument("--actor", required=True)
        command.add_argument("--reviewer", required=True)
        if action == "promote":
            command.add_argument("--health", required=True, type=Path)
        command.add_argument("--registry", required=True, type=Path)
        command.add_argument("--registry-sha256", required=True)
        command.add_argument("--statement", required=True, type=Path)
        for role in ("actor", "reviewer"):
            command.add_argument("--" + role + "-key", required=True, type=Path)
            command.add_argument("--" + role + "-signature", required=True, type=Path)
    planned = sub.add_parser("approval-command", help="emit the exact current command to be signed")
    planned.add_argument("--kind", choices=("promote", "rollback"), required=True)
    planned.add_argument("--actor", required=True)
    planned.add_argument("--reviewer", required=True)
    planned.add_argument("--health", type=Path)
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    if args.action == "approval-command":
        try:
            policy.require((args.kind == "promote") == (args.health is not None),
                           "promotion requires health; rollback does not accept it")
            genesis = policy.release(policy.read_document(args.genesis_release))
            state = policy.Journal.inspect_existing(args.database, genesis)
            args.action = args.kind
            result = {"command": build_intent(state, args), "deployment_authorized": False}
            sys.stdout.buffer.write(audit.canonical(result))
            return 0
        except (ValueError, OSError, RuntimeError, TypeError, KeyError,
                sqlite3.Error) as exc:
            print("approval command refused: " + str(exc), file=sys.stderr)
            return 1
    try:
        result = execute(args)
        sys.stdout.buffer.write(audit.canonical(result))
        return 0
    except (ValueError, OSError, RuntimeError, TypeError, KeyError,
            sqlite3.Error) as exc:
        print("authorized canary transition refused: " + str(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
