#!/usr/bin/env python3
"""Verify independent signed shadow-policy approvals, without changing policy."""
import argparse
from contextlib import ExitStack
import hashlib
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

import canary_audit as audit
import canary_release as policy

DOMAIN = b"APEXES-SHADOW-POLICY-APPROVAL-V1\n"
MAX_DOCUMENT = 32768
MAX_LIFETIME = 300


def digest(value):
    return hashlib.sha256(audit.canonical(value)).hexdigest()


def identifier(value):
    policy.require(type(value) is str and policy.IDENT.fullmatch(value),
                   "invalid identity")
    return value


def exact(value, fields, label):
    policy.require(type(value) is dict and set(value) == set(fields),
                   "invalid " + label + " fields")
    return value


def trust_registry(value):
    """Bind actor/reviewer names and roles to distinct pinned Ed25519 keys."""
    exact(value, ("version", "namespace", "identities"), "registry")
    policy.require(type(value["version"]) is int and value["version"] == 1,
                   "unsupported registry version")
    identifier(value["namespace"])
    identities = value["identities"]
    policy.require(type(identities) is list and 2 <= len(identities) <= 64,
                   "invalid registry size")
    by_name, keys = {}, set()
    for item in identities:
        exact(item, ("identity", "role", "key_sha256"), "identity")
        name = identifier(item["identity"])
        key = audit.sha(item["key_sha256"])
        policy.require(item["role"] in ("actor", "reviewer"),
                       "invalid approval role")
        policy.require(name not in by_name and key not in keys,
                       "duplicate registry identity or key")
        by_name[name] = item
        keys.add(key)
    policy.require({v["role"] for v in by_name.values()} == {"actor", "reviewer"},
                   "both approval roles required")
    return by_name


def prepare(state, registry, operation, command, issued_at, expires_at):
    """Create the exact statement to be signed; validate the proposed decision."""
    trust_registry(registry)
    identifier(operation)
    policy.require(type(command) is dict and command.get("kind") in
                   ("promote", "rollback"), "approval requires promote or rollback")
    policy.require("artifact_verification" not in command,
                   "coordinator-only receipt not permitted")
    policy.require(policy.number(issued_at, state["updated"], 2**63 - 1)
                   and policy.number(expires_at, issued_at + 1, 2**63 - 1)
                   and expires_at - issued_at <= MAX_LIFETIME,
                   "invalid approval window")
    decision = policy.transition(state, command, issued_at)
    identities = trust_registry(registry)
    for role in ("actor", "reviewer"):
        name = command[role]
        policy.require(name in identities and identities[name]["role"] == role,
                       "untrusted approval role")
    return {
        "version": 1,
        "namespace": registry["namespace"],
        "registry_sha256": digest(registry),
        "operation": operation,
        "generation": state["generation"],
        "state_sha256": digest(state),
        "command": command,
        "decision_sha256": digest(decision),
        "issued_at": issued_at,
        "expires_at": expires_at,
    }


def message(statement, role):
    policy.require(role in ("actor", "reviewer"), "invalid signature role")
    return DOMAIN + role.encode("ascii") + b"\n" + audit.canonical(statement)


def verify(statement, state, registry, operation, expected_registry_sha256,
           actor_key, actor_signature, reviewer_key, reviewer_signature, now):
    """Verify two distinct signatures and the current policy snapshot.

    The returned receipt is an observation, not permission to mutate the
    journal. A caller must not treat it as an atomic execution fence.
    """
    exact(statement, ("version", "namespace", "registry_sha256", "operation",
                      "generation", "state_sha256", "command",
                      "decision_sha256", "issued_at", "expires_at"), "statement")
    policy.require(type(statement["version"]) is int and statement["version"] == 1,
                   "unsupported statement version")
    policy.require(type(statement["generation"]) is int, "invalid generation")
    policy.require(digest(registry) == audit.sha(expected_registry_sha256),
                   "registry digest mismatch")
    identities = trust_registry(registry)
    expected = prepare(state, registry, operation, statement["command"],
                       statement["issued_at"], statement["expires_at"])
    policy.require(audit.canonical(statement) == audit.canonical(expected),
                   "statement does not bind the current policy and operation")
    policy.require(policy.number(now, statement["issued_at"], statement["expires_at"] - 1),
                   "approval expired or not yet valid")
    # Health and other time-dependent conditions must still hold at review time.
    policy.transition(state, statement["command"], now)
    receipts = {}
    for role, key, signature in (
        ("actor", actor_key, actor_signature),
        ("reviewer", reviewer_key, reviewer_signature),
    ):
        name = statement["command"][role]
        pin = identities[name]["key_sha256"]
        evidence = audit.verify_signature(message(statement, role), key, signature, pin)
        receipts[role] = {
            "identity": name,
            "key_sha256": evidence["reviewer_key_sha256"],
            "signature_sha256": evidence["reviewer_signature_sha256"],
        }
    policy.require(receipts["actor"]["key_sha256"] != receipts["reviewer"]["key_sha256"],
                   "independent keys required")
    return {
        "version": 1,
        "operation": operation,
        "namespace": registry["namespace"],
        "generation": state["generation"],
        "statement_sha256": digest(statement),
        "decision_sha256": statement["decision_sha256"],
        "registry_sha256": expected_registry_sha256,
        "state_sha256": digest(state),
        "reviewed_at": now,
        "signatures": receipts,
        "approval_verified": True,
        "deployment_authorized": False,
        "journal_mutated": False,
    }


def read_inputs(stack, path, maximum=MAX_DOCUMENT):
    raw, _ = stack.enter_context(audit.pinned_regular(path, maximum))
    return raw


def document(stack, path):
    return audit.parse(read_inputs(stack, path), MAX_DOCUMENT)


def existing_state(args, genesis):
    return policy.Journal.inspect_existing(args.database, genesis)


def execute(args, now=None):
    now = int(time.time()) if now is None else now
    with ExitStack() as stack:
        registry = document(stack, args.registry)
        policy.require(digest(registry) == audit.sha(args.registry_sha256),
                       "registry digest mismatch")
        trust_registry(registry)
        genesis = (policy.release(document(stack, args.genesis_release))
                   if args.action != "message" else None)
        if args.action == "prepare":
            state = existing_state(args, genesis)
            statement = prepare(state, registry, args.operation,
                                document(stack, args.command), now, now + args.lifetime)
            policy.require(existing_state(args, genesis) == state,
                           "policy changed during preparation")
            return statement
        statement = document(stack, args.statement)
        if args.action == "message":
            # Offline signing does not require access to the policy database.
            policy.require(statement.get("registry_sha256") == args.registry_sha256,
                           "statement registry mismatch")
            return message(statement, args.role)
        state = existing_state(args, genesis)
        result = verify(
            statement, state, registry, args.operation, args.registry_sha256,
            read_inputs(stack, args.actor_key, audit.MAX_PUBLIC_KEY),
            read_inputs(stack, args.actor_signature, audit.SIGNATURE_BYTES),
            read_inputs(stack, args.reviewer_key, audit.MAX_PUBLIC_KEY),
            read_inputs(stack, args.reviewer_signature, audit.SIGNATURE_BYTES), now)
        policy.require(existing_state(args, genesis) == state,
                       "policy changed during approval verification")
        return result


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry", type=Path, required=True)
    parser.add_argument("--registry-sha256", required=True)
    actions = parser.add_subparsers(dest="action", required=True)
    for action in ("prepare", "verify"):
        sub = actions.add_parser(action)
        sub.add_argument("--database", type=Path, required=True)
        sub.add_argument("--genesis-release", type=Path, required=True)
        sub.add_argument("--operation", required=True)
        if action == "prepare":
            sub.add_argument("--command", type=Path, required=True)
            sub.add_argument("--lifetime", type=int, default=60)
        else:
            sub.add_argument("--statement", type=Path, required=True)
            for role in ("actor", "reviewer"):
                sub.add_argument("--" + role + "-key", type=Path, required=True)
                sub.add_argument("--" + role + "-signature", type=Path, required=True)
    msg = actions.add_parser("message")
    msg.add_argument("--statement", type=Path, required=True)
    msg.add_argument("--role", choices=("actor", "reviewer"), required=True)
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        result = execute(args)
        sys.stdout.buffer.write(result if type(result) is bytes else audit.canonical(result))
        return 0
    except (ValueError, OSError, RuntimeError, TypeError, KeyError,
            sqlite3.Error, subprocess.SubprocessError) as exc:
        print("approval refused: " + str(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
