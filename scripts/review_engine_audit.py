#!/usr/bin/env python3
"""Offline aggregate review of selected engine control audit observations.

The separately selected credential-free role manifest describes the
expected fixed identities for the selected log. It is not proof of
runtime token configuration, successful commands, or complete logging.
"""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re
import sys

import review_gateway_audit as common
from production_release_gate import identity, open_directory, read_regular

MAX_POLICY_BYTES = 64 * 1024
MAX_ACTORS = 512
NAME = re.compile(r"[A-Za-z0-9._-]{1,256}")
DECIMAL = re.compile(r"-?[0-9]{1,29}(?:\.[0-9]{1,28})?")
COMMANDS = ("SetParam", "Pause", "Resume", "Stop", "Halt", "ResumeTrading")
UNIT_COMMANDS = ("Pause", "Resume", "Stop", "ResumeTrading")
ROLES = ("operator", "viewer")
BUCKETS = (*ROLES, "unlisted")
PATHS = ("/session/ws", "/metrics", "/canary/healthz")
HEALTH_REFUSAL = "live session requires reconciliation and restart before resuming"
require = common.require


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def fields(value, expected):
    require(type(value) is dict and set(value) == set(expected), "unexpected detail fields")


def valid_name(value):
    require(type(value) is str and NAME.fullmatch(value), "invalid actor identity")
    return value


def parse_policy(raw, selected):
    require(type(raw) is bytes and 0 < len(raw) <= MAX_POLICY_BYTES, "role manifest size outside bounds")
    require(type(selected) is str and common.HEX.fullmatch(selected) and sha(raw) == selected,
            "role manifest digest mismatch")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=common.unique,
                       parse_float=common.invalid_number, parse_constant=common.invalid_number)
    fields(value, {"schema_version", "actors"})
    require(type(value["schema_version"]) is int and value["schema_version"] == 1,
            "unsupported role manifest version")
    actors = value["actors"]
    require(type(actors) is dict and 0 < len(actors) <= MAX_ACTORS, "role manifest actor count outside bounds")
    for actor, role in actors.items():
        valid_name(actor)
        require(type(role) is str and role in ROLES, "invalid expected role")
    return actors


def read_policy(path, selected):
    path = Path(path).absolute()
    parent = open_directory(path.parent)
    try:
        parent_before = identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = identity(os.fstat(fd))
            raw = bytearray()
            read_regular(fd, MAX_POLICY_BYTES, raw.extend)
            result = parse_policy(bytes(raw), selected)
            require(before == identity(os.fstat(fd))
                    == identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
                    "role manifest changed")
            require(parent_before == identity(os.fstat(parent)) == identity(path.parent.lstat()),
                    "role manifest directory changed")
            return result
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def valid_decimal(value):
    # rust_decimal's current default serde wire representation is a
    # decimal string. Keep this a structural check, not trading validation.
    require(type(value) is str and DECIMAL.fullmatch(value), "invalid command decimal")
    coefficient = int(value.replace(".", "").lstrip("-"))
    require(coefficient <= 2**96-1, "command decimal outside coefficient range")


def command_kind(detail):
    if type(detail) is str:
        require(detail in UNIT_COMMANDS, "unknown unit command")
        return detail
    require(type(detail) is dict and len(detail) == 1, "invalid command shape")
    name, parameters = next(iter(detail.items()))
    if name == "SetParam":
        fields(parameters, {"name", "value"})
        require(type(parameters["name"]) is str, "invalid parameter name")
        valid_decimal(parameters["value"])
    elif name == "Halt":
        fields(parameters, {"reason", "flatten"})
        require(type(parameters["reason"]) is str and type(parameters["flatten"]) is bool,
                "invalid halt command")
    else:
        raise common.ReviewError("unknown structured command")
    return name


def counts(counter, keys):
    return {key: counter[key] for key in keys}


class Accumulator:
    def __init__(self, actors, policy_sha):
        self.actors = actors
        self.policy_sha = policy_sha
        self.records = 0
        self.actions = Counter()
        self.unauthorized = Counter()
        self.connections = {role: Counter() for role in BUCKETS}
        self.pre_effect = {role: Counter() for role in BUCKETS}
        self.role_denials = {role: Counter() for role in BUCKETS}
        self.health_denials = Counter()
        self.health_reads = {role: Counter() for role in BUCKETS}
        self.discrepancies = Counter()
        self.seen_actors = set()
        self.seen_connections = set()
        # Aggregate counts only; rows lack request/session IDs.
        self.resume_attempts = Counter()
        self.resume_denials = Counter()

    def expected_role(self, actor):
        valid_name(actor)
        require(actor in self.seen_actors or len(self.seen_actors) < MAX_ACTORS,
                "observed actor count outside bounds")
        self.seen_actors.add(actor)
        role = self.actors.get(actor, "unlisted")
        if role == "unlisted":
            self.discrepancies["unlisted_actor_records"] += 1
        return role

    def add(self, record):
        self.records += 1
        require(self.records <= common.MAX_RECORDS, "too many audit records")
        actor, action, detail = record["actor"], record["action"], record["detail"]
        # The engine serializes unit enum commands as strings. The
        # shared gateway parser currently expects an object detail,
        # so the engine stream uses its own narrow record parser.
        require(action in ("unauthorized_request", "ws_connect", "command",
                           "command_denied", "canary_health_read"), "unknown engine audit action")
        self.actions[action] += 1
        if action == "unauthorized_request":
            fields(detail, {"path"})
            require(actor == "anonymous" and type(detail["path"]) is str
                    and detail["path"] in PATHS, "invalid unauthorized request")
            self.unauthorized[detail["path"]] += 1
            return
        role = self.expected_role(actor)
        if action == "ws_connect":
            fields(detail, {"role"})
            observed = detail["role"]
            require(type(observed) is str and observed in ROLES, "invalid connection role")
            self.connections[role][observed] += 1
            self.seen_connections.add(actor)
            if role != "unlisted" and role != observed:
                self.discrepancies["connection_role_mismatches"] += 1
        elif action == "canary_health_read":
            fields(detail, {"ready", "managed"})
            ready, managed = detail["ready"], detail["managed"]
            require(type(ready) is bool and type(managed) is bool and (managed or not ready),
                    "invalid canary health observation")
            category = "ready" if ready else "managed_not_ready" if managed else "unmanaged"
            self.health_reads[role][category] += 1
        else:
            if actor not in self.seen_connections:
                self.discrepancies["command_records_without_preceding_actor_connection"] += 1
            if action == "command_denied" and type(detail) is dict and set(detail) == {"command", "reason"}:
                require(detail["command"] == "ResumeTrading" and detail["reason"] == HEALTH_REFUSAL,
                        "unknown managed resume refusal")
                self.health_denials[role] += 1
                self.resume_denials[actor] += 1
                if role == "viewer":
                    self.discrepancies["managed_resume_denials_for_expected_viewers"] += 1
                return
            kind = command_kind(detail)
            if action == "command":
                self.pre_effect[role][kind] += 1
                if kind == "ResumeTrading":
                    self.resume_attempts[actor] += 1
                if role == "viewer":
                    self.discrepancies["pre_effect_commands_for_expected_viewers"] += 1
            else:
                self.role_denials[role][kind] += 1
                if role == "operator":
                    self.discrepancies["role_denials_for_expected_operators"] += 1

    def report(self, digest):
        require(self.records > 0, "empty audit selection")
        # A managed refusal can be recorded after a pre-effect command.
        # No per-command correlation, adjacency, or subtraction is inferred.
        excess = sum(max(0, count - self.resume_attempts[actor])
                     for actor, count in self.resume_denials.items())
        return {
            "schema_version": 1, "kind": "engine_control_audit_review",
            "audit_sha256": digest, "role_manifest_sha256": self.policy_sha,
            "record_count": self.records,
            "expected_actor_count": len(self.actors),
            "observed_nonanonymous_action_actor_count": len(self.seen_actors),
            "actions": counts(self.actions, ("unauthorized_request", "ws_connect", "command",
                                              "command_denied", "canary_health_read")),
            "unauthorized_paths": counts(self.unauthorized, PATHS),
            "by_expected_role": {
                role: {
                    "connection_observations_by_recorded_role": counts(self.connections[role], ROLES),
                    "pre_effect_commands": counts(self.pre_effect[role], COMMANDS),
                    "role_denied_commands": counts(self.role_denials[role], COMMANDS),
                    "managed_resume_denials": self.health_denials[role],
                    "canary_health_reads": counts(self.health_reads[role],
                                                  ("ready", "managed_not_ready", "unmanaged")),
                } for role in BUCKETS
            },
            "discrepancies": {
                **counts(self.discrepancies, (
                    "unlisted_actor_records", "connection_role_mismatches",
                    "command_records_without_preceding_actor_connection",
                    "managed_resume_denials_for_expected_viewers",
                    "pre_effect_commands_for_expected_viewers",
                    "role_denials_for_expected_operators",
                )),
                "aggregate_excess_managed_resume_denials": excess,
            },
            "selected_bytes_verified": True,
            "record_schema_verified": True,
            "expected_role_comparison_performed": True,
            "runtime_token_configuration_verified": False,
            "command_application_verified": False,
            "request_session_correlation_verified": False,
            "audit_completeness_verified": False,
            "independently_attested": False,
            "deployment_authorized": False,
        }


def parse_record(raw):
    # Unit commands serialize as strings; gateway defaults stay strict.
    return common.parse_record(raw, allow_string_detail=True)


def review(path, expected, policy_path, policy_sha):
    actors = read_policy(policy_path, policy_sha)
    return common.review(path, expected, accumulator=Accumulator(actors, policy_sha),
                         record_parser=parse_record)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("audit", type=Path)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--roles", type=Path, required=True)
    parser.add_argument("--roles-sha256", required=True)
    args = parser.parse_args()
    try:
        result = review(args.audit, args.sha256, args.roles, args.roles_sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, OverflowError):
        print("Engine audit review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
