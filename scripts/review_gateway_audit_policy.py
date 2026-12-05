#!/usr/bin/env python3
"""Compare selected gateway audit observations with a credential-free route policy.

The supplied policy describes an expected fixed configuration for this
audit scope. It does not prove runtime configuration or audit completeness.
"""
import argparse
from collections import Counter
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import stat
import sys

import review_gateway_audit as common
from production_release_gate import identity, open_directory, read_regular

MAX_POLICY_BYTES = 4096
MODES = ("absent", "public", "bearer")
ACCESS_OUTCOMES = (
    "matches_expected_mode", "unexpected_absent_route", "unexpected_anonymous",
    "unexpected_shared_actor", "unexpected_denial",
)
SESSION_OUTCOMES = (
    "matches_expected_mode", "unexpected_absent_route", "unexpected_actor",
)
SESSION_ACTIONS = ("gateway_session_open", "gateway_session_close")
require = common.require


def valid_digest(value):
    require(type(value) is str and common.HEX.fullmatch(value), "invalid selected digest")


def parse_policy(raw, selected):
    valid_digest(selected)
    require(type(raw) is bytes and 0 < len(raw) <= MAX_POLICY_BYTES,
            "policy size outside bounds")
    require(hashlib.sha256(raw).hexdigest() == selected, "policy digest mismatch")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=common.unique,
                       parse_float=common.invalid_number, parse_constant=common.invalid_number)
    require(type(value) is dict and set(value) == {"schema_version", "routes"},
            "unexpected policy fields")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1,
            "unsupported policy version")
    routes = value["routes"]
    require(type(routes) is dict and set(routes) == set(common.ROUTES),
            "expected all fixed route modes")
    for route, mode in routes.items():
        require(type(mode) is str and mode in MODES, "unknown route mode")
        # Metrics and both DEX routers are bearer-only when installed.
        require(mode != "public" or route == "market", "unsupported public route")
    return routes


class SelectedInput:
    """Hold one selected leaf and its immediate directory through final review."""

    def __init__(self, path, parent, fd, limit, expected):
        self.path = path
        self.parent = parent
        self.fd = fd
        self.limit = limit
        self.expected = expected
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
                "expected singly linked regular input")
        self.before = identity(info)
        self.parent_before = identity(os.fstat(parent))
        self.recheck()

    def recheck(self):
        require(self.before == identity(os.fstat(self.fd)) ==
                identity(os.stat(self.path.name, dir_fd=self.parent, follow_symlinks=False)),
                "selected input changed")
        require(self.parent_before == identity(os.fstat(self.parent)) ==
                identity(self.path.parent.lstat()), "selected input directory changed")

    def read(self, consume):
        self.recheck()
        os.lseek(self.fd, 0, os.SEEK_SET)
        read_regular(self.fd, self.limit, consume)
        self.recheck()

    def verify_bytes(self):
        digest = hashlib.sha256()
        self.read(digest.update)
        require(digest.hexdigest() == self.expected, "selected input digest changed")


@contextmanager
def selected_input(path, limit, expected):
    valid_digest(expected)
    path = Path(path).absolute()
    parent = open_directory(path.parent)
    try:
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                     dir_fd=parent)
        try:
            yield SelectedInput(path, parent, fd, limit, expected)
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def access_outcome(mode, actor, authorized):
    # Called only after the shared structural reviewer verifies actor,
    # route, authorization flag and HTTP status.
    if mode == "absent":
        return "unexpected_absent_route"
    if mode == "public":
        if not authorized:
            return "unexpected_denial"
        if actor != "anonymous":
            return "unexpected_shared_actor"
    elif authorized and actor == "anonymous":
        return "unexpected_anonymous"
    return "matches_expected_mode"


def session_outcome(mode, actor):
    if mode == "absent":
        return "unexpected_absent_route"
    expected_actor = "anonymous" if mode == "public" else common.ROUTES["market"]
    if actor != expected_actor:
        return "unexpected_actor"
    return "matches_expected_mode"


def counts(counter, labels):
    return {label: counter[label] for label in labels}


class Accumulator(common.Accumulator):
    """Keep structural verification and expected-policy discrepancies separate."""

    def __init__(self, modes, policy_sha):
        super().__init__()
        self.modes = modes
        self.policy_sha = policy_sha
        self.access_actors = {route: Counter() for route in common.ROUTES}
        self.access_outcomes = {route: Counter() for route in common.ROUTES}
        self.session_outcomes = {action: Counter() for action in SESSION_ACTIONS}
        self.session_actors = {action: Counter() for action in SESSION_ACTIONS}

    def add(self, record):
        super().add(record)
        action = record["action"]
        actor, detail = record["actor"], record["detail"]
        if action == "gateway_access":
            route = detail["route"]
            self.access_actors[route][actor] += 1
            outcome = access_outcome(self.modes[route], actor, detail["authorized"])
            self.access_outcomes[route][outcome] += 1
        else:
            self.session_actors[action][actor] += 1
            outcome = session_outcome(self.modes["market"], actor)
            self.session_outcomes[action][outcome] += 1

    def report(self, digest):
        structural = super().report(digest)
        routes = {}
        access_total = 0
        for route, shared in common.ROUTES.items():
            outcomes = self.access_outcomes[route]
            actors = self.access_actors[route]
            observations = sum(outcomes.values())
            require(observations == sum(actors.values()), "access accounting mismatch")
            discrepant = observations - outcomes["matches_expected_mode"]
            access_total += discrepant
            routes[route] = {
                "expected_mode": self.modes[route],
                "access_records": observations,
                "by_actor": counts(actors, ("anonymous", shared, "denied")),
                "outcomes": counts(outcomes, ACCESS_OUTCOMES),
                "discrepant_records": discrepant,
            }
        sessions = {}
        session_total = 0
        for action in SESSION_ACTIONS:
            outcomes = self.session_outcomes[action]
            actors = self.session_actors[action]
            observations = sum(outcomes.values())
            require(observations == sum(actors.values()), "session accounting mismatch")
            discrepant = observations - outcomes["matches_expected_mode"]
            session_total += discrepant
            sessions[action] = {
                "records": observations,
                "by_actor": counts(actors, ("anonymous", common.ROUTES["market"])),
                "outcomes": counts(outcomes, SESSION_OUTCOMES),
                "discrepant_records": discrepant,
            }
        require(sum(route["access_records"] for route in routes.values()) +
                sum(session["records"] for session in sessions.values()) == self.records,
                "policy accounting mismatch")
        return {
            **structural,
            "kind": "gateway_audit_policy_review",
            "policy_manifest_sha256": self.policy_sha,
            "expected_route_observations": routes,
            "expected_market_session_observations": sessions,
            "policy_discrepancies": {
                "access_records": access_total, "session_records": session_total,
                "total_records": access_total + session_total,
            },
            "expected_access_policy_comparison_performed": True,
            "runtime_access_policy_verified": False,
        }


def review_prepared(audit, policy):
    raw = bytearray()
    policy.read(raw.extend)
    modes = parse_policy(bytes(raw), policy.expected)
    stream = common.Stream(Accumulator(modes, policy.expected))
    audit.read(stream.consume)
    return stream.finish(audit.expected)


def verify_inputs(inputs):
    """Check distinct selected inodes, then stream each selected digest again."""
    require(len({item.before[:2] for item in inputs}) == len(inputs),
            "same selected input")
    for item in inputs:
        item.verify_bytes()
    for item in inputs:
        item.recheck()


def review(path, expected, policy_path, policy_sha):
    valid_digest(expected)
    valid_digest(policy_sha)
    # Keep both selected descriptors across the semantic pass and final rehash.
    with selected_input(policy_path, MAX_POLICY_BYTES, policy_sha) as policy, \
            selected_input(path, common.MAX_BYTES, expected) as audit:
        require(policy.before[:2] != audit.before[:2], "same selected input")
        result = review_prepared(audit, policy)
        verify_inputs((policy, audit))
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("audit", type=Path)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--policy-sha256", required=True)
    args = parser.parse_args()
    try:
        result = review(args.audit, args.sha256, args.policy, args.policy_sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError,
            RecursionError, OverflowError):
        print("Gateway audit policy review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
