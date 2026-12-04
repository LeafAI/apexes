#!/usr/bin/env python3
"""Offline review of a selected, quiescent gateway-only audit JSONL file."""

import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import uuid

from production_release_gate import identity, open_directory, read_regular

MAX_BYTES = 64 * 1024 * 1024
MAX_LINE_BYTES = 4096
MAX_RECORDS = 250_000
MAX_SESSIONS = 100_000
HEX = re.compile(r"[0-9a-f]{64}")
TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]"
    r"(?:\.[0-9]{1,9})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)
ROUTES = {
    "market": "market-shared",
    "metrics": "metrics-shared",
    "dex-history": "dex-history-shared",
    "dex-live": "dex-live-shared",
}
REASONS = (
    "peer_close", "peer_eof", "receive_failed", "send_failed",
    "serialization_failed", "replay_unavailable", "replay_failed",
    "lagged", "source_closed",
)
RECORD_FIELDS = {"ts", "actor", "action", "detail"}
ACCESS_FIELDS = {"route", "authorized", "status"}
SESSION_FIELDS = {"route", "session_id", "replay_requested"}


class ReviewError(ValueError):
    """Invalid or incomplete selected audit evidence."""


def require(condition, reason):
    if not condition:
        raise ReviewError(reason)


def unique(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON field")
        result[key] = value
    return result


def invalid_number(_):
    raise ReviewError("unexpected JSON number")


def parse_record(raw, *, allow_string_detail=False):
    require(0 < len(raw) <= MAX_LINE_BYTES, "audit record size outside bounds")
    require(b"\r" not in raw, "unexpected carriage return")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique,
                       parse_float=invalid_number, parse_constant=invalid_number)
    require(type(value) is dict and set(value) == RECORD_FIELDS,
            "unexpected record fields")
    timestamp = value["ts"]
    require(type(timestamp) is str and TIMESTAMP.fullmatch(timestamp),
            "invalid audit timestamp")
    # Parse calendar/timezone semantics, not clock monotonicity: concurrent
    # records and clock corrections can legitimately reorder timestamps.
    try:
        datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    except ValueError:
        raise ReviewError("invalid audit timestamp") from None
    require(type(value["actor"]) is str and type(value["action"]) is str
            and (type(value["detail"]) is dict or (allow_string_detail and type(value["detail"]) is str)),
            "invalid record types")
    return value


def session_id(value):
    require(type(value) is str and len(value) == 36, "invalid session ID")
    try:
        parsed = uuid.UUID(value)
    except ValueError:
        raise ReviewError("invalid session ID") from None
    require(str(parsed) == value and parsed.version == 4
            and parsed.variant == uuid.RFC_4122, "invalid session ID")
    return value


class Accumulator:
    """Validate observations without inventing request/session correlations."""

    def __init__(self):
        self.records = 0
        self.routes = {
            route: {"authorized": 0, "denied": 0, "statuses": Counter()}
            for route in ROUTES
        }
        self.upgrades = Counter()
        self.opens = Counter()
        self.replay_requested = 0
        self.closed_reasons = Counter()
        # Retain closed IDs too so reusing an ID after closure is refused.
        self.sessions = {}

    def add(self, record):
        self.records += 1
        require(self.records <= MAX_RECORDS, "too many audit records")
        action = record["action"]
        if action == "gateway_access":
            self.access(record["actor"], record["detail"])
        elif action in ("gateway_session_open", "gateway_session_close"):
            self.session(record["actor"], action, record["detail"])
        else:
            raise ReviewError("unexpected gateway action")

    def access(self, actor, detail):
        require(set(detail) == ACCESS_FIELDS, "unexpected access fields")
        route = detail["route"]
        require(type(route) is str and route in ROUTES, "unknown access route")
        authorized, status = detail["authorized"], detail["status"]
        require(type(authorized) is bool, "invalid authorization observation")
        require(type(status) is int and 100 <= status <= 599,
                "invalid HTTP status")
        if authorized:
            require(actor in ("anonymous", ROUTES[route]), "access actor mismatch")
        else:
            require(actor == "denied" and status == 401, "denied access mismatch")
        counts = self.routes[route]
        counts["authorized" if authorized else "denied"] += 1
        counts["statuses"][status] += 1
        if authorized and route == "market" and status == 101:
            self.upgrades[actor] += 1

    def session(self, actor, action, detail):
        closing = action == "gateway_session_close"
        fields = SESSION_FIELDS | ({"reason"} if closing else set())
        require(set(detail) == fields, "unexpected session fields")
        require(detail["route"] == "market" and actor in ("anonymous", "market-shared"),
                "session route or actor mismatch")
        replay = detail["replay_requested"]
        require(type(replay) is bool, "invalid replay observation")
        identifier = session_id(detail["session_id"])
        if closing:
            reason = detail["reason"]
            require(type(reason) is str and reason in REASONS, "unknown close reason")
            require(identifier in self.sessions, "close without preceding open")
            previous_actor, previous_replay, closed = self.sessions[identifier]
            require(not closed, "duplicate session close")
            require((actor, replay) == (previous_actor, previous_replay),
                    "session identity mismatch")
            self.sessions[identifier] = (actor, replay, True)
            self.closed_reasons[reason] += 1
        else:
            require(identifier not in self.sessions, "duplicate session open")
            require(len(self.sessions) < MAX_SESSIONS, "too many audit sessions")
            self.sessions[identifier] = (actor, replay, False)
            self.opens[actor] += 1
            self.replay_requested += int(replay)

    def report(self, digest):
        require(self.records > 0, "empty audit selection")
        actors = ("anonymous", "market-shared")
        missing = Counter(actor for actor, _, closed in self.sessions.values() if not closed)
        closed = sum(self.closed_reasons.values())
        return {
            "schema_version": 1,
            "kind": "gateway_audit_review",
            "audit_sha256": digest,
            "record_count": self.records,
            "routes": {
                route: {
                    "authorized": counts["authorized"],
                    "denied": counts["denied"],
                    "statuses": {str(k): v for k, v in sorted(counts["statuses"].items())},
                } for route, counts in self.routes.items()
            },
            "sessions": {
                "opened": len(self.sessions),
                "closed": closed,
                "without_recorded_close": len(self.sessions) - closed,
                "replay_requested": self.replay_requested,
                "close_reasons": {reason: self.closed_reasons[reason] for reason in REASONS},
                "by_actor": {
                    actor: {
                        "upgrade_observations": self.upgrades[actor],
                        "open_observations": self.opens[actor],
                        "without_recorded_close": missing[actor],
                        # Aggregate discrepancy only. Access rows lack session IDs.
                        "upgrade_minus_open": self.upgrades[actor] - self.opens[actor],
                    } for actor in actors
                },
            },
            "selected_bytes_verified": True,
            "record_schema_verified": True,
            "request_session_correlation_verified": False,
            "audit_completeness_verified": False,
            "independently_attested": False,
            "deployment_authorized": False,
        }


class Stream:
    """Incremental bounded parsing; hash exact bytes including line endings."""

    def __init__(self, accumulator=None, record_parser=parse_record):
        self.digest = hashlib.sha256()
        self.pending = bytearray()
        self.accumulator = Accumulator() if accumulator is None else accumulator
        self.record_parser = record_parser

    def consume(self, block):
        self.digest.update(block)
        start = 0
        while start < len(block):
            end = block.find(b"\n", start)
            if end == -1:
                self.extend(block[start:])
                return
            self.extend(block[start:end])
            self.accumulator.add(self.record_parser(bytes(self.pending)))
            self.pending.clear()
            start = end + 1

    def extend(self, data):
        require(len(self.pending) + len(data) <= MAX_LINE_BYTES,
                "audit record size outside bounds")
        self.pending.extend(data)

    def finish(self, expected):
        require(not self.pending, "unterminated audit record")
        require(self.digest.hexdigest() == expected, "audit digest mismatch")
        return self.accumulator.report(expected)


def review(path, expected, *, accumulator=None, record_parser=parse_record):
    """Read selected bytes without following symlinks; never modify the file."""
    require(type(expected) is str and HEX.fullmatch(expected), "invalid audit digest")
    path = Path(path).absolute()
    parent = open_directory(path.parent)
    try:
        before_parent = identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                     dir_fd=parent)
        try:
            before = identity(os.fstat(fd))
            stream = Stream(accumulator, record_parser)
            read_regular(fd, MAX_BYTES, stream.consume)
            result = stream.finish(expected)
            require(before == identity(os.fstat(fd))
                    == identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
                    "audit file changed")
            require(before_parent == identity(os.fstat(parent))
                    == identity(path.parent.lstat()), "audit directory changed")
            return result
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("audit", type=Path)
    parser.add_argument("--sha256", required=True,
                        help="digest retained independently from this audit file")
    args = parser.parse_args()
    try:
        result = review(args.audit, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError,
            RecursionError, OverflowError):
        # Untrusted rows may contain sensitive values. Never echo them.
        print("Gateway audit review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
