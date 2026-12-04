#!/usr/bin/env python3
"""Bounded public baseline quote sampling and offline review (F01.2.1).

No credentials, trading, candidate field assumptions or invented market events.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import time
from urllib.error import HTTPError, URLError

import eastmoney_observation_receipt as evidence
import probe_eastmoney_quotes as probe
from production_release_gate import identity, open_directory, read_regular, unique_pairs

ATTEMPTS = 6
MIN_SUCCESSES = 3
MIN_ADVANCES = 2
MAX_RETRIES = 2
TRANSIENT_STATUS = frozenset({408, 500, 502, 503, 504})
FIELDS = {
    "schema_version", "kind", "endpoint", "fields", "attempts_per_scope",
    "min_interval_seconds", "max_source_age_seconds", "max_consecutive_retries",
    "records", "market_event_qualified", "reconnect_qualified",
}
COMMON = {"scope", "sample", "received_unix_seconds",
          "started_monotonic_seconds", "ended_monotonic_seconds", "outcome"}
SUCCESS = COMMON | {"body_base64", "body_sha256"}
FAILURE = COMMON | {"failure_kind", "http_status"}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def classify(error):
    """Classify only selected retryable transport errors, never rate limits."""
    if isinstance(error, HTTPError):
        status = error.code
        error.close()
        if type(status) is int and status in TRANSIENT_STATUS:
            return "http", status
    elif isinstance(error, (TimeoutError, ConnectionError)):
        return "transport", None
    elif isinstance(error, URLError) and isinstance(error.reason, (TimeoutError, ConnectionError)):
        return "transport", None
    raise ValueError("nonretryable observation failure") from None


def baseline_fetch(scope):
    return probe.fetch(scope, candidate_fields=False)


def validate_attempt(item, scope, sample):
    require(type(item) is dict and item.get("outcome") in ("success", "transient_failure"),
            "invalid attempt outcome")
    ok = item["outcome"] == "success"
    require(set(item) == (SUCCESS if ok else FAILURE), "unexpected attempt fields")
    require(item["scope"] == scope and type(item["sample"]) is int
            and item["sample"] == sample, "attempt sequence mismatch")
    start = evidence.clock(item["started_monotonic_seconds"])
    end = evidence.clock(item["ended_monotonic_seconds"])
    received = evidence.clock(item["received_unix_seconds"])
    require(start <= end, "attempt clock regressed")
    if ok:
        raw = evidence.decode_body(item)
        data = probe.parse(raw, scope, received, candidate_fields=False)
    else:
        kind, status = item["failure_kind"], item["http_status"]
        require((kind == "http" and type(status) is int and status in TRANSIENT_STATUS)
                or (kind == "transport" and status is None),
                "unexpected retry classification")
        data = None
    return start, end, received, data


class ScopeProgress:
    """One bounded attempt sequence, with successful-source continuity."""

    def __init__(self, scope):
        self.scope = scope
        self.attempts = 0
        self.successes = 0
        self.advances = 0
        self.duplicates = 0
        self.failures = 0
        self.consecutive_failures = 0
        self.recovered = 0
        self.advanced_after_failure = 0
        self.pending_advance = False
        self.previous = None

    def add(self, data):
        require(self.attempts < ATTEMPTS, "attempt budget exceeded")
        self.attempts += 1
        if data is None:
            self.failures += 1
            self.consecutive_failures += 1
            require(self.consecutive_failures <= MAX_RETRIES, "consecutive retry budget exhausted")
            if self.previous is not None:
                self.pending_advance = True
            return
        self.successes += 1
        if self.consecutive_failures:
            self.recovered += 1
            self.consecutive_failures = 0
        if self.previous is not None:
            stamp = data["f86"]
            old = self.previous["f86"]
            require(stamp >= old, "regressed source timestamp")
            if stamp == old:
                require(data == self.previous, "conflicting source timestamp")
                self.duplicates += 1
            else:
                self.advances += 1
                if self.pending_advance:
                    self.advanced_after_failure += 1
                    self.pending_advance = False
        self.previous = data

    def finish(self):
        require(self.attempts == ATTEMPTS and self.successes >= MIN_SUCCESSES
                and self.advances >= MIN_ADVANCES, "insufficient sustained source observations")
        require(not self.consecutive_failures, "terminal transient failure")
        require(not self.pending_advance, "no advancing observation after failure")
        return {
            "scope": self.scope, "attempts": self.attempts, "successful_responses": self.successes,
            "advancing_observations": self.advances, "duplicates": self.duplicates,
            "transient_failures": self.failures, "recovered_failure_sequences": self.recovered,
            "advances_after_failure": self.advanced_after_failure,
            "last_source_timestamp": self.previous["f86"],
        }


def envelope(records):
    return {
        "schema_version": 1, "kind": "eastmoney_sustained_baseline_receipt",
        "endpoint": probe.ENDPOINT, "fields": probe.BASE_FIELDS,
        "attempts_per_scope": ATTEMPTS, "min_interval_seconds": probe.INTERVAL,
        "max_source_age_seconds": probe.MAX_AGE, "max_consecutive_retries": MAX_RETRIES,
        "records": records, "market_event_qualified": False, "reconnect_qualified": False,
    }


def validate(receipt):
    require(type(receipt) is dict and set(receipt) == FIELDS, "unexpected receipt fields")
    for field, expected in envelope([]).items():
        if field != "records":
            require(type(receipt[field]) is type(expected) and receipt[field] == expected,
                    "unexpected receipt policy")
    items = receipt["records"]
    require(type(items) is list and len(items) == len(probe.SCOPES) * ATTEMPTS,
            "incomplete attempt sequence")
    summaries = []
    last_end = last_received = None
    for index, scope in enumerate(probe.SCOPES):
        progress = ScopeProgress(scope)
        for sample in range(ATTEMPTS):
            item = items[index * ATTEMPTS + sample]
            start, end, received, data = validate_attempt(item, scope, sample)
            if last_end is not None:
                require(start - last_end >= probe.INTERVAL, "recorded attempt cadence too short")
                require(received >= last_received, "recorded wall clock regressed")
            last_end, last_received = end, received
            progress.add(data)
        summaries.append(progress.finish())
    return summaries


def canonical(receipt):
    raw = (json.dumps(receipt, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, allow_nan=False) + "\n").encode("ascii")
    require(0 < len(raw) <= evidence.MAX_RECEIPT, "receipt exceeds byte limit")
    return raw


def collect(fetcher=baseline_fetch, sleep=time.sleep, wall=time.time, monotonic=time.monotonic):
    records = []
    last_end = last_received = None
    for scope in probe.SCOPES:
        progress = ScopeProgress(scope)
        for sample in range(ATTEMPTS):
            if records:
                sleep(probe.INTERVAL)
            start = evidence.clock(monotonic())
            if last_end is not None:
                require(start - last_end >= probe.INTERVAL, "attempt cadence too short")
            try:
                body = fetcher(scope)
            except (OSError, URLError) as error:
                kind, status = classify(error)
                item = {"scope": scope, "sample": sample, "outcome": "transient_failure",
                        "failure_kind": kind, "http_status": status,
                        "received_unix_seconds": evidence.clock(wall()),
                        "started_monotonic_seconds": start,
                        "ended_monotonic_seconds": evidence.clock(monotonic())}
            else:
                received, ended = wall(), monotonic()
                item = evidence.record(scope, sample, body, received, start, ended)
                item["outcome"] = "success"
            _, end, received, data = validate_attempt(item, scope, sample)
            if last_received is not None:
                require(received >= last_received, "wall clock regressed")
            last_end, last_received = end, received
            progress.add(data)
            records.append(item)
        progress.finish()
    receipt = envelope(records)
    validate(receipt)
    return canonical(receipt)


def review(path, selected_digest):
    require(evidence.digest(selected_digest), "invalid selected receipt digest")
    path = Path(path).absolute()
    parent = open_directory(path.parent)
    try:
        parent_before = identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = identity(os.fstat(fd))
            raw = bytearray()
            read_regular(fd, evidence.MAX_RECEIPT, raw.extend)
            require(hashlib.sha256(raw).hexdigest() == selected_digest, "receipt digest mismatch")
            receipt = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                                 parse_constant=probe.invalid_constant)
            summaries = validate(receipt)
            require(canonical(receipt) == raw, "noncanonical receipt")
            evidence.check_identity(parent, path, fd, before, parent_before)
        finally:
            os.close(fd)
    finally:
        os.close(parent)
    return {
        "schema_version": 1, "kind": "offline_eastmoney_sustained_baseline_review",
        "receipt_sha256": selected_digest, "scopes": summaries,
        "original_success_body_bytes_verified": True,
        "recorded_attempt_contract_verified": True,
        "live_source_authenticated": False, "market_event_qualified": False,
        "reconnect_qualified": False, "deployment_authorized": False,
    }


def qualify(path):
    # Refuse an already existing destination before contacting the source;
    # retain() also exclusively creates the file to close the race.
    require(not os.path.lexists(path), "receipt destination exists")
    raw = collect()
    selected = evidence.retain(path, raw)
    return review(path, selected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    live = sub.add_parser("qualify")
    live.add_argument("receipt", type=Path)
    offline = sub.add_parser("verify")
    offline.add_argument("receipt", type=Path)
    offline.add_argument("--sha256", required=True)
    args = parser.parse_args()
    try:
        result = qualify(args.receipt) if args.command == "qualify" else review(args.receipt, args.sha256)
    except (ValueError, OSError, TypeError, KeyError, RecursionError, OverflowError):
        print("Sustained Eastmoney observation refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
