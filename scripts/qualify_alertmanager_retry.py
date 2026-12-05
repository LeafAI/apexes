#!/usr/bin/env python3
"""Qualify Alertmanager retry of synthetic firing and resolved webhook deliveries.

This drill uses only ephemeral loopback processes and deliberately returns 503
before accepting a selected page. It does not configure a production receiver.
"""
import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

import qualify_alertmanager_routing as routing
from qualify_monitoring_chain import check_version, wait_for

DEADLINE = 80
FAILURES = 2
PAGE_TARGET = ("page", "engine-a", routing.PAGE)
WARN_TARGET = ("warn", "engine-b", routing.WARN)
TARGETS = (PAGE_TARGET, WARN_TARGET)
PHASES = ("firing", "resolved")


def configuration(address):
    config = routing.configuration(address)
    # A bounded but generous notification context permits multiple retry attempts.
    # The 1h repeat interval is much longer than the entire drill: the selected
    # successes cannot be explained by the ordinary periodic notification repeat.
    config["route"]["group_interval"] = "15s"
    config["inhibit_rules"] = []
    return config


@dataclass(frozen=True)
class Attempt:
    receiver: str
    instance: str
    alert: str
    phase: str
    start: datetime
    end: datetime
    response: int
    observed_at: datetime

    @property
    def target(self):
        return self.receiver, self.instance, self.alert

    @property
    def identity(self):
        return self.target, self.phase, self.start, self.end


def selected(attempts, target, phase):
    return tuple(a for a in attempts if a.target == target and a.phase == phase)


def expected_failures(target):
    routing.require(target in TARGETS, "unexpected retry target")
    return FAILURES if target == PAGE_TARGET else 0


def verify_phase(attempts, target, phase, start, boundary=None):
    """Validate the complete selected attempt history, without assuming exactly-once."""
    routing.require(phase in PHASES, "invalid retry phase")
    events = selected(attempts, target, phase)
    failures = expected_failures(target)
    if not events:
        return False
    prefix = min(len(events), failures)
    routing.require(tuple(a.response for a in events[:prefix]) == (503,) * prefix,
                    "missing deliberate failures")
    routing.require(all(a.response == 200 for a in events[failures:]),
                    "missing successful response after failures")
    first = events[0]
    routing.require(first.start == start and all(a.identity == first.identity for a in events),
                    "retry changed alert lifecycle")
    routing.require(all(a.observed_at >= start for a in events), "invalid observation time")
    routing.require(all(a.observed_at <= b.observed_at for a, b in zip(events, events[1:])),
                    "reversed attempt observations")
    if phase == "resolved":
        routing.require(boundary is not None and first.end >= boundary and
                        all(a.observed_at >= boundary and a.observed_at >= a.end for a in events),
                        "invalid resolution evidence")
    else:
        routing.require(first.end == datetime.min.replace(tzinfo=timezone.utc) or first.end >= start,
                        "invalid firing expiry")
    return len(events) > failures


class RetryCapture(routing.Capture):
    """Validate first, then atomically choose and record a synthetic HTTP response."""

    def __init__(self, start, expiry):
        super().__init__(expected={routing.PAGE: "page", routing.WARN: "warn"})
        routing.require(start.tzinfo is not None and expiry > start, "invalid alert window")
        self.start = start
        self.expiry = expiry
        self.boundary = None
        self.attempts = []

    def observe(self, receiver, payload):
        route, instance, group = self.decode_batch(receiver, payload)
        routing.require(len(group) == 1, "unexpected combined retry notification")
        name, phase, start, end = group[0]
        target = (route, instance, name)
        budget = expected_failures(target)
        routing.require(start == self.start, "unexpected alert start")
        with self.lock:
            routing.require(not self.error, "webhook protocol refused")
            routing.require(len(self.attempts) < routing.MAX_BATCHES, "retry capacity exceeded")
            previous = selected(self.attempts, target, phase)
            now = datetime.now(timezone.utc)
            if phase == "firing":
                routing.require(end in (self.expiry, datetime.min.replace(tzinfo=timezone.utc)),
                                "unexpected firing expiry")
            else:
                routing.require(self.boundary is not None and self.boundary <= end <= now,
                                "unexpected resolved boundary")
                routing.require(verify_phase(self.attempts, target, "firing", self.start),
                                "resolution before accepted firing")
            response = 503 if len(previous) < budget else 200
            attempt = Attempt(route, instance, name, phase, start, end, response, now)
            routing.require(not previous or previous[0].identity == attempt.identity,
                            "retry changed alert identity")
            self.attempts.append(attempt)
            return response

    def snapshot(self):
        with self.lock:
            routing.require(not self.error, "webhook protocol refused")
            return tuple(self.attempts)

    def begin_resolution(self, boundary):
        with self.lock:
            routing.require(not self.error and self.boundary is None, "invalid resolution transition")
            routing.require(self.start <= boundary < self.expiry, "invalid resolution window")
            routing.require(all(verify_phase(self.attempts, target, "firing", self.start)
                                for target in TARGETS), "firing not accepted")
            self.boundary = boundary


def receipt(config_bytes, attempts, start, boundary):
    routing.require(type(attempts) in (tuple, list) and 0 < len(attempts) <= routing.MAX_BATCHES,
                    "invalid attempt count")
    routing.require(all(a.target in TARGETS and a.phase in PHASES for a in attempts),
                    "unexpected attempt identity")
    routing.require(start <= boundary, "invalid incident boundary")
    routing.require(all(a.observed_at <= b.observed_at for a, b in zip(attempts, attempts[1:])),
                    "reversed receipt observations")
    records = []
    for target in TARGETS:
        for phase in PHASES:
            routing.require(verify_phase(attempts, target, phase, start, boundary),
                            "incomplete selected retry history")
            events = selected(attempts, target, phase)
            if phase == "firing":
                routing.require(events[expected_failures(target)].observed_at <= boundary,
                                "firing not accepted before resolution")
            records.append({
                "receiver": target[0], "instance": target[1], "alert": target[2],
                "phase": phase, "starts_at": events[0].start.isoformat(),
                "ends_at": events[0].end.isoformat(),
                "responses": [a.response for a in events],
                "first_accepted_at": events[expected_failures(target)].observed_at.isoformat(),
            })
    return {
        "schema_version": 1,
        "kind": "synthetic_alertmanager_webhook_retry",
        "alertmanager_version": routing.VERSION,
        "configuration_sha256": hashlib.sha256(config_bytes).hexdigest(),
        "resolution_boundary": boundary.isoformat(),
        "attempts": len(attempts), "deliberate_503_responses": sum(a.response == 503 for a in attempts),
        "accepted_200_responses": sum(a.response == 200 for a in attempts),
        "lifecycles": records,
        "external_pager_qualified": False, "exactly_once_qualified": False,
        "deployment_authorized": False,
    }


def exercise(child, address, capture):
    deadline = time.monotonic() + DEADLINE

    def wait(label, predicate):
        return wait_for((child,), deadline, label, predicate)

    def submit(end):
        routing.request(address, "/api/v2/alerts", [
            routing.alert(name, route, instance, capture.start, end)
            for route, instance, name in TARGETS])

    wait("Alertmanager ready", lambda: routing.request(address, "/-/ready"))
    submit(capture.expiry)
    for target in TARGETS:
        wait("accepted firing " + target[0], lambda: verify_phase(
            capture.snapshot(), target, "firing", capture.start))
    boundary = datetime.now(timezone.utc)
    capture.begin_resolution(boundary)
    submit(boundary)
    for target in TARGETS:
        wait("accepted resolved " + target[0], lambda: verify_phase(
            capture.snapshot(), target, "resolved", capture.start, boundary))
    routing.require(child.poll() is None, "Alertmanager exited unexpectedly")
    return boundary


def qualify(binary):
    binary = check_version(binary, "alertmanager", routing.VERSION)
    start = datetime.now(timezone.utc) - timedelta(seconds=1)
    capture = RetryCapture(start, start + timedelta(minutes=5))
    with tempfile.TemporaryDirectory(prefix="apexes-webhook-retry-") as directory, \
            routing.webhook(capture) as sink:
        root = Path(directory)
        config = root / "alertmanager.yml"
        config_bytes = json.dumps(configuration(sink), sort_keys=True).encode()
        config.write_bytes(config_bytes)
        with routing.process(binary, root, config) as (child, address):
            boundary = exercise(child, address, capture)
        return receipt(config_bytes, capture.snapshot(), start, boundary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--alertmanager", type=Path, required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(qualify(args.alertmanager), indent=2, sort_keys=True))
    except (ValueError, RuntimeError, OSError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print("Alertmanager retry qualification refused: " + type(error).__name__, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
