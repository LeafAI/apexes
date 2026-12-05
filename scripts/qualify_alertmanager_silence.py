#!/usr/bin/env python3
"""Qualify a narrowly selected synthetic Alertmanager silence and release.

Uses a fresh loopback-only broker and webhook, never a deployment receiver.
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
from urllib.request import Request, build_opener, ProxyHandler
from uuid import UUID

import qualify_alertmanager_routing as routing
from qualify_monitoring_chain import check_version, wait_for
from production_release_gate import unique_pairs

DEADLINE = 45
SUPPRESSION_SECONDS = 3
SELECTED = ("warn", "engine-a", routing.WARN)
CONTROLS = (("page", "engine-a", routing.PAGE), ("warn", "engine-b", routing.WARN))
TARGETS = (SELECTED, *CONTROLS)
MATCHERS = {"alertname": routing.WARN, "severity": "warn",
            "job": "apexes-engine", "instance": "engine-a"}
CREATOR = "apexes-synthetic-qualification"
COMMENT = "synthetic bounded silence"
require = routing.require


def configuration(address):
    config = routing.configuration(address)
    # Test silence independently of inhibition; same-instance page stays live.
    config["inhibit_rules"] = []
    return config


def silence_payload(start, end):
    require(start.tzinfo is not None and end > start, "invalid silence interval")
    return {
        "matchers": [{"name": name, "value": value, "isRegex": False, "isEqual": True}
                     for name, value in MATCHERS.items()],
        "startsAt": start.isoformat(), "endsAt": end.isoformat(),
        "createdBy": CREATOR, "comment": COMMENT,
    }


def silence_id(value):
    require(type(value) is str and len(value) == 36 and str(UUID(value)) == value,
            "invalid selected silence ID")
    return value


def decode(raw):
    require(type(raw) is bytes and 0 < len(raw) <= routing.MAX_BODY, "invalid API response size")
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                      parse_constant=lambda _: require(False, "invalid JSON constant"))


def api(address, method, path, payload=None):
    routing.validate_address(address)
    allowed = ((method == "POST" and path == "/api/v2/silences") or
               (method == "GET" and path == "/api/v2/alerts"))
    if method in ("GET", "DELETE") and path.startswith("/api/v2/silence/"):
        silence_id(path.removeprefix("/api/v2/silence/"))
        allowed = True
    require(allowed and (payload is not None) == (method == "POST"), "unexpected API operation")
    body = None if payload is None else json.dumps(payload, allow_nan=False).encode()
    req = Request("http://" + address + path, data=body, method=method,
                  headers={"Content-Type": "application/json"})
    opener = build_opener(ProxyHandler({}), routing.NoRedirect())
    with opener.open(req, timeout=2) as response:
        raw = response.read(routing.MAX_BODY+1)
        require(len(raw) <= routing.MAX_BODY, "oversized API response")
        if method == "DELETE":
            require(not raw, "unexpected silence deletion body")
            return None
        return decode(raw)


def validate_silence(value, selected, start, end, created_before, state, release_at=None):
    require(state in ("active", "expired"), "invalid selected silence state")
    require(type(value) is dict and value["id"] == selected, "silence identity mismatch")
    require(value["createdBy"] == CREATOR and value["comment"] == COMMENT,
            "unexpected silence metadata")
    matchers = value["matchers"]
    require(type(matchers) is list and len(matchers) == len(MATCHERS), "unexpected matcher count")
    seen = {}
    for item in matchers:
        require(type(item) is dict and set(item) == {"name", "value", "isRegex", "isEqual"},
                "unexpected matcher shape")
        name = item["name"]
        require(type(name) is str and name in MATCHERS and name not in seen and
                item["isRegex"] is False and item["isEqual"] is True,
                "unexpected selected silence matcher")
        seen[name] = item["value"]
    require(seen == MATCHERS, "selected silence scope changed")
    actual_start, actual_end = routing.timestamp(value["startsAt"]), routing.timestamp(value["endsAt"])
    # Alertmanager normalizes a past start to creation time and its v2 API
    # serializes millisecond timestamps. Bound the normalized start by the
    # actual local POST interval; don't require an exact echo of a past start.
    require(start <= actual_start <= created_before and actual_start <= actual_end <= end,
            "silence interval changed")
    observed = value["status"]["state"]
    require(observed in ("active", "pending", "expired"), "unexpected silence state")
    if state == "active":
        require(actual_end == end, "silence prematurely expired")
    elif observed == "expired":
        require(release_at is not None and release_at - timedelta(milliseconds=1) <= actual_end < end,
                "silence expired outside selected release")
    return observed == state


def alert_states(values, selected, *, released=False):
    """Observe the same exact three synthetic alerts, without allowing other suppression."""
    require(type(values) is list and len(values) <= len(TARGETS), "unexpected alert set")
    states = {}
    for item in values:
        labels = item["labels"]
        require(type(labels) is dict and set(labels) == {"alertname", "severity", "job", "instance"}
                and labels["job"] == "apexes-engine", "unexpected alert identity")
        target = (labels["severity"], labels["instance"], labels["alertname"])
        require(target in TARGETS and target not in states, "unexpected or duplicate active alert")
        status = item["status"]
        muted = status["silencedBy"]
        inhibited = status["inhibitedBy"]
        require(type(muted) is list and inhibited == [] and
                muted in ([], [selected]), "unexpected suppression source")
        require(status["state"] in ("active", "suppressed", "unprocessed"), "unexpected alert state")
        if target != SELECTED:
            require(not muted and status["state"] != "suppressed", "control alert suppressed")
        states[target] = (status["state"], muted)
    expected = {target: ("active", []) for target in TARGETS}
    if not released:
        expected[SELECTED] = ("suppressed", [selected])
    return states == expected


@dataclass(frozen=True)
class Notification:
    target: tuple
    phase: str
    start: datetime
    end: datetime
    observed: datetime


class Capture(routing.Capture):
    def __init__(self, start, expiry, now=lambda: datetime.now(timezone.utc)):
        super().__init__(expected={routing.PAGE: "page", routing.WARN: "warn"})
        require(start.tzinfo is not None and expiry > start, "invalid alert interval")
        self.start, self.expiry, self.now = start, expiry, now
        self.release_at = self.resolved_at = None
        self.notifications = []

    def observe(self, receiver, payload):
        route, instance, group = self.decode_batch(receiver, payload)
        require(len(group) == 1, "unexpected combined notification")
        name, phase, start, end = group[0]
        target = (route, instance, name)
        require(target in TARGETS and start == self.start, "unexpected notification identity")
        with self.lock:
            require(not self.error and len(self.notifications) < routing.MAX_BATCHES,
                    "invalid notification capacity")
            now = self.now()
            require(now >= start and (not self.notifications or now >= self.notifications[-1].observed),
                    "notification clock regressed")
            if target == SELECTED:
                require(self.release_at is not None and now >= self.release_at,
                        "silenced warning escaped")
            if phase == "firing":
                require(end in (self.expiry, datetime.min.replace(tzinfo=timezone.utc)),
                        "unexpected firing expiry")
            else:
                require(self.resolved_at is not None and self.resolved_at <= end <= now,
                        "unexpected resolved boundary")
                require(any(n.target == target and n.phase == "firing" for n in self.notifications),
                        "resolution without firing")
            self.notifications.append(Notification(target, phase, start, end, now))
        return 200

    def snapshot(self):
        with self.lock:
            require(not self.error, "webhook protocol refused")
            return tuple(self.notifications)

    def begin_release(self):
        with self.lock:
            require(not self.error and self.release_at is None, "invalid release transition")
            require(all(find(self.notifications, target, "firing") for target in CONTROLS),
                    "missing control firing")
            require(not find(self.notifications, SELECTED, "firing"), "silenced warning escaped")
            self.release_at = self.now()
            return self.release_at

    def begin_resolution(self):
        with self.lock:
            require(not self.error and self.release_at is not None and self.resolved_at is None,
                    "invalid resolution transition")
            require(all(find(self.notifications, target, "firing") for target in TARGETS),
                    "missing firing before resolution")
            self.resolved_at = self.now()
            require(self.release_at <= self.resolved_at < self.expiry, "invalid resolution interval")
            return self.resolved_at


def find(notifications, target, phase):
    return next((n for n in notifications if n.target == target and n.phase == phase), None)


def observe_suppression(child, deadline, capture, predicate, *, clock=time.monotonic, sleep=time.sleep):
    """Require a continuous sampled suppression interval after control delivery."""
    start = clock()
    polls = 0
    while clock() - start < SUPPRESSION_SECONDS:
        require(clock() < deadline and child.poll() is None, "suppression observation deadline")
        require(predicate(), "selected silence not effective")
        require(not find(capture.snapshot(), SELECTED, "firing"), "silenced warning escaped")
        polls += 1
        sleep(0.15)
    require(clock() < deadline and child.poll() is None and predicate() and
            not find(capture.snapshot(), SELECTED, "firing") and clock() < deadline,
            "selected silence lost")
    return polls + 1


def receipt(config_bytes, capture, polls):
    items = capture.snapshot()
    require(type(polls) is int and polls >= 2 and capture.release_at is not None
            and capture.resolved_at is not None, "incomplete silence observations")
    observations = []
    for target in TARGETS:
        first, resolved = (find(items, target, phase) for phase in ("firing", "resolved"))
        require(first is not None and resolved is not None and
                first.start == resolved.start == capture.start and
                first.observed <= capture.resolved_at <= resolved.end <= resolved.observed,
                "incomplete selected lifecycle")
        if target == SELECTED:
            require(first.observed >= capture.release_at, "warning delivered before release")
        else:
            require(first.observed <= capture.release_at, "missing independent control delivery")
        observations.append({"receiver": target[0], "instance": target[1], "alert": target[2],
                             "firing_observed_at": first.observed.isoformat(),
                             "resolved_observed_at": resolved.observed.isoformat(),
                             "starts_at": first.start.isoformat(), "ends_at": resolved.end.isoformat()})
    return {"schema_version": 1, "kind": "synthetic_alertmanager_silence_release",
            "alertmanager_version": routing.VERSION, "configuration_sha256": hashlib.sha256(config_bytes).hexdigest(),
            "selected_exact_matchers": MATCHERS, "suppression_min_seconds": SUPPRESSION_SECONDS,
            "suppression_polls": polls, "release_requested_at": capture.release_at.isoformat(),
            "resolution_requested_at": capture.resolved_at.isoformat(),
            "notification_count": len(items), "lifecycles": observations,
            "external_pager_qualified": False, "operator_acknowledgement_qualified": False,
            "deployment_authorized": False}


def exercise(child, address, capture):
    deadline = time.monotonic() + DEADLINE
    def wait(label, predicate):
        return wait_for((child,), deadline, label, predicate)
    def submit(end):
        routing.request(address, "/api/v2/alerts", [
            routing.alert(name, route, instance, capture.start, end)
            for route, instance, name in TARGETS])
    wait("Alertmanager ready", lambda: routing.request(address, "/-/ready"))
    now = datetime.now(timezone.utc)
    start = now.replace(microsecond=now.microsecond // 1000 * 1000) - timedelta(seconds=1)
    end = start + timedelta(minutes=5)
    created = api(address, "POST", "/api/v2/silences", silence_payload(start, end))
    require(type(created) is dict and set(created) == {"silenceID"}, "unexpected silence response")
    created_before = datetime.now(timezone.utc)
    selected = silence_id(created["silenceID"])
    path = "/api/v2/silence/" + selected
    wait("selected active silence", lambda: validate_silence(
        api(address, "GET", path), selected, start, end, created_before, "active"))
    submit(capture.expiry)
    for target in CONTROLS:
        wait("control firing", lambda: find(capture.snapshot(), target, "firing"))
    def suppressed():
        return alert_states(api(address, "GET", "/api/v2/alerts"), selected)
    wait("selected warning suppressed", suppressed)
    polls = observe_suppression(child, deadline, capture, suppressed)
    release_at = capture.begin_release()
    api(address, "DELETE", path)
    wait("selected silence expired", lambda: validate_silence(
        api(address, "GET", path), selected, start, end, created_before, "expired", release_at))
    wait("selected warning active", lambda: alert_states(
        api(address, "GET", "/api/v2/alerts"), selected, released=True))
    wait("released warning firing", lambda: find(capture.snapshot(), SELECTED, "firing"))
    submit(capture.begin_resolution())
    for target in TARGETS:
        wait("selected resolution", lambda: find(capture.snapshot(), target, "resolved"))
    require(child.poll() is None, "Alertmanager exited unexpectedly")
    return polls


def qualify(binary):
    binary = check_version(binary, "alertmanager", routing.VERSION)
    start = datetime.now(timezone.utc) - timedelta(seconds=1)
    capture = Capture(start, start+timedelta(minutes=5))
    with tempfile.TemporaryDirectory(prefix="apexes-silence-") as directory, routing.webhook(capture) as sink:
        root = Path(directory)
        config = root / "alertmanager.yml"
        config_bytes = json.dumps(configuration(sink), sort_keys=True).encode()
        config.write_bytes(config_bytes)
        with routing.process(binary, root, config) as (child, address):
            polls = exercise(child, address, capture)
        return receipt(config_bytes, capture, polls)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--alertmanager", type=Path, required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(qualify(args.alertmanager), indent=2, sort_keys=True))
    except (ValueError, RuntimeError, OSError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print("Alertmanager silence qualification refused: " + type(error).__name__, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
