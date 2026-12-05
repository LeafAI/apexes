#!/usr/bin/env python3
"""Real synthetic Prometheus/Alertmanager outage rule qualification.

Only loopback fixtures, no deployed engine or external notification target.
"""
import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import subprocess
import sys
import time
from urllib.parse import urlencode

import qualify_alertmanager_routing as routing
import qualify_monitoring_chain as chain
import qualify_monitoring_delivery as delivery

DOWN = "ApexesEngineDown"
MISSING = "ApexesEngineHealthTelemetryMissing"
ALERTS = (DOWN, MISSING)
HOLD_SECONDS = 60
DEADLINE = 190
IDLE = "apexes_market_data_idle_seconds"


class Exporter(delivery.Fixture):
    def __init__(self):
        super().__init__()
        self.missing = False

    def mode(self, mode):
        chain.require(mode in ("healthy", "denied", "missing"), "invalid exporter mode")
        with self.lock:
            self.deny = mode == "denied"
            self.missing = mode == "missing"

    def scrape(self, authorization):
        with self.lock:
            if self.deny or authorization != "Bearer " + delivery.TOKEN:
                self.denied += 1
                return None
            self.accepted += 1
            body = "apexes_kill_switch_engaged 0\napexes_unflattened_positions 0\n"
            if not self.missing:
                body += IDLE + " 0\n"
            return body.encode("ascii")


def capture_factory(*, instances):
    return routing.Capture(instances=instances, expected={name: "page" for name in ALERTS})


def selected_vector(response, labels, allowed):
    chain.require(type(response) is dict and response.get("status") == "success",
                  "invalid Prometheus response")
    data = response["data"]
    chain.require(data["resultType"] == "vector" and type(data["result"]) is list,
                  "unexpected vector type")
    rows = data["result"]
    if not rows:
        return None
    chain.require(len(rows) == 1 and rows[0]["metric"] == labels, "unexpected vector identity")
    sample = rows[0]["value"]
    chain.require(type(sample) is list and len(sample) == 2 and
                  type(sample[0]) in (int, float) and math.isfinite(sample[0]) and
                  type(sample[1]) is str and sample[1] in allowed, "invalid vector sample")
    return int(sample[1])


def sample(address, instance, metric):
    routing.validate_address(address)
    routing.validate_address(instance)
    labels = {"__name__": metric, "job": "apexes-engine", "instance": instance}
    chain.require(metric in ("up", IDLE), "unexpected metric")
    query = metric + '{job="apexes-engine"}'
    result = delivery.request_json(address, "/api/v1/query?" + urlencode({"query": query}))
    return selected_vector(result, labels, ("0", "1") if metric == "up" else ("0",))


def alert_sample(address, instance, name, state):
    routing.validate_address(address)
    routing.validate_address(instance)
    chain.require(name in ALERTS and state in ("pending", "firing"), "invalid selected alert")
    query = 'ALERTS{job="apexes-engine",alertname="' + name + '",alertstate="' + state + '"}'
    response = delivery.request_json(address, "/api/v1/query?" + urlencode({"query": query}))
    return selected_vector(response, {"__name__": "ALERTS", "job": "apexes-engine",
                           "instance": instance, "alertname": name,
                           "alertstate": state, "severity": "page"}, ("1",))


@dataclass(frozen=True)
class Incident:
    name: str
    raised: datetime
    cleared: datetime
    pending_elapsed: float
    firing_elapsed: float
    first: tuple
    last: tuple


def selected_event(batches, instance, name, status, boundary, first=None):
    chain.require(name in ALERTS and status in ("firing", "resolved"), "invalid selected event")
    for receiver, target, group in batches:
        for item in group:
            if item[:2] != (name, status):
                continue
            chain.require(receiver == "page" and target == instance, "wrong webhook identity")
            if status == "firing" and item[2] >= boundary:
                return item
            if status == "resolved" and first is not None and item[2] == first[2] and item[3] >= boundary:
                return item
    return None


def verify_incident(incident, instance, batches):
    chain.require(incident.name in ALERTS and incident.raised <= incident.cleared,
                  "invalid incident identity or boundaries")
    chain.require(all(type(v) in (float, int) and math.isfinite(v) for v in
                      (incident.pending_elapsed, incident.firing_elapsed)) and
                  0 <= incident.pending_elapsed < incident.firing_elapsed and
                  incident.firing_elapsed >= HOLD_SECONDS, "missing or premature firing observation")
    first, last = incident.first, incident.last
    chain.require(first[:2] == (incident.name, "firing") and last[:2] == (incident.name, "resolved") and
                  incident.raised <= first[2] == last[2] <= last[3] and
                  first[2] <= incident.cleared <= last[3], "invalid notification lifecycle")
    for selected in (first, last):
        chain.require(any(route == "page" and target == instance and selected in group
                          for route, target, group in batches), "missing selected webhook notification")


def exercise(prometheus, manager, address, manager_address, instance, exporter, capture):
    deadline = time.monotonic() + DEADLINE

    def wait(label, predicate):
        return chain.wait_for((prometheus, manager), deadline, label, predicate)

    def healthy():
        return sample(address, instance, "up") == 1 and sample(address, instance, IDLE) == 0

    def alert(name, state):
        return alert_sample(address, instance, name, state)

    wait("initial healthy scrape", lambda: exporter.snapshot()[0] > 0 and healthy())
    chain.require(not capture.snapshot(), "unexpected initial webhook")
    incidents = []
    for name, mode in ((DOWN, "denied"), (MISSING, "missing")):
        other = MISSING if name == DOWN else DOWN
        accepted, denied, _ = exporter.snapshot()
        raised, started = datetime.now(timezone.utc), time.monotonic()
        exporter.mode(mode)

        def degraded():
            if mode == "denied":
                return exporter.snapshot()[1] > denied and sample(address, instance, "up") == 0
            return (exporter.snapshot()[0] > accepted and sample(address, instance, "up") == 1
                    and sample(address, instance, IDLE) is None)

        wait(name + " degraded scrape", degraded)
        def pending():
            chain.require(not selected_event(capture.snapshot(), instance, name, "firing", raised),
                          "notification before pending observation")
            chain.require(alert(other, "pending") is None and alert(other, "firing") is None,
                          "unexpected competing alert")
            return alert(name, "pending") == 1

        wait(name + " pending", pending)
        pending_elapsed = time.monotonic() - started

        def firing():
            chain.require(degraded(), "degradation did not persist")
            chain.require(alert(other, "pending") is None and alert(other, "firing") is None,
                          "unexpected competing alert")
            event = selected_event(capture.snapshot(), instance, name, "firing", raised)
            active = alert(name, "firing") == 1
            if event is not None or active:
                chain.require(time.monotonic() - started >= HOLD_SECONDS, "premature firing")
            return event if event is not None and active else None

        first = wait(name + " firing", firing)
        firing_elapsed = time.monotonic() - started
        chain.require(firing_elapsed >= HOLD_SECONDS, "premature firing")
        accepted = exporter.snapshot()[0]
        cleared = datetime.now(timezone.utc)
        exporter.mode("healthy")
        wait(name + " recovered scrape", lambda: exporter.snapshot()[0] > accepted and healthy())
        last = wait(name + " resolved", lambda: selected_event(
            capture.snapshot(), instance, name, "resolved", cleared, first))
        wait(name + " inactive", lambda: alert(name, "pending") is None and alert(name, "firing") is None)
        incident = Incident(name, raised, cleared, pending_elapsed, firing_elapsed, first, last)
        verify_incident(incident, instance, capture.snapshot())
        incidents.append(incident)

    wait("Alertmanager ready after recovery", lambda: routing.request(manager_address, "/-/ready"))
    return incidents


def receipt(rules, prom_config, manager_config, instance, incidents, exporter, capture):
    chain.require([incident.name for incident in incidents] == list(ALERTS), "incomplete incident selection")
    batches = capture.snapshot()
    accepted, denied, _ = exporter.snapshot()
    chain.require(accepted > 0 and denied > 0, "missing scrape observations")
    for incident in incidents:
        verify_incident(incident, instance, batches)
    chain.require(incidents[0].last[3] <= incidents[1].raised, "overlapping incidents")
    return {
        "schema_version": 1, "kind": "synthetic_monitoring_sustained_outages",
        "prometheus_version": delivery.VERSION, "alertmanager_version": routing.VERSION,
        "rules_sha256": hashlib.sha256(rules).hexdigest(),
        "prometheus_config_sha256": hashlib.sha256(prom_config).hexdigest(),
        "alertmanager_config_sha256": hashlib.sha256(manager_config).hexdigest(),
        "required_hold_seconds": HOLD_SECONDS, "instance": instance,
        "accepted_scrapes": accepted, "rejected_scrapes": denied,
        "webhook_batches": len(batches),
        "incidents": [
            {"alert": item.name, "pending_observed_after_seconds": item.pending_elapsed,
             "firing_observed_after_seconds": item.firing_elapsed,
             "degradation_started_at": item.raised.isoformat(),
             "starts_at": item.first[2].isoformat(), "recovery_started_at": item.cleared.isoformat(),
             "resolved_at": item.last[3].isoformat(), "recovered": True}
            for item in incidents
        ],
        "synthetic_exporter": True, "production_stack_qualified": False,
        "external_pager_qualified": False, "deployment_authorized": False,
    }


def qualify(prometheus, alertmanager, *, evidence_dir=None):
    return chain.qualify_chain(prometheus, alertmanager, Exporter(), capture_factory, exercise, receipt,
                               evidence_dir=evidence_dir, role="outages")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prometheus", type=Path, required=True)
    parser.add_argument("--alertmanager", type=Path, required=True)
    parser.add_argument("--evidence-dir", type=Path, help="new private synthetic configuration closure")
    args = parser.parse_args()
    try:
        result = qualify(args.prometheus, args.alertmanager, evidence_dir=args.evidence_dir)
    except (ValueError, RuntimeError, OSError, subprocess.SubprocessError,
            KeyError, TypeError, RecursionError, OverflowError):
        print("Synthetic monitoring outage qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
