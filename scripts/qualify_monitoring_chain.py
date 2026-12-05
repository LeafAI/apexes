#!/usr/bin/env python3
"""Exercise the real Prometheus -> Alertmanager -> loopback webhook chain.

All data is synthetic. No Apexes process, account, deployment, or pager.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError

import qualify_alertmanager_routing as routing
import qualify_monitoring_delivery as delivery

DEADLINE = 65
ALERTS = (routing.PAGE, routing.STALE)


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


class Exporter(delivery.Fixture):
    """One fixed synthetic engine; the original auth and counters are retained."""

    def __init__(self):
        super().__init__()
        self.stale = False

    def set_health(self, *, engaged=False, stale=False, deny=False):
        require(all(type(value) is bool for value in (engaged, stale, deny)),
                "invalid synthetic health")
        with self.lock:
            self.engaged = engaged
            self.stale = stale
            self.deny = deny

    def scrape(self, authorization):
        with self.lock:
            if self.deny or authorization != "Bearer " + delivery.TOKEN:
                self.denied += 1
                return None
            self.accepted += 1
            return (
                f"apexes_kill_switch_engaged {int(self.engaged)}\n"
                f"apexes_market_data_idle_seconds {16 if self.stale else 0}\n"
                "apexes_unflattened_positions 0\n"
            ).encode("ascii")


def configuration(instance, rules, token, alertmanager):
    routing.validate_address(instance)
    routing.validate_address(alertmanager)
    require(instance != alertmanager, "scrape and notification endpoints coincide")
    config = delivery.config_for(instance, rules, token)
    config["alerting"]["alertmanagers"][0]["static_configs"][0]["targets"] = [alertmanager]
    return config


def check_version(binary, product, version):
    binary = Path(binary).resolve(strict=True)
    output = subprocess.run([str(binary), "--version"], capture_output=True, text=True,
                            check=True, timeout=5,
                            env={"PATH": os.defpath, "LC_ALL": "C"})
    require((output.stdout + output.stderr).startswith(f"{product}, version {version} "),
            "unexpected monitoring executable version")
    return binary


def wait_for(processes, deadline, label, predicate):
    """Bound the whole drill, not individual stages; check both processes."""
    while time.monotonic() < deadline:
        require(all(child.poll() is None for child in processes),
                "monitoring process exited")
        try:
            value = predicate()
            if value:
                return value
        except HTTPError as error:
            if error.code not in (502, 503):
                raise
        except (URLError, TimeoutError, ConnectionError):
            pass
        time.sleep(0.1)
    raise RuntimeError("monitoring chain deadline: " + label)


def observe_lifecycle(batches, instance, name, status, boundary, prior=None):
    """Return only a notification satisfying its selected transition boundary."""
    require(name in ALERTS and status in ("firing", "resolved"), "invalid observation")
    for receiver, target, group in batches:
        for item in group:
            actual_name, actual_status, start, end = item
            if actual_name != name or actual_status != status:
                continue
            require(receiver == "page" and target == instance, "incorrect notification identity")
            if status == "firing":
                if start >= boundary and (prior is None or start > prior[2]):
                    return item
            elif prior is not None and start == prior[2] and end >= boundary:
                require(end >= start, "reversed resolution")
                return item
    return None


def verify_lifecycle(record):
    """Verify the four selected transitions, not all notification history."""
    require(type(record) is dict and set(record) == set(ALERTS), "missing lifecycle")
    for name in ALERTS:
        start, end = record[name]
        require(start[:2] == (name, "firing") and end[:2] == (name, "resolved"),
                "incorrect lifecycle status")
        require(start[2] == end[2] and end[3] >= start[2], "mismatched lifecycle")
    require(record[routing.PAGE][1][3] <= record[routing.STALE][0][2],
            "second incident overlaps first incident")


def evidence(rules, prom_config, manager_config, instance, transitions, exporter, capture):
    verify_lifecycle(transitions)
    accepted, denied, _ = exporter.snapshot()
    batches = capture.snapshot()
    require(accepted > 0 and denied > 0, "missing scrape evidence")
    for name in ALERTS:
        for selected in transitions[name]:
            require(any(receiver == "page" and target == instance and selected in group
                        for receiver, target, group in batches),
                    "selected notification missing from webhook observations")
    return {
        "schema_version": 1,
        "kind": "synthetic_monitoring_chain",
        "prometheus_version": delivery.VERSION,
        "alertmanager_version": routing.VERSION,
        "rules_sha256": hashlib.sha256(rules).hexdigest(),
        "prometheus_config_sha256": hashlib.sha256(prom_config).hexdigest(),
        "alertmanager_config_sha256": hashlib.sha256(manager_config).hexdigest(),
        "instance": instance,
        "authenticated_scrapes": accepted,
        "rejected_scrapes": denied,
        "scrape_recovered": True,
        "webhook_batches": len(batches),
        "incidents": [
            {"alert": name, "receiver": "page",
             "starts_at": transitions[name][0][2].isoformat(),
             "resolved_at": transitions[name][1][3].isoformat()}
            for name in ALERTS
        ],
        "synthetic_exporter": True,
        "external_pager_qualified": False,
        "production_stack_qualified": False,
        "deployment_authorized": False,
    }


def exercise(prometheus, alertmanager, prom_address, manager_address,
             instance, exporter, capture):
    deadline = time.monotonic() + DEADLINE

    def wait(label, predicate):
        return wait_for((prometheus, alertmanager), deadline, label, predicate)

    def sample(metric):
        return delivery.query(prom_address, metric + '{job="apexes-engine"}',
                              instance, metric)

    wait("initial scrape", lambda: exporter.snapshot()[0] > 0
         and sample("up") == 1 and sample("apexes_kill_switch_engaged") == 0)
    require(not capture.snapshot(), "unexpected initial notification")

    # A short authentication outage must be followed by a fresh successful
    # scrape; do not shorten the repository's one-minute EngineDown rule.
    exporter.set_health(deny=True)
    wait("rejected scrape", lambda: exporter.snapshot()[1] > 0 and sample("up") == 0)
    accepted = exporter.snapshot()[0]
    exporter.set_health()
    wait("recovered scrape", lambda: exporter.snapshot()[0] > accepted and sample("up") == 1
         and sample("apexes_kill_switch_engaged") == 0)
    require(not capture.snapshot(), "unexpected notification before incident")
    transitions = {}
    for name in ALERTS:
        raised = datetime.now(timezone.utc)
        exporter.set_health(engaged=name == routing.PAGE, stale=name == routing.STALE)
        first = wait(name + " firing", lambda: observe_lifecycle(
            capture.snapshot(), instance, name, "firing", raised))
        cleared = datetime.now(timezone.utc)
        exporter.set_health()
        last = wait(name + " resolved", lambda: observe_lifecycle(
            capture.snapshot(), instance, name, "resolved", cleared, first))
        transitions[name] = (first, last)
        wait("healthy scrape", lambda: sample("up") == 1
             and sample("apexes_kill_switch_engaged") == 0)
    # The webhook is the observation boundary; the real Alertmanager API
    # must still respond after the selected notifications are received.
    wait("Alertmanager ready after recovery",
         lambda: routing.request(manager_address, "/-/ready"))
    verify_lifecycle(transitions)
    require(all(child.poll() is None for child in (prometheus, alertmanager)),
            "monitoring process exited after lifecycle")
    return transitions


def qualify(prometheus, alertmanager, *, evidence_dir=None):
    return qualify_chain(prometheus, alertmanager, Exporter(), routing.Capture, exercise, evidence,
                         evidence_dir=evidence_dir, role="chain")


def qualify_chain(prometheus, alertmanager, exporter, capture_factory, drill, receipt,
                  *, evidence_dir=None, role="chain"):
    """Run a selected synthetic drill using the same isolated process topology."""
    prometheus = check_version(prometheus, "prometheus", delivery.VERSION)
    alertmanager = check_version(alertmanager, "alertmanager", routing.VERSION)
    rules = delivery.RULES.read_bytes()
    require(0 < len(rules) <= delivery.MAX_BODY, "invalid rule file")
    with tempfile.TemporaryDirectory(prefix="apexes-monitoring-chain-") as temp:
        root = Path(temp)
        prom_root, manager_root = root / "prometheus", root / "alertmanager"
        prom_root.mkdir(mode=0o700)
        manager_root.mkdir(mode=0o700)
        with delivery.serve_fixture(exporter) as instance:
            capture = capture_factory(instances=(instance,))
            with routing.webhook(capture) as sink:
                manager_config = json.dumps(routing.configuration(sink), sort_keys=True).encode()
                manager_path = manager_root / "alertmanager.yml"
                manager_path.write_bytes(manager_config)
                with routing.process(alertmanager, manager_root, manager_path) as (manager, manager_address):
                    wait_for((manager,), time.monotonic() + 10, "Alertmanager ready",
                             lambda: routing.request(manager_address, "/-/ready"))
                    rule_file = prom_root / "alerts.yml"
                    rule_file.write_bytes(rules)
                    token = prom_root / "viewer-token"
                    token.write_text(delivery.TOKEN + "\n")
                    token.chmod(0o600)
                    prom_config = json.dumps(configuration(instance, rule_file, token, manager_address),
                                             sort_keys=True).encode()
                    prom_path = prom_root / "prometheus.yml"
                    prom_path.write_bytes(prom_config)
                    with delivery.prometheus_process(prometheus, prom_root, prom_path) as (prom, prom_address):
                        transitions = drill(prom, manager, prom_address, manager_address,
                                            instance, exporter, capture)
                        result = receipt(rules, prom_config, manager_config, instance,
                                         transitions, exporter, capture)
                        if evidence_dir is not None:
                            from review_monitoring_config_closure import retain
                            retain(evidence_dir, role, result, rules, prom_config, manager_config)
                        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prometheus", required=True, type=Path)
    parser.add_argument("--alertmanager", required=True, type=Path)
    parser.add_argument("--evidence-dir", type=Path, help="new private synthetic configuration closure")
    args = parser.parse_args()
    try:
        result = qualify(args.prometheus, args.alertmanager, evidence_dir=args.evidence_dir)
    except (ValueError, RuntimeError, OSError, subprocess.SubprocessError,
            KeyError, TypeError, RecursionError, OverflowError):
        print("Synthetic monitoring chain refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
