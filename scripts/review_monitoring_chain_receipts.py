#!/usr/bin/env python3
"""Offline verification of selected synthetic monitoring delivery evidence.

The retained rule file and three independently selected receipts are a
closed selection. Recorded summaries are not raw scrape/notification
traces, deployed configuration, or proof of external delivery.
"""
import argparse
from datetime import timedelta
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
import re
import sys

from depth_evidence_pinning import pinned_directory
from production_release_gate import unique_pairs, refuse_noninteger
import qualify_monitoring_delivery as delivery
import qualify_monitoring_chain as chain
import qualify_monitoring_outages as outage
import qualify_alertmanager_routing as routing
from review_alertmanager_receipts import boolean, digest, exact, integer, require, utc

ROLES = ("delivery", "chain", "outages")
KINDS = {
    "delivery": "synthetic_prometheus_notification_delivery",
    "chain": "synthetic_monitoring_chain",
    "outages": "synthetic_monitoring_sustained_outages",
}
MAX_RECEIPT = 32 * 1024
MAX_SCRAPES = 100_000
# A generous review bound, not the producer's monotonic deadline.
MAX_ELAPSED = Decimal(300)
COMMON = {"schema_version", "kind", "prometheus_version", "rules_sha256",
          "external_pager_qualified", "deployment_authorized"}
CHAIN_COMMON = {"alertmanager_version", "prometheus_config_sha256",
                "alertmanager_config_sha256", "instance", "webhook_batches",
                "incidents", "synthetic_exporter", "production_stack_qualified"}
DELIVERY_FLAGS = {"authenticated_scrape_observed", "rejected_scrape_observed",
                  "scrape_recovered", "firing_notification_observed",
                  "resolved_notification_observed"}
FIELDS = {
    "delivery": COMMON | DELIVERY_FLAGS | {"alert", "severity", "selected_notification_count"},
    "chain": COMMON | CHAIN_COMMON | {"authenticated_scrapes", "rejected_scrapes", "scrape_recovered"},
    "outages": COMMON | CHAIN_COMMON | {"required_hold_seconds", "accepted_scrapes", "rejected_scrapes"},
}
OUTAGE_FIELDS = {"alert", "pending_observed_after_seconds", "firing_observed_after_seconds",
                 "degradation_started_at", "starts_at", "recovery_started_at", "resolved_at",
                 "recovered"}
LOOPBACK = re.compile(r"127\.0\.0\.1:([1-9][0-9]{0,4})")


def number(raw):
    require(len(raw) <= 64, "elapsed number too long")
    value = Decimal(raw)
    require(value.is_finite() and len(value.as_tuple().digits) <= 24
            and -24 <= value.as_tuple().exponent <= 24,
            "invalid elapsed number")
    return value


def elapsed(value):
    require(type(value) in (int, Decimal), "elapsed seconds must be numeric")
    value = Decimal(value)
    require(0 <= value <= MAX_ELAPSED, "elapsed seconds outside review bounds")
    return value


def decimal_text(value):
    if not value:
        return "0"
    result = format(value, "f")
    return result.rstrip("0").rstrip(".") if "." in result else result


def delta_seconds(later, earlier):
    delta = later-earlier
    require(delta >= timedelta(0), "reversed wall-clock interval")
    return Decimal(delta.days*86400+delta.seconds) + Decimal(delta.microseconds)/Decimal(1_000_000)


def interval(later, earlier):
    return decimal_text(delta_seconds(later, earlier))


def instance(value):
    require(type(value) is str, "invalid scrape endpoint")
    match = LOOPBACK.fullmatch(value)
    require(match is not None and int(match[1]) <= 65535, "noncanonical loopback endpoint")
    return value


def incidents(value, names):
    require(type(value) is list and len(value) == len(names), "incomplete incident set")
    for row, name in zip(value, names):
        require(type(row) is dict and row.get("alert") == name, "incorrect incident ordering")
        yield row


def delivery_report(value):
    require(value["alert"] == delivery.ALERT and value["severity"] == "page",
            "unexpected delivery identity")
    for key in DELIVERY_FLAGS:
        boolean(value[key], True)
    return {"alert": delivery.ALERT, "severity": "page",
            "selected_notification_count": integer(value["selected_notification_count"],
                                                    2, delivery.MAX_NOTIFICATIONS),
            "recorded_summary_verified": True, "lifecycle_timestamps_retained": False}


def chain_report(value):
    boolean(value["scrape_recovered"], True)
    result = []
    previous = None
    for row in incidents(value["incidents"], chain.ALERTS):
        exact(row, {"alert", "receiver", "starts_at", "resolved_at"})
        require(row["receiver"] == "page", "unexpected receiver")
        start, end = utc(row["starts_at"]), utc(row["resolved_at"])
        require(previous is None or start >= previous, "overlapping chain incidents")
        result.append({"alert": row["alert"], "receiver": "page", "starts_at": row["starts_at"],
                       "resolved_at": row["resolved_at"], "recorded_lifecycle_seconds": interval(end, start)})
        previous = end
    return {"authenticated_scrapes": integer(value["authenticated_scrapes"], 1, MAX_SCRAPES),
            "rejected_scrapes": integer(value["rejected_scrapes"], 1, MAX_SCRAPES),
            "incidents": result}


def outage_report(value):
    integer(value["required_hold_seconds"], outage.HOLD_SECONDS, outage.HOLD_SECONDS)
    result = []
    previous = None
    for row in incidents(value["incidents"], outage.ALERTS):
        exact(row, OUTAGE_FIELDS)
        boolean(row["recovered"], True)
        pending = elapsed(row["pending_observed_after_seconds"])
        firing = elapsed(row["firing_observed_after_seconds"])
        require(pending < firing and firing >= outage.HOLD_SECONDS,
                "missing pending observation or premature firing")
        raised, start, cleared, resolved = (utc(row[key]) for key in
            ("degradation_started_at", "starts_at", "recovery_started_at", "resolved_at"))
        require(raised <= start <= cleared <= resolved, "outage lifecycle boundary mismatch")
        require(previous is None or previous <= raised, "overlapping outage incidents")
        # Keep the recorded monotonic and wall domains separate. Clock
        # synchronization and exact rule evaluation time are not retained.
        result.append({
            "alert": row["alert"],
            "pending_observed_after_seconds": decimal_text(pending),
            "firing_observed_after_seconds": decimal_text(firing),
            "recorded_pending_to_firing_seconds": decimal_text(firing-pending),
            "firing_observation_above_hold_seconds": decimal_text(firing-Decimal(outage.HOLD_SECONDS)),
            "recorded_degradation_to_alert_start_seconds": interval(start, raised),
            "recorded_degradation_to_recovery_seconds": interval(cleared, raised),
            "recorded_recovery_to_resolution_seconds": interval(resolved, cleared),
            "recorded_alert_lifecycle_seconds": interval(resolved, start),
            **{key: row[key] for key in ("degradation_started_at", "starts_at", "recovery_started_at", "resolved_at")},
        })
        previous = resolved
    return {"required_hold_seconds": outage.HOLD_SECONDS,
            "accepted_scrapes": integer(value["accepted_scrapes"], 1, MAX_SCRAPES),
            "rejected_scrapes": integer(value["rejected_scrapes"], 1, MAX_SCRAPES),
            "incidents": result}


def parse(raw, selected, role, rule_digest):
    require(role in ROLES, "unknown receipt role")
    require(type(raw) is bytes and 0 < len(raw) <= MAX_RECEIPT, "invalid receipt size")
    require(hashlib.sha256(raw).hexdigest() == digest(selected), "receipt digest mismatch")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                       parse_float=number if role == "outages" else refuse_noninteger,
                       parse_constant=refuse_noninteger)
    exact(value, FIELDS[role])
    integer(value["schema_version"], 1, 1)
    require(value["kind"] == KINDS[role] and value["prometheus_version"] == delivery.VERSION,
            "unexpected receipt kind or Prometheus version")
    require(digest(value["rules_sha256"]) == digest(rule_digest), "rule selection mismatch")
    boolean(value["external_pager_qualified"], False)
    boolean(value["deployment_authorized"], False)
    report = {"receipt_sha256": selected, "rules_sha256": rule_digest}
    if role == "delivery":
        return {**report, **delivery_report(value)}
    require(value["alertmanager_version"] == routing.VERSION, "unexpected Alertmanager version")
    boolean(value["synthetic_exporter"], True)
    boolean(value["production_stack_qualified"], False)
    report.update(instance=instance(value["instance"]),
                  webhook_batches=integer(value["webhook_batches"], 4, routing.MAX_BATCHES),
                  prometheus_config_sha256=digest(value["prometheus_config_sha256"]),
                  alertmanager_config_sha256=digest(value["alertmanager_config_sha256"]))
    check = chain_report if role == "chain" else outage_report
    return {**report, **check(value)}


def review(root, selections, rule_digest):
    exact(selections, set(ROLES))
    require(len({digest(value) for value in selections.values()} | {digest(rule_digest)}) == 4,
            "duplicate selected digest")
    with pinned_directory(root) as directory:
        leaves = {role: directory.pin(role + ".json") for role in ROLES}
        rules = directory.pin("alerts.yml")
        require(len({leaf.before[:2] for leaf in (*leaves.values(), rules)}) == 4,
                "duplicate selected file identity")
        raw = rules.read(delivery.MAX_BODY, rule_digest)
        require(0 < len(raw) <= delivery.MAX_BODY, "empty or oversized rule file")
        raw.decode("utf-8")
        require(b"\x00" not in raw, "invalid rule bytes")
        reports = {role: parse(leaves[role].read(MAX_RECEIPT, selections[role]),
                               selections[role], role, rule_digest) for role in ROLES}
        result = {
            "schema_version": 1, "kind": "offline_synthetic_monitoring_chain_review",
            "selected_receipt_bytes_verified": True, "selected_rule_bytes_verified": True,
            "recorded_rule_digest_binding_verified": True, "recorded_contracts_verified": True,
            "rules_sha256": rule_digest, "drills": reports,
            "rule_semantics_independently_verified": False,
            "configuration_bytes_verified": False, "raw_scrape_samples_verified": False,
            "raw_webhook_events_verified": False, "clock_synchronization_verified": False,
            "independent_execution_verified": False, "production_stack_qualified": False,
            "external_pager_qualified": False, "deployment_authorized": False,
        }
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--rules-sha256", required=True)
    for role in ROLES:
        parser.add_argument("--" + role + "-sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = review(args.root, {role: getattr(args, role+"_sha256") for role in ROLES},
                        args.rules_sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError,
            InvalidOperation, RecursionError):
        print("Monitoring chain receipt review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
