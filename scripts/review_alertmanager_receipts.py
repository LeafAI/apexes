#!/usr/bin/env python3
"""Offline review of three explicitly selected synthetic Alertmanager receipts.

Checks recorded contracts and retained bytes; never starts a service or
infers actual delivery, producer authenticity, or deployment authorization.
"""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import sys

from depth_evidence_pinning import pinned_directory
from production_release_gate import unique_pairs, refuse_noninteger, require

MAX_RECEIPT = 32 * 1024
MAX_BATCHES = 128
VERSION = "0.35.1"
DIGEST = re.compile(r"[a-f0-9]{64}")
UTC_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|\+00:00)")
PAGE = ("page", "engine-a", "ApexesKillSwitchEngaged")
WARN_A = ("warn", "engine-a", "ApexesReconcileFoundMissedState")
WARN_B = ("warn", "engine-b", "ApexesReconcileFoundMissedState")
RETRY_TARGETS = (PAGE, WARN_B)
SILENCE_TARGETS = (WARN_A, PAGE, WARN_B)
MATCHERS = {"alertname": WARN_A[2], "severity": WARN_A[0],
            "job": "apexes-engine", "instance": WARN_A[1]}
ZERO_TIME = datetime.min.replace(tzinfo=timezone.utc)
ROLES = {
    "routing": "synthetic_alertmanager_routing",
    "retry": "synthetic_alertmanager_webhook_retry",
    "silence": "synthetic_alertmanager_silence_release",
}
COMMON = {"schema_version", "kind", "alertmanager_version", "configuration_sha256",
          "external_pager_qualified", "deployment_authorized"}
ROUTING_FLAGS = {"grouped_page", "instance_inhibition", "independent_warning",
                 "warning_released", "resolved_delivery"}
ROUTING_FIELDS = COMMON | ROUTING_FLAGS | {"webhook_count"}
RETRY_FIELDS = COMMON | {"exactly_once_qualified", "resolution_boundary", "attempts",
                         "deliberate_503_responses", "accepted_200_responses", "lifecycles"}
SILENCE_FIELDS = COMMON | {"operator_acknowledgement_qualified", "selected_exact_matchers",
                           "suppression_min_seconds", "suppression_polls", "release_requested_at",
                           "resolution_requested_at", "notification_count", "lifecycles"}
TARGET_FIELDS = {"receiver", "instance", "alert", "starts_at", "ends_at"}
RETRY_LIFECYCLE = TARGET_FIELDS | {"phase", "responses", "first_accepted_at"}
SILENCE_LIFECYCLE = TARGET_FIELDS | {"firing_observed_at", "resolved_observed_at"}


def digest(value):
    require(type(value) is str and DIGEST.fullmatch(value), "invalid SHA-256")
    return value


def integer(value, minimum, maximum):
    require(type(value) is int and minimum <= value <= maximum, "integer outside receipt bounds")
    return value


def exact(value, fields):
    require(type(value) is dict and set(value) == fields, "unexpected receipt fields")


def boolean(value, expected):
    require(value is expected, "unexpected receipt assertion")


def utc(value):
    require(type(value) is str and len(value) <= 32 and UTC_TIME.fullmatch(value),
            "expected explicit UTC timestamp")
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def target(value):
    result = tuple(value[key] for key in ("receiver", "instance", "alert"))
    require(all(type(part) is str for part in result), "invalid lifecycle identity")
    return result


def shared_start(previous, current):
    require(current != ZERO_TIME and (previous is None or previous == current),
            "changed incident start")
    return current


def rows(value, count):
    require(type(value) is list and len(value) == count, "incomplete lifecycle set")
    return value


def review_routing(value):
    # The historical routing receipt retains summary flags, not event times.
    # Do not claim independent reconstruction of the unretained notifications.
    for field in ROUTING_FLAGS:
        boolean(value[field], True)
    count = integer(value["webhook_count"], 6, MAX_BATCHES)
    return {"webhook_count": count, "summary_flags_verified": True,
            "lifecycle_arithmetic_verified": False}


def review_retry(value):
    boolean(value["exactly_once_qualified"], False)
    boundary = utc(value["resolution_boundary"])
    attempts = integer(value["attempts"], 8, MAX_BATCHES)
    rejected = integer(value["deliberate_503_responses"], 4, 4)
    accepted = integer(value["accepted_200_responses"], 4, MAX_BATCHES)
    seen, start, counted_rejected, counted_accepted = set(), None, 0, 0
    for row in rows(value["lifecycles"], 4):
        exact(row, RETRY_LIFECYCLE)
        selected = target(row)
        phase = row["phase"]
        require(selected in RETRY_TARGETS and phase in ("firing", "resolved"),
                "unexpected retry lifecycle")
        key = (selected, phase)
        require(key not in seen, "duplicate retry lifecycle")
        seen.add(key)
        start = shared_start(start, utc(row["starts_at"]))
        end, first = utc(row["ends_at"]), utc(row["first_accepted_at"])
        require(start <= boundary < start + timedelta(minutes=5), "invalid resolution window")
        responses = row["responses"]
        failures = 2 if selected == PAGE else 0
        require(type(responses) is list and failures < len(responses) <= MAX_BATCHES,
                "incomplete response sequence")
        require(all(type(code) is int and code == (503 if index < failures else 200)
                    for index, code in enumerate(responses)), "unexpected HTTP response sequence")
        counted_rejected += failures
        counted_accepted += len(responses) - failures
        if phase == "firing":
            require(start <= first <= boundary and
                    end in (ZERO_TIME, start + timedelta(minutes=5)),
                    "invalid firing acceptance")
        else:
            require(boundary <= end <= first, "invalid resolved acceptance")
    require(seen == {(item, phase) for item in RETRY_TARGETS for phase in ("firing", "resolved")},
            "missing selected retry phase")
    require(rejected == counted_rejected and accepted == counted_accepted
            and attempts == rejected + accepted, "inconsistent retry totals")
    return {"attempts": attempts, "deliberate_503_responses": rejected,
            "accepted_200_responses": accepted, "selected_lifecycles": len(seen),
            "resolution_boundary": value["resolution_boundary"],
            "lifecycle_arithmetic_verified": True}


def review_silence(value):
    boolean(value["operator_acknowledgement_qualified"], False)
    exact(value["selected_exact_matchers"], set(MATCHERS))
    require(value["selected_exact_matchers"] == MATCHERS, "changed silence scope")
    minimum = integer(value["suppression_min_seconds"], 3, 3)
    # Producer samples for three monotonic seconds and sleeps 150ms per
    # iteration; tolerate clock/fixture variation, but bound the counter.
    polls = integer(value["suppression_polls"], 2, 1024)
    notifications = integer(value["notification_count"], 6, MAX_BATCHES)
    release = utc(value["release_requested_at"])
    resolution = utc(value["resolution_requested_at"])
    seen, start = set(), None
    for row in rows(value["lifecycles"], 3):
        exact(row, SILENCE_LIFECYCLE)
        selected = target(row)
        require(selected in SILENCE_TARGETS and selected not in seen,
                "duplicate or unexpected silence lifecycle")
        seen.add(selected)
        start = shared_start(start, utc(row["starts_at"]))
        firing, resolved = utc(row["firing_observed_at"]), utc(row["resolved_observed_at"])
        end = utc(row["ends_at"])
        require(start <= release <= resolution < start + timedelta(minutes=5),
                "invalid silence window")
        require(start <= firing <= resolution <= end <= resolved, "invalid silence lifecycle")
        if selected == WARN_A:
            require(release <= firing, "selected warning delivered before release")
        else:
            require(firing <= release, "control delivery missing before release")
    require(seen == set(SILENCE_TARGETS), "missing selected silence lifecycle")
    return {"notification_count": notifications, "selected_lifecycles": len(seen),
            "suppression_min_seconds": minimum, "suppression_polls": polls,
            "release_requested_at": value["release_requested_at"],
            "resolution_requested_at": value["resolution_requested_at"],
            "lifecycle_arithmetic_verified": True,
            "raw_suppression_samples_verified": False}


def parse(raw, selected, role):
    require(role in ROLES, "unknown receipt role")
    require(type(raw) is bytes and 0 < len(raw) <= MAX_RECEIPT, "invalid receipt size")
    require(hashlib.sha256(raw).hexdigest() == digest(selected), "receipt digest mismatch")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                       parse_constant=refuse_noninteger, parse_float=refuse_noninteger)
    fields, check = {
        "routing": (ROUTING_FIELDS, review_routing),
        "retry": (RETRY_FIELDS, review_retry),
        "silence": (SILENCE_FIELDS, review_silence),
    }[role]
    exact(value, fields)
    integer(value["schema_version"], 1, 1)
    require(value["kind"] == ROLES[role] and value["alertmanager_version"] == VERSION,
            "unexpected receipt role or version")
    configuration = digest(value["configuration_sha256"])
    boolean(value["external_pager_qualified"], False)
    boolean(value["deployment_authorized"], False)
    return {"receipt_sha256": selected, "configuration_sha256": configuration,
            **check(value)}


def review(root, selections):
    exact(selections, set(ROLES))
    require(len({digest(value) for value in selections.values()}) == len(ROLES),
            "duplicate selected receipt digest")
    with pinned_directory(root) as directory:
        # Pin every role before any semantic review; rehash all selected
        # bytes at context exit. No recursive scan or filename inference.
        leaves = {role: directory.pin(role + ".json") for role in ROLES}
        require(len({leaf.before[:2] for leaf in leaves.values()}) == len(ROLES),
                "duplicate receipt identity")
        drills = {role: parse(leaves[role].read(MAX_RECEIPT, selections[role]),
                              selections[role], role) for role in ROLES}
        result = {
            "schema_version": 1, "kind": "offline_synthetic_alertmanager_receipt_review",
            "drills": drills, "selected_receipt_bytes_verified": True,
            "recorded_receipt_contracts_verified": True,
            "independent_execution_verified": False,
            "configuration_bytes_verified": False,
            "external_pager_qualified": False,
            "exactly_once_qualified": False,
            "operator_acknowledgement_qualified": False,
            "deployment_authorized": False,
        }
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    for role in ROLES:
        parser.add_argument("--" + role + "-sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = review(args.root, {role: getattr(args, role + "_sha256") for role in ROLES})
    except (OSError, ValueError, TypeError, OverflowError, RecursionError) as error:
        print("Alertmanager receipt review refused: " + type(error).__name__, file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
