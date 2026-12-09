#!/usr/bin/env python3
"""Reconcile independently signed receiver acceptance claims with a selected fleet.

Offline only. A valid signature authenticates a claim from the selected key,
not downstream notification, recovery, physical custody or trading authority.
"""
import argparse
from contextlib import ExitStack
from pathlib import Path
import sqlite3
import subprocess
import sys

import canary_audit as audit
import collect_fleet_observations as fleet
import deliver_fleet_incidents as delivery
import record_fleet_incidents as history
import relay_session_alerts as relay
import review_fleet_delivery as local

MAX_INVENTORY = local.MAX_RECEIPT
DOMAIN = b"APEXES-FLEET-RECEIVER-ACCEPTANCE-INVENTORY-V1\n"
KIND = "fleet_receiver_acceptance_inventory"
require = audit.require
PINS = ("fleet_config_sha256", "delivery_config_sha256",
        "baseline_head_sha256", "selected_head_sha256")
EVENT_FIELDS = ("sequence", "idempotency_key", "body_sha256")


def inventory(raw):
    """Strict transferable receiver statement, independent of sender storage.

    Each row denotes one acceptance claimed by the receiver, not an attempt
    count. Empty and sparse inventories are valid explicit evidence sets.
    """
    value = audit.parse(raw, MAX_INVENTORY)
    fleet.fields(value, ("schema_version", "kind", *PINS, "selected_sequence",
                         "accepted_events"))
    require(audit.canonical(value) == raw, "noncanonical receiver inventory")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == KIND, "unsupported receiver inventory")
    for key in PINS:
        audit.sha(value[key])
    high = value["selected_sequence"]
    require(type(high) is int and 1 <= high <= history.MAX_SWEEPS,
            "invalid receiver selected sequence")
    rows = value["accepted_events"]
    require(type(rows) is list and len(rows) <= min(high, delivery.MAX_EVENTS),
            "receiver event inventory outside bounds")
    last = 0
    keys = set()
    for row in rows:
        fleet.fields(row, EVENT_FIELDS)
        seq = row["sequence"]
        require(type(seq) is int and last < seq <= high,
                "receiver sequence repeated, unordered or outside selection")
        key = audit.sha(row["idempotency_key"])
        audit.sha(row["body_sha256"])
        require(key not in keys, "duplicate receiver idempotency key")
        keys.add(key)
        last = seq
    return value


def signature_message(raw):
    inventory(raw)
    return DOMAIN + raw


def prepare(args):
    """Receiver-side signing input; never loads a private signing key."""
    audit.sha(args.receiver_inventory_sha256)
    with audit.pinned_regular(args.receiver_inventory, MAX_INVENTORY,
                              args.receiver_inventory_sha256) as (raw, _):
        message = signature_message(raw)
        result = {
            "schema_version": 1,
            "kind": "fleet_receiver_signing_input",
            "receiver_inventory_sha256": history.sha(raw),
            "message_sha256": history.sha(message),
            "signature_verified": False,
            "selected_history_verified": False,
            "trading_authorization": False,
        }
    audit.write_exclusive(args.output, message)
    return result


def reconcile(args, receiver, sender, heads, baseline, events):
    """Require exact event correspondence before comparing evidence states."""
    expected = local.header(args, heads, baseline)
    for key in (*PINS, "selected_sequence"):
        require(receiver[key] == expected[key], "receiver selection differs")
    local_review = local.verify_value(args, sender, heads, baseline, events)
    selected = {seq: local.entry((seq, key, raw), "accepted")
                for seq, key, raw in events}
    accepted = {}
    for row in receiver["accepted_events"]:
        seq = row["sequence"]
        require(seq in selected, "receiver claims event outside selected suffix")
        exact = selected[seq]
        require(all(row[key] == exact[key] for key in EVENT_FIELDS),
                "receiver event key or body differs from selected event")
        accepted[seq] = row
    states = {row["sequence"]: row["recorded_state"] for row in sender["recorded_events"]}
    buckets = {
        "recorded_accepted_with_receiver_claim": 0,
        "recorded_accepted_without_receiver_claim": 0,
        "recorded_pending_with_receiver_claim": 0,
        "recorded_pending_without_receiver_claim": 0,
        "not_yet_enqueued_with_receiver_claim": 0,
        "not_yet_enqueued_without_receiver_claim": 0,
    }
    details = []
    for seq, key, raw in events:
        state = states.get(seq, "not_yet_enqueued")
        label = "recorded_" + state if state != "not_yet_enqueued" else state
        claimed = seq in accepted
        buckets[label + ("_with_receiver_claim" if claimed else "_without_receiver_claim")] += 1
        details.append({
            "sequence": seq, "idempotency_key": key, "body_sha256": history.sha(raw),
            "sender_recorded_state": state,
            "receiver_acceptance_claim_present": claimed,
        })
    mismatches = (buckets["recorded_accepted_without_receiver_claim"]
                  + buckets["recorded_pending_with_receiver_claim"]
                  + buckets["not_yet_enqueued_with_receiver_claim"])
    # The two inventories may have been captured at different times. Missing
    # claims are not negative acknowledgements, and disagreement is not a
    # proof of corruption or permission to resend an event.
    return {
        "schema_version": 1,
        "kind": "reviewed_fleet_receiver_acceptance",
        **{key: expected[key] for key in (*PINS, "selected_sequence")},
        "sender_outbox_head_sha256": local_review["outbox_head_sha256"],
        "selected_event_count": len(events),
        "receiver_claim_count": len(accepted),
        "sender_recorded_accepted_count": local_review["recorded_accepted_count"],
        "sender_recorded_pending_count": local_review["recorded_pending_count"],
        "sender_not_yet_enqueued_count": local_review["not_yet_enqueued_count"],
        **buckets,
        "sender_receiver_disagreement_count": mismatches,
        "all_selected_events_have_receiver_claim": bool(events) and len(accepted) == len(events),
        "exact_selected_head_covered_by_sender": local_review["exact_selected_head_covered"],
        "all_selected_events_recorded_and_receiver_claimed": (
            bool(events) and local_review["all_selected_events_recorded_accepted"]
            and len(accepted) == len(events)),
        "events": details,
        "selected_history_verified": True,
        "sender_inventory_verified": True,
        "receiver_event_keys_and_body_digests_verified": True,
        "receiver_inventory_completeness_attested": False,
        "receiver_claims_currently_true_attested": False,
        "simultaneous_capture_attested": False,
        "latest_outbox_attested": False,
        "downstream_notification_attested": False,
        "external_custody_attested": False,
        "continuous_coverage": False,
        "recovery_attested": False,
        "acknowledgement_authorized": False,
        "delivery_retry_authorized": False,
        "trading_authorization": False,
    }


def verify(args):
    for pin in (args.config_sha256, args.delivery_config_sha256, args.head_sha256,
                args.sender_inventory_sha256, args.receiver_inventory_sha256,
                args.receiver_key_sha256):
        audit.sha(pin)
    # Pin all transferred files and both selected configuration files
    # until reconciliation finishes. Publication occurs only after closing
    # the pinned scopes. The history reader independently checks its head.
    with ExitStack() as stack:
        def read(path, limit, pin=None):
            return stack.enter_context(audit.pinned_regular(path, limit, pin))[0]

        read(args.config, fleet.MAX_CONFIG, args.config_sha256)
        read(args.delivery_config, delivery.MAX_CONFIG, args.delivery_config_sha256)
        receiver_raw = read(args.receiver_inventory, MAX_INVENTORY,
                            args.receiver_inventory_sha256)
        receiver = inventory(receiver_raw)
        public_key = read(args.public_key, audit.MAX_PUBLIC_KEY)
        signature = read(args.signature, audit.SIGNATURE_BYTES)
        signed = audit.verify_signature(signature_message(receiver_raw), public_key,
                                        signature, args.receiver_key_sha256)
        sender_raw = read(args.sender_inventory, local.MAX_RECEIPT,
                          args.sender_inventory_sha256)
        sender = audit.parse(sender_raw, local.MAX_RECEIPT)
        require(audit.canonical(sender) == sender_raw, "noncanonical sender inventory")
        heads, baseline, events = local.selected(args)
        result = reconcile(args, receiver, sender, heads, baseline, events)
        result |= {
            "sender_inventory_sha256": history.sha(sender_raw),
            "receiver_inventory_sha256": history.sha(receiver_raw),
            "receiver_key_sha256": signed["reviewer_key_sha256"],
            "receiver_signature_sha256": signed["reviewer_signature_sha256"],
            "receiver_signature_verified": True,
        }
        require(len(audit.canonical(result)) <= 2 * MAX_INVENTORY,
                "receiver reconciliation exceeds output bound")
    return result


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    sub = p.add_subparsers(dest="action", required=True)
    for action in ("prepare", "verify"):
        command = sub.add_parser(action, allow_abbrev=False)
        command.add_argument("--receiver-inventory", type=Path, required=True)
        command.add_argument("--receiver-inventory-sha256", required=True)
        command.add_argument("--output", type=Path, required=True)
        if action == "verify":
            for field in ("config", "delivery-config", "history", "sender-inventory",
                          "public-key", "signature"):
                command.add_argument("--" + field, type=Path, required=True)
            for field in ("config-sha256", "delivery-config-sha256", "head-sha256",
                          "sender-inventory-sha256", "receiver-key-sha256"):
                command.add_argument("--" + field, required=True)
    return p


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        if args.action == "prepare":
            result = prepare(args)
        else:
            result = verify(args)
            audit.write_exclusive(args.output, audit.canonical(result))
        sys.stdout.buffer.write(audit.canonical(result))
        # A valid but disagreeing evidence set is reviewable, not silently
        # accepted as a clean match. Exit 1 means no new evidence published.
        return 2 if result.get("sender_receiver_disagreement_count", 0) else 0
    except (ValueError, KeyError, TypeError, OSError, sqlite3.Error, OverflowError,
            RecursionError, subprocess.SubprocessError, relay.Refused):
        print("Fleet receiver acceptance review refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
