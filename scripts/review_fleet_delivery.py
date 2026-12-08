#!/usr/bin/env python3
"""Export and review a pinned, read-only fleet delivery inventory.

This reviews locally recorded HTTP acceptance states, not receiver signatures,
actual downstream notification, acknowledgement, recovery or trading authority.
"""
import argparse
from pathlib import Path
import sqlite3
import sys

import canary_audit as audit
import collect_fleet_observations as fleet
import deliver_fleet_incidents as delivery
import record_fleet_incidents as history
import relay_session_alerts as relay

MAX_RECEIPT = 4 * 1024 * 1024
require = audit.require


def selected(args):
    """Replay the selected source history; derive every event and exact key."""
    for pin in (args.config_sha256, args.delivery_config_sha256, args.head_sha256):
        audit.sha(pin)
    _, heads, baseline, events = delivery.selection(args)
    require(len(heads) > 1, "nonempty history required")
    return heads, baseline, events


def header(args, heads, baseline):
    return {
        "schema_version": 1,
        "kind": "fleet_delivery_inventory",
        "fleet_config_sha256": args.config_sha256,
        "delivery_config_sha256": args.delivery_config_sha256,
        "baseline_head_sha256": heads[baseline],
        "selected_head_sha256": heads[-1],
        "selected_sequence": len(heads) - 1,
    }


def rows_for_prefix(events, sequence):
    return [row for row in events if row[0] <= sequence]


def validate_prefix(heads, baseline, sequence, head):
    require(type(sequence) is int and baseline <= sequence < len(heads),
            "outbox prefix outside selected history")
    require(audit.sha(head) == heads[sequence], "outbox head differs from selected prefix")


def validate_states(states):
    """Acceptances are a prefix of events, not necessarily of sweep numbers."""
    pending_seen = False
    for state in states:
        require(type(state) is str and state in ("pending", "accepted"),
                "invalid recorded delivery state")
        if state == "pending":
            pending_seen = True
        else:
            require(not pending_seen, "noncausal delivery acceptance")


def entry(exact, state):
    seq, key, raw = exact
    return {
        "sequence": seq,
        "idempotency_key": key,
        "body_sha256": history.sha(raw),
        "recorded_state": state,
    }


def validate_schema(db):
    # Reject triggers, views, extra user tables or indexes. Check the two
    # selected tables are ordinary tables with the exact expected columns.
    schema = db.execute(
        "SELECT type,name FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()
    require(schema == [("table", "deliveries"), ("table", "delivery_scope")],
            "invalid delivery schema")
    for table, names in (
        ("deliveries", ["sequence", "event_key", "body", "state"]),
        ("delivery_scope", ["singleton", "config_sha256", "observed_sequence", "observed_head"]),
    ):
        actual = db.execute(f"PRAGMA table_xinfo({table})").fetchall()
        require([col[1] for col in actual] == names and all(col[6] == 0 for col in actual),
                "invalid delivery table columns")


def export_value(args, db, heads, baseline, events):
    validate_schema(db)
    scope = db.execute("SELECT singleton,config_sha256,observed_sequence,observed_head "
                       "FROM delivery_scope LIMIT 2").fetchall()
    require(len(scope) == 1, "unbound delivery inventory")
    singleton, pin, sequence, head = scope[0]
    require(singleton == 1 and pin == args.delivery_config_sha256,
            "outbox configuration differs")
    validate_prefix(heads, baseline, sequence, head)
    expected = rows_for_prefix(events, sequence)
    # Check count before retaining the rows; never truncate or silently omit.
    require(db.execute("SELECT count(*) FROM deliveries").fetchone()[0] == len(expected),
            "incomplete outbox inventory")
    rows = db.execute("SELECT sequence,event_key,body,state FROM deliveries ORDER BY sequence")
    entries = []
    for row, exact in zip(rows, expected, strict=True):
        seq, key, raw, state = row
        require(type(seq) is int and type(raw) is bytes and (seq, key, raw) == exact,
                "outbox delivery bytes differ")
        entries.append(entry(exact, state))
    validate_states([row["recorded_state"] for row in entries])
    return header(args, heads, baseline) | {
        "outbox_sequence": sequence,
        "outbox_head_sha256": head,
        "recorded_events": entries,
    }


def verify_value(args, value, heads, baseline, events):
    expected = header(args, heads, baseline)
    fleet.fields(value, (*expected, "outbox_sequence", "outbox_head_sha256", "recorded_events"))
    require(audit.canonical({key: value[key] for key in expected}) == audit.canonical(expected),
            "receipt selection differs")
    sequence, head = value["outbox_sequence"], value["outbox_head_sha256"]
    validate_prefix(heads, baseline, sequence, head)
    exact_rows = rows_for_prefix(events, sequence)
    entries = value["recorded_events"]
    require(type(entries) is list and len(entries) == len(exact_rows),
            "receipt inventory differs")
    states = []
    for item, exact in zip(entries, exact_rows, strict=True):
        fleet.fields(item, ("sequence", "idempotency_key", "body_sha256", "recorded_state"))
        state = item["recorded_state"]
        require(audit.canonical(item) == audit.canonical(entry(exact, state)),
                "receipt event evidence differs")
        states.append(state)
    validate_states(states)
    accepted = states.count("accepted")
    pending = states.count("pending")
    unbound = len(events) - len(entries)
    first_pending = next((row["sequence"] for row in entries if row["recorded_state"] == "pending"), None)
    return {
        "schema_version": 1, "kind": "reviewed_fleet_delivery_inventory",
        "fleet_config_sha256": args.config_sha256,
        "delivery_config_sha256": args.delivery_config_sha256,
        "selected_head_sha256": heads[-1],
        "baseline_head_sha256": heads[baseline],
        "outbox_head_sha256": head,
        "selected_sweep_count": len(heads) - 1 - baseline,
        "outbox_sweep_count": sequence - baseline,
        "selected_event_count": len(events),
        "recorded_accepted_count": accepted,
        "recorded_pending_count": pending,
        "not_yet_enqueued_count": unbound,
        "first_pending_sequence": first_pending,
        "first_not_yet_enqueued_sequence": events[len(entries)][0] if unbound else None,
        "exact_selected_head_covered": sequence == len(heads) - 1,
        "all_selected_events_recorded_accepted": sequence == len(heads) - 1 and not pending,
        "selected_history_verified": True,
        "event_keys_and_body_digests_verified": True,
        "receiver_acceptance_independently_attested": False,
        "latest_outbox_attested": False,
        "continuous_coverage": False,
        "downstream_notification_attested": False,
        "acknowledgement_authorized": False,
        "recovery_attested": False,
        "trading_authorization": False,
    }


def export(args):
    heads, baseline, events = selected(args)
    require(Path(args.outbox).resolve() != Path(args.history).resolve(),
            "distinct history and outbox required")
    # A read transaction sees one coherent committed inventory even during a
    # delivery attempt. It never opens a write transaction or creates a DB.
    with history.database(args.outbox, write=False) as db:
        value = export_value(args, db, heads, baseline, events)
        verify_value(args, value, heads, baseline, events)
    raw = audit.canonical(value)
    require(len(raw) <= MAX_RECEIPT, "receipt exceeds bound")
    return raw


def review(args):
    heads, baseline, events = selected(args)
    with audit.pinned_regular(args.receipt, MAX_RECEIPT, args.receipt_sha256) as (raw, _):
        value = audit.parse(raw, MAX_RECEIPT)
        require(audit.canonical(value) == raw, "noncanonical receipt")
        result = verify_value(args, value, heads, baseline, events)
        return result | {"receipt_sha256": history.sha(raw)}


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    for name in ("config", "history", "delivery-config"):
        p.add_argument("--" + name, type=Path, required=True)
    for name in ("config-sha256", "head-sha256", "delivery-config-sha256"):
        p.add_argument("--" + name, required=True)
    sub = p.add_subparsers(dest="action", required=True)
    e = sub.add_parser("export", allow_abbrev=False)
    e.add_argument("--outbox", type=Path, required=True)
    e.add_argument("--output", type=Path, required=True)
    r = sub.add_parser("review", allow_abbrev=False)
    r.add_argument("--receipt", type=Path, required=True)
    r.add_argument("--receipt-sha256", required=True)
    r.add_argument("--output", type=Path, required=True)
    return p


def main():
    args = parser().parse_args()
    try:
        if args.action == "export":
            raw = export(args)
            audit.write_exclusive(args.output, raw)
            sys.stdout.buffer.write(audit.canonical({
                "kind": "fleet_delivery_inventory_export",
                "receipt_sha256": history.sha(raw),
                "selected_head_sha256": args.head_sha256,
                "receiver_acceptance_independently_attested": False,
                "trading_authorization": False,
            }))
        else:
            audit.write_exclusive(args.output, audit.canonical(review(args)))
        return 0
    except (ValueError, KeyError, TypeError, OSError, sqlite3.Error,
            OverflowError, RecursionError, relay.Refused):
        print("Fleet delivery inventory review refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
