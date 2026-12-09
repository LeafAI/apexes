#!/usr/bin/env python3
"""Retain receiver-owned accepted wire bodies and export a selected inventory.

Call only after the receiver has independently accepted the exact event.
This offline tool neither authenticates HTTP senders nor accepts HTTP requests,
sends notifications, acknowledges incidents, or authorizes trading.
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
import review_fleet_delivery as sender
import review_fleet_receiver as receiver

require = audit.require
SCOPE_FIELDS = ("fleet_config_sha256", "delivery_config_sha256", "baseline_head_sha256")
GENESIS_DOMAIN = b"APEXES-FLEET-RECEIVER-LEDGER-GENESIS-V1\n"
ROW_DOMAIN = b"APEXES-FLEET-RECEIVER-LEDGER-ROW-V1\n"
WIRE_DOMAIN = b"APEXES-FLEET-INCIDENT-DELIVERY-V1\n"
SCHEMA = (
    "CREATE TABLE receiver_scope (singleton INTEGER PRIMARY KEY CHECK(singleton=1), "
    "scope BLOB NOT NULL)",
    "CREATE TABLE receiver_claims (ordinal INTEGER PRIMARY KEY, sequence INTEGER NOT NULL UNIQUE, "
    "event_key TEXT NOT NULL UNIQUE, body BLOB NOT NULL, digest TEXT NOT NULL)",
)
WIRE_FIELDS = (
    "schema_version", "event", "fleet_config_sha256", "sweep_sequence",
    "sweep_sha256", "previous_sweep_sha256", "started_ns", "completed_ns",
    "gap_exceeds_30s", "observed_changes", "continuous_coverage",
    "recovery_attested", "acknowledgement_authorized", "trading_authorization",
)


def scope(args):
    return {
        "fleet_config_sha256": audit.sha(args.config_sha256),
        "delivery_config_sha256": audit.sha(args.delivery_config_sha256),
        "baseline_head_sha256": audit.sha(args.baseline_head_sha256),
    }


def genesis(selected):
    return history.sha(GENESIS_DOMAIN + audit.canonical(selected))


def wire(raw, key, selected):
    """Check canonical sender wire contract without trusting its claims."""
    value = audit.parse(raw, history.MAX_ROW)
    fleet.fields(value, WIRE_FIELDS)
    require(raw == audit.canonical(value), "noncanonical wire body")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["event"] == "fleet_incident_sweep_changes", "unsupported wire event")
    require(value["fleet_config_sha256"] == selected["fleet_config_sha256"],
            "wire fleet differs")
    seq = value["sweep_sequence"]
    require(type(seq) is int and 1 <= seq <= history.MAX_SWEEPS, "invalid wire sequence")
    head = audit.sha(value["sweep_sha256"])
    previous = audit.sha(value["previous_sweep_sha256"])
    require(head != previous and head != history.GENESIS
            and (previous == history.GENESIS) == (seq == 1), "invalid wire sweep identity")
    begin, end = value["started_ns"], value["completed_ns"]
    require(type(begin) is int and type(end) is int and 0 < begin <= end < 2**63,
            "invalid wire clock")
    require(type(value["gap_exceeds_30s"]) is bool
            and (seq != 1 or not value["gap_exceeds_30s"]), "invalid wire gap")
    for field in ("continuous_coverage", "recovery_attested",
                  "acknowledgement_authorized", "trading_authorization"):
        require(value[field] is False, "wire event claims authority")
    changes = value["observed_changes"]
    require(type(changes) is list and 0 < len(changes) <= 2 * fleet.MAX_SESSIONS,
            "invalid wire change inventory")
    last = None
    sessions = set()
    for row in changes:
        fleet.fields(row, ("session_id", "axis", "previous", "current"))
        sid = relay.label(row["session_id"])
        axis = row["axis"]
        require(axis in ("health", "snapshot"), "unknown wire change axis")
        allowed = history.HEALTH if axis == "health" else history.SNAPSHOT
        require(row["current"] in allowed and row["previous"] != row["current"]
                and (row["previous"] is None if seq == 1 else row["previous"] in allowed),
                "invalid wire state change")
        identity = (sid, axis)
        require(last is None or identity > last, "duplicate or unordered wire changes")
        last = identity
        sessions.add(sid)
    require(len(sessions) <= fleet.MAX_SESSIONS, "wire session capacity exceeded")
    expected = history.sha(WIRE_DOMAIN + selected["delivery_config_sha256"].encode("ascii")
                           + b"\n" + raw)
    require(audit.sha(key) == expected, "wire idempotency key differs")
    return seq


def row_digest(selected, ordinal, previous, seq, key, raw):
    return digest_row(selected, ordinal, previous, seq, key, history.sha(raw))


def digest_row(selected, ordinal, previous, seq, key, body_sha256):
    """The existing ledger chain commits body digests, not database layout."""
    return history.sha(ROW_DOMAIN + audit.canonical({
        "scope": selected, "ordinal": ordinal, "previous_sha256": previous,
        "sequence": seq, "idempotency_key": key, "body_sha256": audit.sha(body_sha256),
    }))


def schema(db):
    return db.execute(
        "SELECT type,name,sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()


def validate_schema(db, selected):
    require(schema(db) == [
        ("table", "receiver_claims", SCHEMA[1]),
        ("table", "receiver_scope", SCHEMA[0]),
    ], "invalid receiver ledger schema")
    rows = db.execute("SELECT singleton,scope FROM receiver_scope LIMIT 2").fetchall()
    require(rows == [(1, audit.canonical(selected))], "receiver ledger scope differs")


def replay(db, selected, expected_head):
    validate_schema(db, selected)
    require(db.execute("SELECT count(*) FROM receiver_claims").fetchone()[0]
            <= delivery.MAX_EVENTS, "receiver ledger capacity exceeded")
    head = genesis(selected)
    retained = {}
    keys = set()
    # Retain only sequence/key/digest and ordinal; avoid loading a full
    # 128 MiB ledger into memory. Body equality at export is separately checked.
    for ordinal, row in enumerate(db.execute(
        "SELECT ordinal,sequence,event_key,body,digest FROM receiver_claims ORDER BY ordinal"
    ), start=1):
        index, seq, key, raw, digest = row
        require(type(index) is int and index == ordinal and type(seq) is int
                and type(raw) is bytes, "invalid receiver ledger ordinal or body")
        require(wire(raw, key, selected) == seq, "receiver ledger sequence differs")
        require(seq not in retained and key not in keys, "duplicate receiver ledger identity")
        require(audit.sha(digest) == row_digest(selected, ordinal, head, seq, key, raw),
                "receiver ledger chain differs")
        retained[seq] = (key, history.sha(raw))
        keys.add(key)
        head = digest
    require(audit.sha(expected_head) == head, "independently selected receiver head differs")
    return head, retained


def result(selected, head, count, **extra):
    return {
        "schema_version": 1, "kind": "fleet_receiver_ledger_receipt", **selected,
        "receiver_ledger_head_sha256": head, "retained_claim_count": count, **extra,
        "receiver_ledger_completeness_attested": False,
        "http_sender_authenticated": False,
        "receiver_acceptance_independently_attested": False,
        "external_custody_attested": False,
        "downstream_notification_attested": False,
        "recovery_attested": False, "acknowledgement_authorized": False,
        "delivery_retry_authorized": False, "trading_authorization": False,
    }


def initialize(args):
    selected = scope(args)
    require(not args.ledger.exists(), "receiver ledger already exists")
    with history.database(args.ledger, write=True) as db:
        require(not schema(db), "receiver ledger already initialized")
        for statement in SCHEMA:
            db.execute(statement)
        db.execute("INSERT INTO receiver_scope VALUES (1,?)", (audit.canonical(selected),))
        head, retained = replay(db, selected, genesis(selected))
        require(not retained, "unexpected initial receiver claims")
    return result(selected, head, 0, initialized=True)


def record(args):
    selected = scope(args)
    audit.sha(args.receiver_head_sha256)
    require(args.ledger.exists(), "initialize receiver ledger first")
    # These are the exact bytes the receiver operator selected from its own
    # accepted input, not a reconstruction from a sender-side preview.
    with audit.pinned_regular(args.body, history.MAX_ROW, args.body_sha256) as (raw, _):
        audit.sha(args.body_sha256)
        seq = wire(raw, args.idempotency_key, selected)
    with history.database(args.ledger, write=True) as db:
        head, retained = replay(db, selected, args.receiver_head_sha256)
        if seq in retained:
            require(retained[seq] == (args.idempotency_key, history.sha(raw)),
                    "conflicting acceptance for retained sequence")
            # Digest match alone is not a replacement for exact byte equality.
            require(db.execute("SELECT body FROM receiver_claims WHERE sequence=?", (seq,))
                    .fetchone() == (raw,), "retained wire bytes differ")
            appended = False
        else:
            require(len(retained) < delivery.MAX_EVENTS, "receiver ledger full")
            ordinal = len(retained) + 1
            head = row_digest(selected, ordinal, head, seq, args.idempotency_key, raw)
            db.execute("INSERT INTO receiver_claims VALUES (?,?,?,?,?)",
                       (ordinal, seq, args.idempotency_key, raw, head))
            appended = True
        count = len(retained) + int(appended)
    return result(selected, head, count, appended=appended, sequence=seq,
                  idempotency_key=args.idempotency_key, body_sha256=history.sha(raw))


def inspect(args):
    selected = scope(args)
    with history.database(args.ledger, write=False) as db:
        head, retained = replay(db, selected, args.receiver_head_sha256)
    return result(selected, head, len(retained), selected_receiver_head_verified=True)


def export(args):
    selected = scope(args)
    audit.sha(args.receiver_head_sha256)
    require(args.ledger.resolve() != args.history.resolve(), "distinct receiver and sender history required")
    heads, baseline, events = sender.selected(args)
    header = sender.header(args, heads, baseline)
    require(all(header[key] == selected[key] for key in SCOPE_FIELDS),
            "selected sender history scope differs")
    exact = {seq: (key, raw) for seq, key, raw in events}
    with history.database(args.ledger, write=False) as db:
        head, retained = replay(db, selected, args.receiver_head_sha256)
        accepted = []
        for seq, key, raw in db.execute(
                "SELECT sequence,event_key,body FROM receiver_claims ORDER BY sequence"):
            require(exact.get(seq) == (key, raw), "retained receiver event outside or differs from selection")
            accepted.append({"sequence": seq, "idempotency_key": key, "body_sha256": history.sha(raw)})
        require(len(accepted) == len(retained), "receiver inventory count differs")
    value = {"schema_version": 1, "kind": receiver.KIND, **selected,
             "selected_head_sha256": heads[-1], "selected_sequence": len(heads) - 1,
             "accepted_events": accepted}
    raw = audit.canonical(value)
    receiver.inventory(raw)
    audit.write_exclusive(args.output, raw)
    return result(selected, head, len(retained), selected_receiver_head_verified=True,
                  selected_history_verified=True, selected_head_sha256=heads[-1],
                  selected_sequence=len(heads)-1, receiver_inventory_sha256=history.sha(raw))


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    sub = p.add_subparsers(dest="action", required=True)
    for action in ("initialize", "record", "inspect", "export"):
        c = sub.add_parser(action, allow_abbrev=False)
        c.add_argument("--ledger", type=Path, required=True)
        for name in ("config-sha256", "delivery-config-sha256", "baseline-head-sha256"):
            c.add_argument("--" + name, required=True)
        if action != "initialize":
            c.add_argument("--receiver-head-sha256", required=True)
        if action == "record":
            c.add_argument("--body", type=Path, required=True)
            c.add_argument("--body-sha256", required=True)
            c.add_argument("--idempotency-key", required=True)
        if action == "export":
            for name in ("config", "delivery-config", "history", "output"):
                c.add_argument("--" + name, type=Path, required=True)
            c.add_argument("--head-sha256", required=True)
    return p


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        report = {"initialize": initialize, "record": record,
                  "inspect": inspect, "export": export}[args.action](args)
        sys.stdout.buffer.write(audit.canonical(report))
        return 0
    except (ValueError, KeyError, TypeError, OSError, sqlite3.Error,
            OverflowError, RecursionError, relay.Refused):
        print("Fleet receiver ledger operation refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
