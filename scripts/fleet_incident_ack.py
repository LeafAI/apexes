#!/usr/bin/env python3
"""Shared signed incident acknowledgement for selected fleet observations.

Only acknowledges an observed occurrence as of a selected history head.
Does not suppress delivery, resolve incidents, or command an engine.
"""
import argparse
import hashlib
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

import canary_audit as audit
import canary_release as policy
import record_fleet_incidents as history

MAX_REGISTRY = 64 * 1024
MAX_STATEMENT = 4096
MAX_ACKS = 256
MAX_LIFETIME_NS = 300 * 10**9
GENESIS = "0" * 64
SIGN_DOMAIN = b"APEXES-FLEET-ACK-SIGNATURE-V1\n"
ROW_DOMAIN = b"APEXES-FLEET-ACK-ROW-V1\n"
OCCURRENCE_DOMAIN = b"APEXES-FLEET-INCIDENT-OCCURRENCE-V1\n"
require = audit.require
SCHEMA = """
CREATE TABLE ack_scope (fleet_pin TEXT NOT NULL, registry_pin TEXT NOT NULL);
CREATE TABLE acknowledgements (
    seq INTEGER PRIMARY KEY, occurrence_id TEXT NOT NULL UNIQUE,
    body BLOB NOT NULL, digest TEXT NOT NULL
);
"""


def digest(domain, value):
    return hashlib.sha256(domain + audit.canonical(value)).hexdigest()


def exact(value, fields):
    require(type(value) is dict and set(value) == set(fields), "invalid fields")


def identifier(value):
    require(type(value) is str and policy.IDENT.fullmatch(value), "invalid operator identity")
    return value


def registry(raw):
    value = audit.parse(raw, MAX_REGISTRY)
    exact(value, ("schema_version", "namespace", "fleet_config_sha256", "operators"))
    require(type(value["schema_version"]) is int and value["schema_version"] == 1,
            "invalid registry version")
    identifier(value["namespace"])
    audit.sha(value["fleet_config_sha256"])
    require(type(value["operators"]) is list and 1 <= len(value["operators"]) <= 32,
            "invalid operator registry size")
    operators, pins = {}, set()
    for item in value["operators"]:
        exact(item, ("identity", "key_sha256", "public_key_pem"))
        name, pin = identifier(item["identity"]), audit.sha(item["key_sha256"])
        require(name not in operators and pin not in pins, "duplicate operator or key")
        pem = item["public_key_pem"]
        require(type(pem) is str and pem.isascii() and 0 < len(pem) <= audit.MAX_PUBLIC_KEY,
                "invalid public key")
        operators[name] = item
        pins.add(pin)
    return value, operators


def occurrences(sweeps, fleet_pin):
    """Each bad state transition or observation gap starts a new occurrence.

    Resolution is only a later observation, not a claim of continuous recovery.
    """
    active, all_rows, heads = {}, {}, {}
    for entry in sweeps:
        body = entry["body"]
        seq, head = body["sequence"], entry["sha256"]
        heads[head] = (seq, body["completed_ns"])
        for row in body["states"]:
            for axis, healthy in (("health", "running"), ("snapshot", "fresh_priced")):
                key = row["session_id"], axis
                state = row[axis]
                previous = active.get(key)
                if previous is not None and (
                    previous["state"] != state or body["gap_exceeds_30s"]
                ):
                    previous["last_sequence"] = seq - 1
                    del active[key]
                if state == healthy:
                    continue
                if key not in active:
                    identity = {
                        "fleet_config_sha256": fleet_pin, "session_id": row["session_id"],
                        "mode": row["mode"], "network": row["network"], "axis": axis,
                        "state": state, "onset_sequence": seq, "onset_sha256": head,
                    }
                    occurrence_id = digest(OCCURRENCE_DOMAIN, identity)
                    current = identity | {"occurrence_id": occurrence_id, "last_sequence": None}
                    active[key] = current
                    all_rows[occurrence_id] = current
    return active, all_rows, heads


def prepare(selected, registry_pin, actor, occurrence, history_head, issued_ns, expires_ns):
    identifier(actor)
    require(type(issued_ns) is int and type(expires_ns) is int
            and 0 < issued_ns < expires_ns < 2**63
            and expires_ns - issued_ns <= MAX_LIFETIME_NS, "invalid signature lifetime")
    return {
        "schema_version": 1, "kind": "acknowledge_observed_incident",
        "namespace": selected["namespace"], "registry_sha256": registry_pin,
        "fleet_config_sha256": selected["fleet_config_sha256"],
        "actor": actor, "occurrence_id": audit.sha(occurrence),
        "history_head_sha256": audit.sha(history_head),
        "issued_ns": issued_ns, "expires_ns": expires_ns,
    }


def validate_statement(statement, selected, operators, registry_pin, incidents, heads):
    exact(statement, ("schema_version", "kind", "namespace", "registry_sha256",
                      "fleet_config_sha256", "actor", "occurrence_id",
                      "history_head_sha256", "issued_ns", "expires_ns"))
    actor = statement["actor"]
    require(type(actor) is str and actor in operators, "unknown operator")
    expected = prepare(selected, registry_pin, actor, statement["occurrence_id"],
                       statement["history_head_sha256"], statement["issued_ns"],
                       statement["expires_ns"])
    require(audit.canonical(statement) == audit.canonical(expected),
            "statement does not bind the selected registry and fleet")
    occurrence = incidents.get(statement["occurrence_id"])
    head = heads.get(statement["history_head_sha256"])
    require(occurrence is not None and head is not None, "unknown incident or history head")
    seq, completed = head
    require(occurrence["onset_sequence"] <= seq
            and (occurrence["last_sequence"] is None or seq <= occurrence["last_sequence"])
            and completed <= statement["issued_ns"], "incident not active at signed observation")
    return operators[actor]


def verify(statement, signature, operator):
    return audit.verify_signature(SIGN_DOMAIN + audit.canonical(statement),
                                  operator["public_key_pem"].encode("ascii"), signature,
                                  operator["key_sha256"])


def initialize(db, fleet_pin, registry_pin, write):
    schema = db.execute("SELECT type,name FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' "
                        "ORDER BY name").fetchall()
    if not schema and write:
        for stmt in SCHEMA.strip().split(";"):
            if stmt.strip():
                db.execute(stmt)
        db.execute("INSERT INTO ack_scope VALUES (?,?)", (fleet_pin, registry_pin))
    else:
        require(schema == [("table", "ack_scope"), ("table", "acknowledgements")],
                "invalid acknowledgement schema")
    require(db.execute("SELECT fleet_pin,registry_pin FROM ack_scope LIMIT 2").fetchall()
            == [(fleet_pin, registry_pin)], "acknowledgement scope changed")


def replay(db, selected, operators, registry_pin, incidents, heads):
    require(db.execute("SELECT count(*) FROM acknowledgements").fetchone()[0] <= MAX_ACKS,
            "acknowledgement capacity exceeded")
    return replay_rows(db.execute("SELECT seq,occurrence_id,body,digest FROM acknowledgements ORDER BY seq"),
                       selected, operators, registry_pin, incidents, heads)


def replay_rows(records, selected, operators, registry_pin, incidents, heads):
    """Shared signature and chain verification for local and portable rows."""
    count, previous, last_ns, acknowledged = 0, GENESIS, 0, {}
    for seq, occurrence_id, raw, claimed in records:
        count += 1
        require(type(raw) is bytes and seq == count and count <= MAX_ACKS, "invalid journal sequence")
        body = audit.parse(raw, history.MAX_ROW)
        exact(body, ("schema_version", "sequence", "previous_sha256", "accepted_ns",
                     "statement", "signature_hex"))
        require(type(body["schema_version"]) is int and body["schema_version"] == 1
                and type(body["sequence"]) is int and body["sequence"] == seq
                and body["previous_sha256"] == previous
                and type(body["accepted_ns"]) is int and body["accepted_ns"] > last_ns,
                "invalid journal chain")
        statement = body["statement"]
        operator = validate_statement(statement, selected, operators, registry_pin, incidents, heads)
        require(statement["occurrence_id"] == occurrence_id and occurrence_id not in acknowledged
                and statement["issued_ns"] <= body["accepted_ns"] < statement["expires_ns"],
                "invalid accepted occurrence")
        signature = bytes.fromhex(body["signature_hex"])
        require(signature.hex() == body["signature_hex"], "noncanonical signature")
        verify(statement, signature, operator)
        require(raw == audit.canonical(body) and digest(ROW_DOMAIN, body) == claimed,
                "journal digest mismatch")
        acknowledged[occurrence_id] = body
        previous, last_ns = claimed, body["accepted_ns"]
    return count, previous, last_ns, acknowledged


def selected_history(args, connection):
    rows = history.selected(args)
    history.initialize(connection, args.config_sha256, False)
    count, _, head, sweeps = history.replay(connection, rows, args.config_sha256, retain=True)
    require(count > 0 and head == audit.sha(args.head_sha256), "selected history head differs")
    return occurrences(sweeps, args.config_sha256)


def operation(args, now=None):
    clock = time.time_ns if now is None else lambda: now
    with audit.pinned_regular(args.registry, MAX_REGISTRY, args.registry_sha256) as (raw, _):
        selected, operators = registry(raw)
    require(selected["fleet_config_sha256"] == audit.sha(args.config_sha256),
            "registry fleet differs")
    # Lock ordering is always incident-history read then acknowledgement
    # database. The result is explicitly as of this selected observation.
    with history.database(args.history, write=False) as source:
        active, incidents, heads = selected_history(args, source)
        if args.action == "list":
            return {"schema_version": 1, "kind": "fleet_observed_incidents",
                    "history_head_sha256": args.head_sha256,
                    "active": [row for _, row in sorted(active.items())],
                    "continuous_coverage": False, "recovery_attested": False,
                    "trading_authorized": False}
        if args.action == "prepare":
            now = clock()
            require(args.actor in operators, "unknown operator")
            incident = incidents.get(args.occurrence_id)
            require(incident is not None and incident["last_sequence"] is None,
                    "incident not currently observed")
            require(heads[args.head_sha256][1] <= now, "noncausal issue time")
            return prepare(selected, args.registry_sha256, args.actor, args.occurrence_id,
                           args.head_sha256, now, now + args.lifetime_seconds * 10**9)
        require(Path(args.ack_db).resolve() != Path(args.history).resolve(),
                "acknowledgement database must be separate")
        with history.database(args.ack_db, write=args.action == "acknowledge") as db:
            initialize(db, args.config_sha256, args.registry_sha256, args.action == "acknowledge")
            count, head, last_ns, acknowledged = replay(
                db, selected, operators, args.registry_sha256, incidents, heads)
            require(head == audit.sha(args.ack_head_sha256), "selected acknowledgement head differs")
            if args.action == "status":
                return {
                    "schema_version": 1, "kind": "fleet_incident_ack_status",
                    "history_head_sha256": args.head_sha256, "ack_head_sha256": head,
                    "registry_sha256": args.registry_sha256, "acknowledgement_count": count,
                    "active": [row | {"acknowledged": row["occurrence_id"] in acknowledged,
                                      "acknowledged_by": acknowledged[row["occurrence_id"]]["statement"]["actor"]
                                      if row["occurrence_id"] in acknowledged else None}
                               for _, row in sorted(active.items())],
                    "continuous_coverage": False, "recovery_attested": False,
                    "trading_authorized": False, "delivery_suppressed": False,
                }
            with audit.pinned_regular(args.statement, MAX_STATEMENT) as (stmt, _):
                statement = audit.parse(stmt, MAX_STATEMENT)
            with audit.pinned_regular(args.signature, audit.SIGNATURE_BYTES) as (signature, _):
                operator = validate_statement(statement, selected, operators,
                                              args.registry_sha256, incidents, heads)
                verify(statement, signature, operator)
            occurrence_id = statement["occurrence_id"]
            require(statement["history_head_sha256"] == args.head_sha256
                    and incidents[occurrence_id]["last_sequence"] is None,
                    "signed observation is no longer selected and active")
            now = clock()
            require(statement["issued_ns"] <= now < statement["expires_ns"],
                    "signature expired or not yet valid")
            if occurrence_id in acknowledged:
                outcome = "already_acknowledged"
            else:
                require(count < MAX_ACKS and now > last_ns, "journal full or noncausal acceptance")
                body = {"schema_version": 1, "sequence": count + 1, "previous_sha256": head,
                        "accepted_ns": now, "statement": statement, "signature_hex": signature.hex()}
                head = digest(ROW_DOMAIN, body)
                db.execute("INSERT INTO acknowledgements VALUES (?,?,?,?)",
                           (count + 1, occurrence_id, audit.canonical(body), head))
                acknowledged[occurrence_id] = body
                outcome = "acknowledged"
            return {"schema_version": 1, "kind": "fleet_incident_ack",
                    "history_head_sha256": args.head_sha256, "ack_head_sha256": head,
                    "occurrence_id": occurrence_id, "outcome": outcome,
                    "acknowledged_by": acknowledged[occurrence_id]["statement"]["actor"],
                    "trading_authorized": False, "recovery_attested": False,
                    "delivery_suppressed": False}


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("config", "history", "registry"):
        p.add_argument("--" + name, required=True, type=Path)
    for name in ("config-sha256", "head-sha256", "registry-sha256"):
        p.add_argument("--" + name, required=True)
    sub = p.add_subparsers(dest="action", required=True)
    sub.add_parser("list")
    prep = sub.add_parser("prepare")
    prep.add_argument("--actor", required=True)
    prep.add_argument("--occurrence-id", required=True)
    prep.add_argument("--lifetime-seconds", type=int, default=120, choices=range(1, 301), metavar="1..300")
    for name in ("status", "acknowledge"):
        child = sub.add_parser(name)
        child.add_argument("--ack-db", required=True, type=Path)
        child.add_argument("--ack-head-sha256", required=True)
        if name == "acknowledge":
            child.add_argument("--statement", required=True, type=Path)
            child.add_argument("--signature", required=True, type=Path)
    return p


def main():
    try:
        result = operation(parser().parse_args())
        sys.stdout.buffer.write(audit.canonical(result))
        return 0
    except (ValueError, KeyError, TypeError, OSError, RuntimeError, sqlite3.Error,
            OverflowError, subprocess.SubprocessError, RecursionError):
        print("Fleet incident acknowledgement refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
