#!/usr/bin/env python3
"""Deliver selected fleet incident sweep changes to an explicit HTTPS recipient.

No engine calls, trading, acknowledgements, automatic observation, or live
recovery inference. Retain a bounded outbox before sending; the receiver
must deduplicate immutable idempotency keys.
"""
import argparse
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import sqlite3
import stat
import sys

import canary_audit as audit
import collect_fleet_observations as fleet
import fleet_delivery_worker as workers
import fleet_mtls
import record_fleet_incidents as history
import relay_session_alerts as relay

CONFIRM = "deliver-selected-fleet-incidents"
TOKEN_ENV = "APEXES_FLEET_INCIDENT_WEBHOOK_TOKEN"
MAX_CONFIG = 8192
MAX_EVENTS = history.MAX_SWEEPS
MAX_DELIVERIES = 8
require = audit.require
SCHEMA = """
CREATE TABLE delivery_scope (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    config_sha256 TEXT NOT NULL,
    observed_sequence INTEGER NOT NULL,
    observed_head TEXT NOT NULL
);
CREATE TABLE deliveries (
    sequence INTEGER PRIMARY KEY,
    event_key TEXT NOT NULL UNIQUE,
    body BLOB NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending','accepted'))
);
"""


def config(args):
    with audit.pinned_regular(args.delivery_config, MAX_CONFIG, args.delivery_config_sha256) as (raw, _):
        selected = audit.parse(raw, MAX_CONFIG)
    require(type(selected) is dict, "invalid delivery selection")
    version = selected.get("schema_version")
    require(type(version) is int and version in (1, 2), "unsupported delivery selection")
    keys = ("schema_version", "fleet_config_sha256", "baseline_head_sha256", "webhook")
    fleet.fields(selected, keys if version == 1 else (*keys, "tls"))
    if version == 2:
        fleet_mtls.bundle_selection(selected["tls"])
    require(audit.sha(selected["fleet_config_sha256"]) == audit.sha(args.config_sha256),
            "fleet configuration differs")
    audit.sha(selected["baseline_head_sha256"])
    relay.endpoint(selected["webhook"], False)
    return selected


def event(config_pin, entry):
    body = entry["body"]
    # Explicitly state observations, not inferred transitions or recovery.
    # No financial totals, receipt preimages, credentials or source URLs.
    changes = body["changes"]
    if not changes:
        return None
    value = {
        "schema_version": 1, "event": "fleet_incident_sweep_changes",
        "fleet_config_sha256": body["config_sha256"],
        "sweep_sequence": body["sequence"], "sweep_sha256": entry["sha256"],
        "previous_sweep_sha256": body["previous_sha256"],
        "started_ns": body["started_ns"], "completed_ns": body["completed_ns"],
        "gap_exceeds_30s": body["gap_exceeds_30s"],
        "observed_changes": changes,
        "continuous_coverage": False, "recovery_attested": False,
        "acknowledgement_authorized": False, "trading_authorization": False,
    }
    raw = audit.canonical(value)
    require(len(raw) <= history.MAX_ROW, "delivery event exceeds bound")
    key = history.sha(b"APEXES-FLEET-INCIDENT-DELIVERY-V1\n" +
                      config_pin.encode("ascii") + b"\n" + raw)
    return body["sequence"], key, raw


def selection(args):
    selected = config(args)
    pin = audit.sha(args.head_sha256)
    result = history.inspect(args)
    require(result["head_pin_matches"] is True and result["head_sha256"] == pin,
            "independently selected history head required")
    entries = result["sweeps"]
    heads = [history.GENESIS, *(e["sha256"] for e in entries)]
    require(selected["baseline_head_sha256"] in heads, "selected baseline not in history")
    baseline = heads.index(selected["baseline_head_sha256"])
    events = []
    for entry in entries[baseline:]:
        row = event(args.delivery_config_sha256, entry)
        if row is not None:
            events.append(row)
    require(len(events) <= MAX_EVENTS, "delivery event capacity")
    return selected, heads, baseline, events


@contextmanager
def lock_state(directory):
    directory = Path(directory)
    require(directory.is_absolute(), "absolute private delivery state directory required")
    directory.mkdir(mode=0o700, parents=False, exist_ok=True)
    info = directory.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid()
            and not info.st_mode & 0o077, "private delivery state directory required")
    fd = relay.private_file(directory / "delivery.lock")
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise relay.Refused("another delivery invocation holds the lock") from None
        yield directory / "outbox.sqlite3"
    finally:
        os.close(fd)


def bind(db, config_pin, heads, baseline, events):
    schema = db.execute(
        "SELECT type,name FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()
    if not schema:
        for statement in SCHEMA.strip().split(";"):
            if statement.strip():
                db.execute(statement)
        db.execute("INSERT INTO delivery_scope VALUES (1,?,?,?)",
                   (config_pin, baseline, heads[baseline]))
    else:
        require(schema == [("table", "deliveries"), ("table", "delivery_scope")],
                "invalid delivery schema")
    scope = db.execute("SELECT singleton,config_sha256,observed_sequence,observed_head "
                       "FROM delivery_scope LIMIT 2").fetchall()
    require(len(scope) == 1, "unbound delivery state")
    singleton, retained_pin, previous, previous_head = scope[0]
    require(singleton == 1 and retained_pin == config_pin and type(previous) is int
            and baseline <= previous < len(heads) and previous_head == heads[previous],
            "delivery scope or retained history prefix differs")
    retained = db.execute("SELECT sequence,event_key,body,state FROM deliveries "
                          "ORDER BY sequence LIMIT ?", (MAX_EVENTS + 1,)).fetchall()
    expected = [row for row in events if row[0] <= previous]
    require(len(retained) == len(expected), "incomplete retained delivery inventory")
    pending_seen = False
    for row, exact in zip(retained, expected, strict=True):
        require(row[:3] == exact and row[3] in ("pending", "accepted"),
                "retained delivery changed")
        if row[3] == "pending":
            pending_seen = True
        else:
            require(not pending_seen, "noncausal delivery acceptance")
    new = [row for row in events if row[0] > previous]
    db.executemany("INSERT INTO deliveries VALUES (?,?,?,'pending')", new)
    db.execute("UPDATE delivery_scope SET observed_sequence=?,observed_head=? WHERE singleton=1",
               (len(heads)-1, heads[-1]))
    return len(new)


def pending(db):
    return db.execute("SELECT sequence,event_key,body FROM deliveries WHERE state='pending' "
                      "ORDER BY sequence LIMIT ?", (MAX_DELIVERIES,)).fetchall()


def accept(db, row):
    cursor = db.execute("UPDATE deliveries SET state='accepted' "
                        "WHERE sequence=? AND event_key=? AND body=? AND state='pending'", row)
    require(cursor.rowcount == 1, "delivery acceptance changed")


def counts(db):
    rows = dict(db.execute("SELECT state,count(*) FROM deliveries GROUP BY state"))
    return {state: rows.get(state, 0) for state in ("pending", "accepted")}


def report(args, heads, baseline, events):
    return {"schema_version": 1, "kind": "fleet_incident_delivery",
            "fleet_config_sha256": args.config_sha256,
            "delivery_config_sha256": args.delivery_config_sha256,
            "baseline_head_sha256": heads[baseline], "selected_head_sha256": heads[-1],
            "selected_sweep_count": len(heads)-1-baseline,
            "selected_event_count": len(events),
            "continuous_coverage": False, "recovery_attested": False,
            "downstream_notification_attested": False, "acknowledgement_authorized": False,
            "trading_authorization": False}


def preview(args):
    require(args.confirm is None and args.state_dir is None, "preview forbids delivery options")
    _, heads, baseline, events = selection(args)
    return {**report(args, heads, baseline, events), "delivery_attempted": False,
            "selected_events": [{"sequence": seq, "idempotency_key": key,
                                 "body_sha256": history.sha(raw)} for seq, key, raw in events]}


def deliver(args, environ=None, transport=None):
    require(args.confirm == CONFIRM and args.state_dir is not None, "explicit delivery confirmation required")
    selected, heads, baseline, events = selection(args)
    if transport is None:
        transport = workers.DeadlineTransport(relay.token(os.environ if environ is None else environ, TOKEN_ENV), tls=selected.get("tls"))
    accepted = 0
    delivery_ok = True
    with lock_state(args.state_dir) as path:
        require(path.absolute() != args.history.absolute(), "delivery state must be separate from history")
        # Commit the complete verified selection, including any no-change
        # suffix, before sending. A rewritten/truncated history cannot drop
        # previously pending or accepted events on a later invocation.
        with history.database(path, write=True) as db:
            new = bind(db, args.delivery_config_sha256, heads, baseline, events)
            queue = pending(db)
        for row in queue:
            _, key, raw = row
            try:
                transport.send(selected["webhook"], key, raw.decode("ascii"))
            except relay.Refused:
                delivery_ok = False
                break
            with history.database(path, write=True) as db:
                accept(db, row)
            accepted += 1
        with history.database(path, write=False) as db:
            totals = counts(db)
    return {**report(args, heads, baseline, events), "delivery_attempted": bool(queue),
            "delivery_ok": delivery_ok, "enqueued_this_run": new,
            "accepted_this_run": accepted, **totals}


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("action", choices=("preview", "deliver"))
    for name in ("config", "history", "delivery-config"):
        p.add_argument("--" + name, type=Path, required=True)
    for name in ("config-sha256", "head-sha256", "delivery-config-sha256"):
        p.add_argument("--" + name, required=True)
    p.add_argument("--state-dir", type=Path)
    p.add_argument("--confirm")
    return p


def main():
    args = parser().parse_args()
    try:
        result = preview(args) if args.action == "preview" else deliver(args)
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError,
            sqlite3.Error, relay.Refused):
        print("Fleet incident delivery refused; inspect the original selection and state", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(audit.canonical(result))
    return 0 if args.action == "preview" or (result["delivery_ok"] and not result["pending"]) else 2


if __name__ == "__main__":
    sys.exit(main())
