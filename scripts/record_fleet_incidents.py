#!/usr/bin/env python3
"""Retain bounded, read-only selected-fleet incident observations.

An unavailable sample is not a recovery. This local history neither proves
continuous availability between sweeps nor changes an engine's state.
"""
import argparse
from contextlib import contextmanager, nullcontext
import hashlib
import os
from pathlib import Path
import sqlite3
import stat
import sys
import time

import canary_audit as audit
import collect_fleet_observations as fleet
import relay_session_alerts as relay
import fleet_receipt_archive as receipts

MAX_SWEEPS = 4096
MAX_ROW = 32768
MAX_DB = 160 * 1024 * 1024
GENESIS = "0" * 64
MAX_GAP_NS = 30_000_000_000
DOMAIN = b"APEXES-FLEET-INCIDENT-SWEEP-V1\n"
require = audit.require
fields = fleet.fields
HEALTH = ("unavailable", "unknown", "halted", "blocked", "degraded",
          "initializing", "reconciling", "running")
SNAPSHOT = ("unavailable", "fresh_priced", "fresh_unpriced", "not_fresh")
SCHEMA = """
CREATE TABLE scope (config_sha256 TEXT PRIMARY KEY NOT NULL);
CREATE TABLE sweeps (seq INTEGER PRIMARY KEY, body BLOB NOT NULL, digest TEXT NOT NULL);
"""


def sha(data):
    return hashlib.sha256(data).hexdigest()


def selected(args):
    with audit.pinned_regular(args.config, fleet.MAX_CONFIG, args.config_sha256) as (raw, _):
        return fleet.config(raw)


def identity(row):
    return {key: row[key] for key in ("session_id", "mode", "network")}


def projection(receipt, rows, pin):
    require(receipt["config_sha256"] == pin, "wrong sweep selection")
    require(len(receipt["sessions"]) == len(rows), "incomplete fleet sweep")
    states = []
    for expected, item in zip(rows, receipt["sessions"], strict=True):
        require(identity(item) == identity(expected), "unexpected sweep identity")
        observed = item["observation"]
        if observed is None:
            state = dict(health="unavailable", snapshot="unavailable")
        else:
            # Preserve distinct degraded/initializing/reconciling phases;
            # halted takes precedence over other blocks.
            phase = observed["health_phase"]
            if observed["halted"] is True or phase == "Halted":
                health = "halted"
            elif phase in ("Degraded", "Initializing", "Reconciling"):
                health = phase.lower()
            elif observed["blocks_submissions"] is True:
                health = "blocked"
            elif (observed["halted"] is False and observed["blocks_submissions"] is False
                  and phase == "Running"):
                health = "running"
            else:
                health = "unknown"
            snapshot = ("fresh_priced" if observed["equity_priced"] else "fresh_unpriced"
                        ) if item["fresh_at_rollup"] else "not_fresh"
            state = dict(health=health, snapshot=snapshot)
        states.append(identity(expected) | state)
    return states


def transitions(before, after):
    # Explicitly an observed state change, not an inferred event time or
    # a declaration that an inaccessible engine recovered.
    old = {row["session_id"]: row for row in before}
    changes = []
    for row in after:
        previous = old.get(row["session_id"])
        for axis in ("health", "snapshot"):
            prior = previous[axis] if previous else None
            current = row[axis]
            if prior != current:
                changes.append({"session_id": row["session_id"], "axis": axis,
                                "previous": prior, "current": current})
    return changes


def path_check(path, *, create):
    path = Path(path).absolute()
    parent = path.parent.lstat()
    require(stat.S_ISDIR(parent.st_mode) and parent.st_uid == os.geteuid()
            and not parent.st_mode & 0o077, "private history directory required")
    if create and not path.exists():
        # Exclusive creation; a symlink or concurrent creator refuses rather
        # than following or replacing an existing file.
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        os.close(fd)
        # Make initial filename durable before publishing any observations.
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
            and info.st_nlink == 1 and stat.S_IMODE(info.st_mode) == 0o600
            and info.st_size <= MAX_DB, "unsafe history file")
    # SQLite DELETE journaling uses private parent directory. Do not adopt
    # an externally created WAL or sidecar. A genuine crash rollback journal
    # is left for SQLite to recover under the same trusted directory.
    for suffix in ("-wal", "-shm"):
        require(not os.path.lexists(str(path) + suffix), "unexpected history sidecar")
    sidecar = Path(str(path) + "-journal")
    if os.path.lexists(sidecar):
        info = sidecar.lstat()
        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
                and info.st_nlink == 1 and not info.st_mode & 0o077
                and info.st_size <= MAX_DB, "unsafe rollback journal")
    return path


@contextmanager
def database(path, *, write):
    path = path_check(path, create=write)
    connection = sqlite3.connect(path.as_uri() + ("?mode=rw" if write else "?mode=ro"),
                                 uri=True, timeout=5, isolation_level=None)
    try:
        connection.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, MAX_ROW * 2)
        connection.execute("PRAGMA trusted_schema=OFF")
        if write:
            require(connection.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete",
                    "unsupported journal mode")
            connection.execute("PRAGMA synchronous=FULL")
            pages = MAX_DB // connection.execute("PRAGMA page_size").fetchone()[0]
            connection.execute(f"PRAGMA max_page_count={pages}")
        connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        yield connection
        connection.execute("COMMIT")
    except BaseException:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        raise
    finally:
        connection.close()


def initialize(connection, pin, write):
    schema = connection.execute(
        "SELECT type,name FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()
    if not schema and write:
        for statement in SCHEMA.strip().split(";"):
            if statement.strip():
                connection.execute(statement)
        connection.execute("INSERT INTO scope VALUES (?)", (pin,))
    else:
        require(schema == [("table", "scope"), ("table", "sweeps")], "invalid history schema")
    require(connection.execute("SELECT config_sha256 FROM scope LIMIT 2").fetchall() == [(pin,)],
            "history selection differs; use a new history for a new configuration")


def make_body(seq, prev, pin, begin, end, states, previous, receipt_digest):
    require(type(begin) is int and type(end) is int and 0 < begin <= end < 2**63,
            "invalid sweep clock")
    require(previous is None or begin > previous["completed_ns"],
            "noncausal or overlapping sweep")
    return {
        "schema_version": 1, "sequence": seq, "previous_sha256": prev,
        "config_sha256": pin, "started_ns": begin, "completed_ns": end,
        "gap_exceeds_30s": previous is not None and begin - previous["completed_ns"] > MAX_GAP_NS,
        "states": states,
        "changes": transitions(previous["states"] if previous else [], states),
        "fleet_receipt_sha256": receipt_digest,
    }


def check_states(states, rows):
    require(type(states) is list and len(states) == len(rows), "incomplete history state")
    for state, expected in zip(states, rows, strict=True):
        fields(state, ("session_id", "mode", "network", "health", "snapshot"))
        require(identity(state) == identity(expected)
                and state["health"] in HEALTH and state["snapshot"] in SNAPSHOT
                and ((state["health"] == "unavailable") == (state["snapshot"] == "unavailable")),
                "invalid history state")


def replay(connection, rows, pin, *, retain=False):
    require(connection.execute("SELECT count(*) FROM sweeps").fetchone()[0] <= MAX_SWEEPS,
            "history capacity exceeded")
    return replay_rows(connection.execute("SELECT seq,body,digest FROM sweeps ORDER BY seq"),
                       rows, pin, retain=retain)


def replay_rows(records, rows, pin, *, retain=False):
    """Shared canonical replay for SQLite and independently pinned transfers."""
    previous, digest = None, GENESIS
    entries = []
    count = 0
    for seq, raw, claimed in records:
        count += 1
        require(seq == count and count <= MAX_SWEEPS and type(raw) is bytes, "invalid history sequence")
        audit.sha(claimed)
        require(sha(DOMAIN + raw) == claimed, "history digest mismatch")
        body = audit.parse(raw, MAX_ROW)
        require(type(body) is dict and type(body.get("schema_version")) is int
                and body["schema_version"] == 1, "invalid history version")
        check_states(body["states"], rows)
        audit.sha(body["fleet_receipt_sha256"])
        expected = make_body(seq, digest, pin, body["started_ns"], body["completed_ns"],
                             body["states"], previous, body["fleet_receipt_sha256"])
        require(raw == audit.canonical(expected), "history chain or transition mismatch")
        previous, digest = body, claimed
        if retain:
            entries.append({"body": body, "sha256": claimed})
    return count, previous, digest, entries


def record(args, collector=fleet.collect):
    rows = selected(args)
    archive_path = getattr(args, "receipt_archive", None)
    archive_context = receipts.open_archive(archive_path) if archive_path is not None else nullcontext()
    with database(args.history, write=True) as connection, archive_context as archive:
        initialize(connection, args.config_sha256, True)
        count, previous, prev_digest, _ = replay(connection, rows, args.config_sha256)
        head_pin = getattr(args, "head_sha256", None)
        if head_pin is not None:
            audit.sha(head_pin)
            require(head_pin == prev_digest, "independently selected history head differs")
        require(count < MAX_SWEEPS, "history full; select a new independently retained history")
        if archive is not None:
            archive.capacity(additional=receipts.MAX_RECEIPT)
        begin = time.time_ns()
        require(previous is None or begin > previous["completed_ns"], "noncausal sweep clock")
        # Serialize concurrent collectors before sending any read requests.
        # Invalid credentials or collection failure roll back the transaction.
        receipt, end = collector(args)
        receipt_bytes = audit.canonical(receipt)
        if archive_path is not None:
            receipt = receipts.validate(receipt_bytes, rows, args.config_sha256, end)
        states = projection(receipt, rows, args.config_sha256)
        check_states(states, rows)
        body = make_body(count + 1, prev_digest, args.config_sha256, begin, end,
                         states, previous, sha(receipt_bytes))
        raw = audit.canonical(body)
        require(len(raw) <= MAX_ROW, "history row exceeds bound")
        digest = sha(DOMAIN + raw)
        if archive_path is not None:
            # First durably retain the exact preimage, then append the
            # journal reference. A failed DB commit may leave an orphan,
            # never a successful new entry with a missing preimage.
            require(archive.retain(receipt_bytes) == body["fleet_receipt_sha256"],
                    "archive digest differs")
        connection.execute("INSERT INTO sweeps VALUES (?,?,?)", (count + 1, raw, digest))
    return {"schema_version": 1, "kind": "fleet_incident_sweep", "body": body,
            "sha256": digest, "previous_head_pin_matches": head_pin is not None,
            "receipt_archived": archive_path is not None,
            "continuous_coverage": False, "trading_authorization": False,
            "acknowledgement_authorized": False}


def inspect(args):
    rows = selected(args)
    with database(args.history, write=False) as connection:
        initialize(connection, args.config_sha256, False)
        count, _, digest, entries = replay(connection, rows, args.config_sha256, retain=True)
    pin = getattr(args, "head_sha256", None)
    if pin is not None:
        audit.sha(pin)
        require(pin == digest, "independently selected history head differs")
    return {"schema_version": 1, "kind": "fleet_incident_history",
            "config_sha256": args.config_sha256, "sweep_count": count,
            "head_sha256": digest, "head_pin_matches": pin is not None,
            "sweeps": entries, "continuous_coverage": False,
            "independent_custody_verified": False, "trading_authorization": False,
            "acknowledgement_authorized": False}


def review_archive(args):
    """Offline, selected full-history verification; no credentials or writes."""
    require(getattr(args, "receipt_archive", None) is not None,
            "receipt archive required")
    pin = audit.sha(args.head_sha256)
    rows = selected(args)
    with database(args.history, write=False) as connection:
        initialize(connection, args.config_sha256, False)
        count, _, digest, entries = replay(connection, rows, args.config_sha256, retain=True)
        require(count > 0 and digest == pin, "selected nonempty history head differs")
        with receipts.open_archive(args.receipt_archive) as archive:
            files = archive.capacity()
            referenced = set()
            for entry in entries:
                body = entry["body"]
                source = body["fleet_receipt_sha256"]
                raw = archive.read(source)
                receipt = receipts.validate(raw, rows, args.config_sha256, body["completed_ns"])
                require(projection(receipt, rows, args.config_sha256) == body["states"],
                        "receipt incident projection differs")
                referenced.add(source)
            # Orphans can exist after an interrupted database publication.
            # They are not claimed as observations or silently deleted.
            require(archive.capacity() == files, "archive changed during review")
    return {"schema_version": 1, "kind": "fleet_incident_receipt_review",
            "config_sha256": args.config_sha256, "head_sha256": digest,
            "sweep_count": count, "referenced_receipt_count": len(referenced),
            "unreferenced_file_count": files - len(referenced),
            "exact_receipt_preimages_verified": True,
            "incident_projections_verified": True, "head_pin_matches": True,
            "continuous_coverage": False, "source_authenticity_verified": False,
            "independent_custody_verified": False, "trading_authorization": False,
            "acknowledgement_authorized": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("record", "inspect", "review-archive"))
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--config-sha256", required=True)
    parser.add_argument("--history", type=Path, required=True)
    parser.add_argument("--head-sha256", help="independently retained head to inspect or extend")
    parser.add_argument("--receipt-archive", type=Path, help="private directory; contains sensitive receipt values")
    args = parser.parse_args()
    try:
        require(args.command != "inspect" or args.receipt_archive is None,
                "use review-archive to verify receipt preimages")
        if args.command == "review-archive":
            result = review_archive(args)
        else:
            result = record(args) if args.command == "record" else inspect(args)
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError,
            sqlite3.Error, relay.Refused):
        print("Fleet incident history refused", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(audit.canonical(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
