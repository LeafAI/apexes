#!/usr/bin/env python3
"""Portable, offline verification of selected fleet acknowledgement history.

The transfer contains observed state and signed acknowledgement rows, not
service credentials or database files. It does not authorize a new ack.
"""
import argparse
from contextlib import ExitStack
from pathlib import Path
import sqlite3
import subprocess
import sys

import canary_audit as audit
import collect_fleet_observations as fleet
import fleet_incident_ack as ack
import record_fleet_incidents as history

MAX_BUNDLE = 16 * 1024 * 1024
require = audit.require


def selection(args, stack):
    raw, _ = stack.enter_context(audit.pinned_regular(
        args.config, fleet.MAX_CONFIG, args.config_sha256))
    rows = fleet.config(raw)
    raw, _ = stack.enter_context(audit.pinned_regular(
        args.registry, ack.MAX_REGISTRY, args.registry_sha256))
    selected, operators = ack.registry(raw)
    require(selected["fleet_config_sha256"] == args.config_sha256,
            "registry fleet selection differs")
    for pin in (args.config_sha256, args.registry_sha256,
                args.head_sha256, args.ack_head_sha256):
        audit.sha(pin)
    return rows, selected, operators


def envelope(args):
    return {
        "schema_version": 1, "kind": "portable_fleet_incident_acknowledgements",
        "fleet_config_sha256": args.config_sha256,
        "registry_sha256": args.registry_sha256,
        "history_head_sha256": args.head_sha256,
        "ack_head_sha256": args.ack_head_sha256,
    }


def checked_body(raw):
    require(type(raw) is bytes and len(raw) <= history.MAX_ROW, "invalid row bytes")
    value = audit.parse(raw, history.MAX_ROW)
    require(raw == audit.canonical(value), "noncanonical row")
    return value


def collect_rows(connection, table, budget):
    """Bound memory before retaining each row; never truncate a journal."""
    is_history = table == "sweeps"
    require(is_history or table == "acknowledgements", "invalid table")
    limit = history.MAX_SWEEPS if is_history else ack.MAX_ACKS
    fields = "seq,body,digest" if is_history else "seq,occurrence_id,body,digest"
    require(connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0] <= limit,
            "journal capacity exceeded")
    result = []
    for row in connection.execute(f"SELECT {fields} FROM {table} ORDER BY seq"):
        seq, raw, digest = row[0], row[-2], row[-1]
        require(type(seq) is int and seq == len(result) + 1 and seq <= limit,
                "invalid journal sequence")
        # Count before decoding. The complete canonical envelope size is
        # checked again before it can be returned or written.
        budget -= len(raw) if type(raw) is bytes else MAX_BUNDLE
        require(budget >= 0, "portable bundle capacity exceeded")
        item = {"sequence": seq, "body": checked_body(raw), "sha256": audit.sha(digest)}
        if not is_history:
            item["occurrence_id"] = audit.sha(row[1])
        result.append(item)
    return result, budget


def history_rows(items):
    require(type(items) is list and 1 <= len(items) <= history.MAX_SWEEPS,
            "invalid portable history length")
    for item in items:
        ack.exact(item, ("sequence", "body", "sha256"))
        require(type(item["sequence"]) is int, "invalid history sequence")
        raw = audit.canonical(item["body"])
        require(len(raw) <= history.MAX_ROW, "history row exceeds bound")
        yield item["sequence"], raw, audit.sha(item["sha256"])


def ack_rows(items):
    require(type(items) is list and len(items) <= ack.MAX_ACKS,
            "invalid portable acknowledgement length")
    for item in items:
        ack.exact(item, ("sequence", "occurrence_id", "body", "sha256"))
        require(type(item["sequence"]) is int, "invalid acknowledgement sequence")
        raw = audit.canonical(item["body"])
        require(len(raw) <= history.MAX_ROW, "acknowledgement row exceeds bound")
        yield item["sequence"], audit.sha(item["occurrence_id"]), raw, audit.sha(item["sha256"])


def verify_value(value, args, rows, selected, operators):
    expected = envelope(args)
    ack.exact(value, (*expected, "sweeps", "acknowledgements"))
    require(audit.canonical({key: value[key] for key in expected}) == audit.canonical(expected),
            "portable envelope selection differs")
    count, previous, head, sweeps = history.replay_rows(
        history_rows(value["sweeps"]), rows, args.config_sha256, retain=True)
    require(count > 0 and head == args.head_sha256, "selected history head differs")
    active, incidents, heads = ack.occurrences(sweeps, args.config_sha256)
    n, ack_head, _, acknowledged = ack.replay_rows(
        ack_rows(value["acknowledgements"]), selected, operators,
        args.registry_sha256, incidents, heads)
    require(ack_head == args.ack_head_sha256, "selected acknowledgement head differs")
    return {
        "schema_version": 1, "kind": "verified_portable_fleet_acknowledgements",
        "fleet_config_sha256": args.config_sha256,
        "registry_sha256": args.registry_sha256,
        "history_head_sha256": head, "ack_head_sha256": ack_head,
        "sweep_count": count, "acknowledgement_count": n,
        "selected_observation_completed_ns": previous["completed_ns"],
        "active": [
            row | {"acknowledged": row["occurrence_id"] in acknowledged,
                   "acknowledged_by": acknowledged[row["occurrence_id"]]["statement"]["actor"]
                   if row["occurrence_id"] in acknowledged else None}
            for _, row in sorted(active.items())
        ],
        "selected_history_verified": True, "all_acknowledgement_signatures_verified": True,
        "latest_observation_attested": False, "continuous_coverage": False,
        "external_custody_attested": False, "recovery_attested": False,
        "trading_authorized": False, "delivery_suppressed": False,
        "acknowledgement_authorized": False,
    }


def export(args):
    # Source DBs are opened read-only, in the same order as live
    # acknowledgement. No network fetch, new journal, or DB copy is needed.
    require(Path(args.history).resolve() != Path(args.ack_db).resolve(),
            "distinct journals required")
    with ExitStack() as stack:
        rows, selected, operators = selection(args, stack)
        source = stack.enter_context(history.database(args.history, write=False))
        db = stack.enter_context(history.database(args.ack_db, write=False))
        history.initialize(source, args.config_sha256, False)
        ack.initialize(db, args.config_sha256, args.registry_sha256, False)
        sweeps, budget = collect_rows(source, "sweeps", MAX_BUNDLE)
        acknowledgements, _ = collect_rows(db, "acknowledgements", budget)
        value = envelope(args) | {"sweeps": sweeps, "acknowledgements": acknowledgements}
        raw = audit.canonical(value)
        require(len(raw) <= MAX_BUNDLE, "portable bundle capacity exceeded")
        # Same verifier on sender and receiver. Both independent heads and
        # every signature must match before a transferable file is emitted.
        verify_value(value, args, rows, selected, operators)
    return raw


def verify(args):
    with ExitStack() as stack:
        rows, selected, operators = selection(args, stack)
        raw, _ = stack.enter_context(audit.pinned_regular(
            args.bundle, MAX_BUNDLE, args.bundle_sha256))
        value = audit.parse(raw, MAX_BUNDLE)
        require(raw == audit.canonical(value), "noncanonical portable envelope")
        result = verify_value(value, args, rows, selected, operators)
        result["bundle_sha256"] = history.sha(raw)
    return result


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("config", "registry"):
        p.add_argument("--" + name, required=True, type=Path)
    for name in ("config-sha256", "registry-sha256", "head-sha256", "ack-head-sha256"):
        p.add_argument("--" + name, required=True)
    sub = p.add_subparsers(dest="action", required=True)
    e = sub.add_parser("export")
    e.add_argument("--history", required=True, type=Path)
    e.add_argument("--ack-db", required=True, type=Path)
    e.add_argument("--output", required=True, type=Path)
    v = sub.add_parser("verify")
    v.add_argument("--bundle", required=True, type=Path)
    v.add_argument("--bundle-sha256", required=True)
    v.add_argument("--output", required=True, type=Path)
    return p


def main():
    try:
        args = parser().parse_args()
        if args.action == "export":
            raw = export(args)
            audit.write_exclusive(args.output, raw)
            sys.stdout.buffer.write(audit.canonical({
                "kind": "portable_fleet_ack_export", "bundle_sha256": history.sha(raw),
                "history_head_sha256": args.head_sha256,
                "ack_head_sha256": args.ack_head_sha256,
                "trading_authorized": False,
            }))
        else:
            audit.write_exclusive(args.output, audit.canonical(verify(args)))
        return 0
    except (ValueError, KeyError, TypeError, OSError, RuntimeError, sqlite3.Error,
            OverflowError, subprocess.SubprocessError, RecursionError):
        print("Portable fleet acknowledgement evidence refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
