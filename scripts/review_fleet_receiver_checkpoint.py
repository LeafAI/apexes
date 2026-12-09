#!/usr/bin/env python3
"""Export and independently verify signed, append-only receiver checkpoints.

The selected checkpoint proves continuity of the committed claim inventory
relative to pinned heads, not completeness, HTTP acceptance or trading authority.
No receiver database is needed for verification.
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
import retain_fleet_receiver as ledger
import review_fleet_delivery as sender
import review_fleet_receiver as receiver

require = audit.require
KIND = "fleet_receiver_ledger_checkpoint"
DOMAIN = b"APEXES-FLEET-RECEIVER-LEDGER-CHECKPOINT-V1\n"
MAX_CHECKPOINT = 4 * 1024 * 1024
SCOPE_FIELDS = ledger.SCOPE_FIELDS
HEADER = ("schema_version", "kind", *SCOPE_FIELDS, "selected_head_sha256",
          "selected_sequence", "prior_receiver_head_sha256", "prior_claim_count",
          "receiver_ledger_head_sha256", "claims")
ROW_FIELDS = ("ordinal", "sequence", "idempotency_key", "body_sha256", "ledger_sha256")


def count(value):
    require(type(value) is int and 0 <= value <= delivery.MAX_EVENTS,
            "invalid checkpoint claim count")
    return value


def pins(args):
    selected = ledger.scope(args)
    prior = audit.sha(args.prior_receiver_head_sha256)
    high = audit.sha(args.receiver_head_sha256)
    return selected, prior, count(args.prior_claim_count), high


def checkpoint(raw):
    """Reconstruct the original ledger chain in arrival (not sweep) order."""
    value = audit.parse(raw, MAX_CHECKPOINT)
    fleet.fields(value, HEADER)
    require(audit.canonical(value) == raw, "noncanonical checkpoint")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == KIND, "unsupported checkpoint")
    selected = {name: audit.sha(value[name]) for name in SCOPE_FIELDS}
    audit.sha(value["selected_head_sha256"])
    high = value["selected_sequence"]
    require(type(high) is int and 1 <= high <= history.MAX_SWEEPS,
            "invalid selected sweep sequence")
    prior = audit.sha(value["prior_receiver_head_sha256"])
    final = audit.sha(value["receiver_ledger_head_sha256"])
    prior_count = count(value["prior_claim_count"])
    rows = value["claims"]
    require(type(rows) is list and prior_count <= len(rows) <= min(high, delivery.MAX_EVENTS),
            "checkpoint inventory outside bounds")
    head = ledger.genesis(selected)
    if prior_count == 0:
        require(head == prior, "prior checkpoint head differs")
    keys, sequences = set(), set()
    for ordinal, row in enumerate(rows, start=1):
        fleet.fields(row, ROW_FIELDS)
        require(type(row["ordinal"]) is int and row["ordinal"] == ordinal,
                "checkpoint ordinal differs")
        seq = row["sequence"]
        require(type(seq) is int and 1 <= seq <= high and seq not in sequences,
                "invalid or duplicate checkpoint sequence")
        key = audit.sha(row["idempotency_key"])
        require(key not in keys, "duplicate checkpoint event key")
        body_sha = audit.sha(row["body_sha256"])
        head = ledger.digest_row(selected, ordinal, head, seq, key, body_sha)
        require(audit.sha(row["ledger_sha256"]) == head, "checkpoint chain differs")
        if ordinal == prior_count:
            require(head == prior, "prior checkpoint head differs")
        sequences.add(seq)
        keys.add(key)
    require(head == final, "checkpoint final head differs")
    return value


def match_pins(args, value):
    selected, prior, prior_count, final = pins(args)
    require(all(value[key] == selected[key] for key in SCOPE_FIELDS)
            and value["selected_head_sha256"] == audit.sha(args.head_sha256)
            and value["prior_receiver_head_sha256"] == prior
            and value["prior_claim_count"] == prior_count
            and value["receiver_ledger_head_sha256"] == final,
            "checkpoint differs from independent pins")


def inventory(value, heads, baseline, events, args):
    """Require all claims, including the old prefix, to match selected history."""
    expected = sender.header(args, heads, baseline)
    require(all(value[key] == expected[key] for key in (*receiver.PINS, "selected_sequence")),
            "checkpoint selected history differs")
    exact = {seq: (key, raw) for seq, key, raw in events}
    accepted = []
    for row in value["claims"]:
        seq = row["sequence"]
        require(seq in exact, "checkpoint claim outside selected history")
        key, raw = exact[seq]
        require(key == row["idempotency_key"] and history.sha(raw) == row["body_sha256"],
                "checkpoint claim differs from selected event")
        accepted.append({"sequence": seq, "idempotency_key": key,
                         "body_sha256": history.sha(raw)})
    result = {"schema_version": 1, "kind": receiver.KIND,
              **{key: expected[key] for key in (*receiver.PINS, "selected_sequence")},
              "accepted_events": sorted(accepted, key=lambda row: row["sequence"])}
    receiver.inventory(audit.canonical(result))
    return result


def export(args):
    selected, prior, prior_count, final = pins(args)
    require(args.ledger.resolve() != args.history.resolve(),
            "distinct receiver and sender history required")
    with ExitStack() as stack:
        stack.enter_context(audit.pinned_regular(args.config, fleet.MAX_CONFIG, args.config_sha256))
        stack.enter_context(audit.pinned_regular(args.delivery_config, delivery.MAX_CONFIG,
                                                 args.delivery_config_sha256))
        heads, baseline, events = sender.selected(args)
        expected = sender.header(args, heads, baseline)
        require(all(expected[key] == selected[key] for key in SCOPE_FIELDS),
                "checkpoint selected scope differs")
        exact = {seq: (key, raw) for seq, key, raw in events}
        with history.database(args.ledger, write=False) as db:
            head, retained = ledger.replay(db, selected, final)
            rows = []
            for ordinal, seq, key, raw, digest in db.execute(
                "SELECT ordinal,sequence,event_key,body,digest FROM receiver_claims ORDER BY ordinal"
            ):
                require(exact.get(seq) == (key, raw), "retained receiver event differs from selection")
                rows.append({"ordinal": ordinal, "sequence": seq, "idempotency_key": key,
                             "body_sha256": history.sha(raw), "ledger_sha256": digest})
            require(len(rows) == len(retained), "receiver claim count differs")
        value = {"schema_version": 1, "kind": KIND, **selected,
                 "selected_head_sha256": heads[-1], "selected_sequence": len(heads)-1,
                 "prior_receiver_head_sha256": prior, "prior_claim_count": prior_count,
                 "receiver_ledger_head_sha256": head, "claims": rows}
        raw = audit.canonical(value)
        checkpoint(raw)
        match_pins(args, value)
        inv = inventory(value, heads, baseline, events, args)
    audit.write_exclusive(args.output, raw)
    return ledger.result(selected, head, len(rows), checkpoint_sha256=history.sha(raw),
                         prior_receiver_head_sha256=prior, prior_claim_count=prior_count,
                         new_claim_count=len(rows)-prior_count, selected_history_verified=True,
                         selected_receiver_head_verified=True, prior_prefix_verified=True,
                         receiver_inventory_sha256=history.sha(audit.canonical(inv)))


def signing_message(raw):
    checkpoint(raw)
    return DOMAIN + raw


def prepare(args):
    with audit.pinned_regular(args.checkpoint, MAX_CHECKPOINT, args.checkpoint_sha256) as (raw, _):
        value = checkpoint(raw)
        match_pins(args, value)
        message = signing_message(raw)
    audit.write_exclusive(args.output, message)
    return {
        "schema_version": 1, "kind": "fleet_receiver_checkpoint_signing_input",
        "checkpoint_sha256": history.sha(raw), "message_sha256": history.sha(message),
        "prior_prefix_verified": True, "selected_history_verified": False,
        "receiver_signature_verified": False, "trading_authorization": False,
    }


def verify(args):
    pins(args)
    audit.sha(args.checkpoint_sha256)
    audit.sha(args.receiver_key_sha256)
    audit.sha(args.sender_inventory_sha256)
    with ExitStack() as stack:
        def read(path, limit, pin=None):
            return stack.enter_context(audit.pinned_regular(path, limit, pin))[0]

        read(args.config, fleet.MAX_CONFIG, args.config_sha256)
        read(args.delivery_config, delivery.MAX_CONFIG, args.delivery_config_sha256)
        raw = read(args.checkpoint, MAX_CHECKPOINT, args.checkpoint_sha256)
        value = checkpoint(raw)
        match_pins(args, value)
        public = read(args.public_key, audit.MAX_PUBLIC_KEY)
        signature = read(args.signature, audit.SIGNATURE_BYTES)
        signed = audit.verify_signature(signing_message(raw), public, signature, args.receiver_key_sha256)
        sender_raw = read(args.sender_inventory, sender.MAX_RECEIPT, args.sender_inventory_sha256)
        sender_value = audit.parse(sender_raw, sender.MAX_RECEIPT)
        require(audit.canonical(sender_value) == sender_raw, "noncanonical sender inventory")
        heads, baseline, events = sender.selected(args)
        inv = inventory(value, heads, baseline, events, args)
        report = receiver.reconcile(args, inv, sender_value, heads, baseline, events)
        report |= {
            "kind": "reviewed_fleet_receiver_checkpoint",
            "checkpoint_sha256": history.sha(raw),
            "sender_inventory_sha256": history.sha(sender_raw),
            "receiver_inventory_sha256": history.sha(audit.canonical(inv)),
            "receiver_key_sha256": signed["reviewer_key_sha256"],
            "receiver_signature_sha256": signed["reviewer_signature_sha256"],
            "receiver_signature_verified": True,
            "prior_receiver_head_sha256": value["prior_receiver_head_sha256"],
            "prior_claim_count": value["prior_claim_count"],
            "receiver_ledger_head_sha256": value["receiver_ledger_head_sha256"],
            "new_claim_count": len(value["claims"])-value["prior_claim_count"],
            "prior_prefix_verified": True,
            "selected_receiver_head_verified": True,
            "receiver_ledger_database_inspected": False,
            "receiver_ledger_completeness_attested": False,
            "http_sender_authenticated": False,
        }
        require(len(audit.canonical(report)) <= 2 * receiver.MAX_INVENTORY,
                "checkpoint review exceeds output bound")
    audit.write_exclusive(args.output, audit.canonical(report))
    return report


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    sub = p.add_subparsers(dest="action", required=True)
    for action in ("export", "prepare", "verify"):
        c = sub.add_parser(action, allow_abbrev=False)
        for name in ("config-sha256", "delivery-config-sha256", "baseline-head-sha256",
                     "head-sha256", "prior-receiver-head-sha256", "receiver-head-sha256"):
            c.add_argument("--" + name, required=True)
        c.add_argument("--prior-claim-count", required=True, type=int)
        c.add_argument("--output", required=True, type=Path)
        if action in ("export", "verify"):
            for name in ("config", "delivery-config", "history"):
                c.add_argument("--" + name, required=True, type=Path)
        if action == "export":
            c.add_argument("--ledger", required=True, type=Path)
        else:
            c.add_argument("--checkpoint", required=True, type=Path)
            c.add_argument("--checkpoint-sha256", required=True)
        if action == "verify":
            for name in ("sender-inventory", "public-key", "signature"):
                c.add_argument("--" + name, required=True, type=Path)
            for name in ("sender-inventory-sha256", "receiver-key-sha256"):
                c.add_argument("--" + name, required=True)
    return p


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        report = {"export": export, "prepare": prepare, "verify": verify}[args.action](args)
        sys.stdout.buffer.write(audit.canonical(report))
        return 2 if report.get("sender_receiver_disagreement_count", 0) else 0
    except (ValueError, KeyError, TypeError, OSError, sqlite3.Error, OverflowError,
            RecursionError, subprocess.SubprocessError, relay.Refused):
        print("Fleet receiver checkpoint operation refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
