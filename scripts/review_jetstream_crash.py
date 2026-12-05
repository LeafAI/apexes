#!/usr/bin/env python3
"""Strict review of one explicitly selected synthetic process-crash receipt."""
import argparse
import hashlib
import json
from pathlib import Path
import sys

from depth_evidence_pinning import pinned_directory
from production_release_gate import unique_pairs, refuse_noninteger
import qualify_jetstream_crash as drill

require = drill.require
MAX_BYTES = 32 * 1024
MAX_NS = 65_000_000_000
CLAIMS = ("immediate_crash_qualified", "power_loss_qualified", "multi_host_qualified",
          "production_qualified", "deployment_authorized")


def exact(value, fields):
    require(type(value) is dict and set(value) == set(fields), "unexpected fields")


def integer(value, minimum, maximum):
    require(type(value) is int and minimum <= value <= maximum, "integer outside bounds")


def boolean(value, expected):
    require(value is expected, "unexpected boolean")


def records(value, expected):
    require(type(value) is list and len(value) == len(expected), "unexpected record count")
    return zip(value, expected)


def publications(value, sequences, duplicate):
    for row, sequence in records(value, sequences):
        exact(row, ("sequence", "duplicate"))
        integer(row["sequence"], sequence, sequence)
        boolean(row["duplicate"], duplicate)


def message(value, seq, *, redelivery=False):
    exact(value, ("sequence", "subject", "message_id", "payload_sha256", "deliveries"))
    integer(value["sequence"], seq, seq)
    subject, message_id, data = drill.PAYLOADS[seq]
    require(value["subject"] == subject and value["message_id"] == message_id and
            value["payload_sha256"] == hashlib.sha256(data).hexdigest(),
            "retained message identity mismatch")
    integer(value["deliveries"], 2 if redelivery else 1, 128 if redelivery else 1)


def state(value, count, market_floor, audit_floor, market_pending):
    exact(value, ("messages", "first_sequence", "last_sequence", "consumers"))
    integer(value["messages"], count, count)
    integer(value["first_sequence"], 1, 1)
    integer(value["last_sequence"], count, count)
    exact(value["consumers"], drill.DURABLES.values())
    for subject, floor, pending in ((drill.MARKET, market_floor, market_pending),
                                    (drill.AUDIT, audit_floor, 0)):
        consumer = value["consumers"][drill.DURABLES[subject]]
        exact(consumer, ("ack_floor", "ack_pending", "unconsumed"))
        integer(consumer["ack_floor"], floor, floor)
        integer(consumer["ack_pending"], pending, pending)
        integer(consumer["unconsumed"], 0, 0)


def review(value):
    exact(value, ("schema_version", "kind", "server", "client", "crashes",
                  "required_quiescence_ms", "first", "second", "third", *CLAIMS))
    integer(value["schema_version"], 1, 1)
    require(value["kind"] == "synthetic_jetstream_process_crash" and
            value["server"] == drill.SERVER and value["client"] == drill.CLIENT,
            "unexpected receipt role or version")
    for claim in CLAIMS:
        boolean(value[claim], False)
    integer(value["required_quiescence_ms"], drill.QUIESCENCE_MS, drill.QUIESCENCE_MS)
    for row, _ in records(value["crashes"], (1, 2)):
        exact(row, ("signal", "quiescent_ns"))
        require(row["signal"] == "SIGKILL", "not an abrupt process termination")
        integer(row["quiescent_ns"], drill.QUIESCENCE_MS * 1_000_000, MAX_NS)
    a, b, c = (value[key] for key in ("first", "second", "third"))
    exact(a, ("publishes", "acked", "unacked", "state"))
    publications(a["publishes"], (1, 2, 3), False)
    for row, seq in records(a["acked"], (1, 2)):
        message(row, seq)
    message(a["unacked"], 3)
    state(a["state"], 3, 1, 2, 1)
    exact(b, ("recovered", "duplicates", "publishes", "acked", "state", "capacity_refused"))
    state(b["recovered"], 3, 1, 2, 1)
    publications(b["duplicates"], (1, 3), True)
    publications(b["publishes"], (4, 5), False)
    for row, seq in records(b["acked"], (4, 3, 5)):
        message(row, seq, redelivery=seq == 3)
    state(b["state"], 5, 5, 4, 0)
    boolean(b["capacity_refused"], True)
    exact(c, ("recovered", "duplicates", "replayed", "state"))
    state(c["recovered"], 5, 5, 4, 0)
    publications(c["duplicates"], (2, 5), True)
    for row, seq in records(c["replayed"], (1, 2, 3, 4, 5)):
        message(row, seq)
    state(c["state"], 5, 5, 4, 0)
    return {"schema_version": 1, "kind": "offline_jetstream_process_crash_review",
            "selected_receipt_contract_verified": True,
            "crash_count": len(value["crashes"]), "required_quiescence_ms": drill.QUIESCENCE_MS,
            "crashes": value["crashes"], "replayed_sequences": [row["sequence"] for row in c["replayed"]],
            "redelivered_sequence": b["acked"][1]["sequence"],
            "recorded_delivery_count": b["acked"][1]["deliveries"],
            "duplicate_publish_sequences": [row["sequence"] for row in b["duplicates"]+c["duplicates"]],
            "recorded_cursor_boundaries_verified": True, "recorded_capacity_refusal_verified": True,
            "independent_execution_verified": False, **{claim: False for claim in CLAIMS}}


def selected(root, digest):
    require(type(digest) is str and len(digest) == 64 and all(x in "0123456789abcdef" for x in digest),
            "invalid selected digest")
    with pinned_directory(root) as directory:
        data = directory.read("crash.json", MAX_BYTES, digest)
        value = json.loads(data.decode("utf-8"), object_pairs_hook=unique_pairs,
                           parse_float=refuse_noninteger, parse_constant=refuse_noninteger)
        result = review(value)
    return {**result, "receipt_sha256": digest, "selected_receipt_bytes_verified": True}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = selected(args.root, args.sha256)
    except (ValueError, OSError, TypeError, KeyError, RecursionError, OverflowError):
        print("JetStream process-crash review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
