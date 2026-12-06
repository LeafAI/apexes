#!/usr/bin/env python3
"""Review a digest-selected synthetic same-host JetStream outage receipt."""
import argparse
import json
from pathlib import Path
import sys

from depth_evidence_pinning import pinned_directory
from production_release_gate import unique_pairs, refuse_noninteger
import qualify_jetstream_cluster_outage as drill
from review_jetstream_crash import boolean, exact, integer, publications, records

require = drill.require
MAX_BYTES = 32 * 1024
MAX_NS = drill.DEADLINE * 1_000_000_000


def cluster(value, extra=()):
    exact(value, ("leader", "followers", *extra))
    leader = value["leader"]
    require(type(leader) is str and leader in drill.NODES, "unknown elected leader")
    require(type(value["followers"]) is list and
            value["followers"] == sorted(set(drill.NODES) - {leader}),
            "incomplete or duplicate current followers")


def state(value, count, floor, pending):
    exact(value, ("messages", "first_sequence", "last_sequence", "stream", "consumer"))
    integer(value["messages"], count, count)
    integer(value["first_sequence"], 1, 1)
    integer(value["last_sequence"], count, count)
    cluster(value["stream"])
    consumer = value["consumer"]
    cluster(consumer, ("ack_floor", "ack_pending", "unconsumed"))
    integer(consumer["ack_floor"], floor, floor)
    integer(consumer["ack_pending"], pending, pending)
    integer(consumer["unconsumed"], 0, 0)


def message(value, sequence, *, redelivered=False):
    exact(value, ("sequence", "message_id", "payload_sha256", "deliveries"))
    integer(value["sequence"], sequence, sequence)
    require(value["message_id"] == drill.identity(sequence) and
            value["payload_sha256"] == drill.digest(sequence), "message identity mismatch")
    integer(value["deliveries"], 2 if redelivered else 1, 20 if redelivered else 1)


def review(value):
    exact(value, ("schema_version", "kind", "server", "client", "nodes",
                  "required_quiescence_ms", "quiescent_ns", "outage", "before", "after",
                  *drill.CLAIMS))
    version = value["schema_version"]
    integer(version, 1, 3)
    require(value["kind"] == "synthetic_jetstream_cluster_outage" and
            value["server"] == drill.SERVER and value["client"] == drill.CLIENT,
            "wrong receipt role or version")
    require(type(value["nodes"]) is list and value["nodes"] == list(drill.NODES),
            "wrong cluster membership")
    for claim in drill.CLAIMS:
        boolean(value[claim], False)
    integer(value["required_quiescence_ms"], drill.QUIESCENCE_MS, drill.QUIESCENCE_MS)
    integer(value["quiescent_ns"], drill.QUIESCENCE_MS * 1_000_000, MAX_NS)
    outage = value["outage"]
    exact(outage, ("signal_dispatch_ns", "terminated"))
    integer(outage["signal_dispatch_ns"], 0, MAX_NS)
    for row, node in records(outage["terminated"], drill.NODES):
        exact(row, ("node", "signal"))
        require(row["node"] == node and row["signal"] == "SIGKILL",
                "incomplete or non-abrupt termination")
    before, after = value["before"], value["after"]
    exact(before, ("publications", "acked", "pending", "state"))
    publications(before["publications"], (1, 2, 3), False)
    for row, seq in records(before["acked"], (1, 2)):
        message(row, seq)
    message(before["pending"], 3)
    state(before["state"], 3, 2, 1)
    exact(after, ("recovered", "duplicates", "fresh", "redelivered", "last", "final",
                  "replayed", *(("post_replay",) if version >= 2 else ()),
                  *(("replay_admission",) if version == 3 else ())))
    state(after["recovered"], 3, 2, 1)
    publications(after["duplicates"], (1, 3), True)
    publications([after["fresh"]], (4,), False)
    message(after["redelivered"], 3, redelivered=True)
    message(after["last"], 4)
    state(after["final"], 4, 4, 0)
    for row, seq in records(after["replayed"], (1, 2, 3, 4)):
        message(row, seq)
    post = None
    if version >= 2:
        post = after["post_replay"]
        exact(post, ("durable_consumer_empty_fetch", "replay_consumer_empty_fetch",
                     "replay_consumer", "durable_and_stream"))
        boolean(post["durable_consumer_empty_fetch"], True)
        boolean(post["replay_consumer_empty_fetch"], True)
        replay = post["replay_consumer"]
        cluster(replay, ("ack_floor", "ack_pending", "unconsumed"))
        integer(replay["ack_floor"], 4, 4)
        integer(replay["ack_pending"], 0, 0)
        integer(replay["unconsumed"], 0, 0)
        state(post["durable_and_stream"], 4, 4, 0)
    admission = None
    if version == 3:
        admission = after["replay_admission"]
        exact(admission, ("absence_error_code", "creation_acknowledged", "creation_requests",
                          "creation_timeout_ms", "creation_elapsed_ns", "initial_consumer"))
        integer(admission["absence_error_code"], drill.CONSUMER_NOT_FOUND, drill.CONSUMER_NOT_FOUND)
        boolean(admission["creation_acknowledged"], True)
        integer(admission["creation_requests"], 1, 1)
        integer(admission["creation_timeout_ms"], drill.REPLAY_CREATE_TIMEOUT_MS,
                drill.REPLAY_CREATE_TIMEOUT_MS)
        integer(admission["creation_elapsed_ns"], 0, MAX_NS)
        initial = admission["initial_consumer"]
        cluster(initial, ("ack_floor", "ack_pending", "unconsumed", "ack_floor_consumer_sequence",
                          "delivered_consumer_sequence", "delivered_stream_sequence", "redelivered"))
        integer(initial["unconsumed"], 4, 4)
        for key in ("ack_floor", "ack_pending", "ack_floor_consumer_sequence",
                    "delivered_consumer_sequence", "delivered_stream_sequence", "redelivered"):
            integer(initial[key], 0, 0)
    return {"schema_version": 1, "kind": "offline_jetstream_cluster_outage_review",
            "receipt_schema_version": version,
            "recorded_post_replay_boundary_verified": post is not None,
            "post_replay": post,
            "recorded_replay_admission_verified": admission is not None,
            "replay_admission": admission,
            "selected_receipt_contract_verified": True, "terminated_nodes": list(drill.NODES),
            "required_quiescence_ms": drill.QUIESCENCE_MS,
            "quiescent_ns": value["quiescent_ns"],
            "signal_dispatch_ns": outage["signal_dispatch_ns"],
            "replayed_sequences": [row["sequence"] for row in after["replayed"]],
            "duplicate_publish_sequences": [row["sequence"] for row in after["duplicates"]],
            "redelivered_sequence": after["redelivered"]["sequence"],
            "recorded_delivery_count": after["redelivered"]["deliveries"],
            "recorded_cluster_and_cursor_boundaries_verified": True,
            "independent_execution_verified": False,
            **{claim: False for claim in drill.CLAIMS}}


def selected(root, digest):
    require(type(digest) is str and len(digest) == 64 and
            all(c in "0123456789abcdef" for c in digest), "invalid selected digest")
    with pinned_directory(root) as directory:
        data = directory.read("outage.json", MAX_BYTES, digest)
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
        print("JetStream cluster outage receipt review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
