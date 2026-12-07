#!/usr/bin/env python3
"""Offline consistency review of independently retained inbox audit evidence.

This tool never connects to NATS, opens a runtime journal, or authorizes
cleanup/resume. A receipt is a recorded observation, not an attestation.
"""
import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import re
import sys

import review_jetstream_drills as common
from production_release_gate import unique_pairs

require = common.require
integer = common.integer
MAX_COUNT = 1024
MAX_SNAPSHOT = 8 * 1024 * 1024
MAX_PAYLOAD = 256 * 1024
MAX_RECEIPT = 256 * 1024
MAX_SEQUENCE = 2**64 - 1
IDENTITY = {"network", "symbol", "stream", "producer", "durable"}
AUDIT_FLAGS = {
    "broker_provenance_verified", "complete_ack_history_verified",
    "distributed_ownership_verified", "durable_ack_survival_verified",
    "resume_authorized", "cleanup_authorized", "journal_mutated",
    "staging_removed", "pull_attempted", "ack_attempted",
}
PROGRESS = {
    "ack_floor_consumer_sequence", "ack_floor_stream_sequence",
    "delivered_consumer_sequence", "delivered_stream_sequence",
    "num_ack_pending", "num_redelivered", "num_pending",
}
OBSERVATION = {
    "policy_sha256", "checkpoint", "committed_high_water", "staging_present", "progress",
}
ROLES = ("snapshot", "local", "ack", "retained")


def exact(value, fields):
    require(type(value) is dict and set(value) == set(fields), "unexpected selected fields")


def digest(value):
    require(common.digest(value), "invalid selected digest")
    return value


def decode(raw, limit):
    require(type(raw) is bytes and 0 < len(raw) <= limit, "selected bytes outside bounds")
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                      parse_constant=common.reject_number, parse_float=common.reject_number)


def compact(value):
    # Rust serde_json's UTF-8 compact encoding for the supported string,
    # integer, bool, null and container values used in this contract.
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False).encode("utf-8")


def selected_bytes(raw, pin, limit):
    digest(pin)
    require(type(raw) is bytes and 0 < len(raw) <= limit, "selected bytes outside bounds")
    require(common.sha(raw) == pin, "independent selected byte digest differs")
    return decode(raw, limit)


def checkpoint(value):
    exact(value, {"count", "sha256"})
    integer(value["count"], 1, MAX_COUNT)
    digest(value["sha256"])
    return value


def identity(value):
    exact(value, IDENTITY)
    network = value["network"]
    require(type(network) is str and network in ("testnet", "mainnet"),
            "invalid selected network")
    prefix = f"binance-{network}-"
    for key in ("stream", "producer", "durable"):
        token = value[key]
        require(type(token) is str and re.fullmatch(r"[A-Za-z0-9_-]{1,64}", token),
                "invalid selected scope token")
        if key != "durable":
            require(token.startswith(prefix) and len(token) > len(prefix),
                    "scope network namespace differs")
    require(type(value["symbol"]) is str and re.fullmatch(r"[A-Z0-9]{1,32}", value["symbol"]),
            "invalid selected symbol")
    return value


def scope_bytes(selected):
    return compact(["apexes-outbox-v1", selected["stream"], selected["producer"],
                    "Binance", selected["symbol"]])


def frame(hasher, data):
    hasher.update(len(data).to_bytes(8, "big"))
    hasher.update(data)


def prefix_digest(snapshot, count):
    integer(count, 1, len(snapshot["payloads"]))
    h = hashlib.sha256()
    frame(h, b"apexes-inbox-prefix-checkpoint-v1")
    h.update(bytes([snapshot["version"]]))
    frame(h, snapshot["scope"].encode())
    frame(h, snapshot["durable"].encode())
    h.update(b"\x01")
    frame(h, snapshot["policy_sha256"].encode())
    h.update(count.to_bytes(2, "big"))
    for payload in snapshot["payloads"][:count]:
        frame(h, payload.encode())
    return h.hexdigest()


def snapshot_hashes(raw, pin, selected, policy, prior):
    value = selected_bytes(raw, pin, MAX_SNAPSHOT)
    exact(value, {"version", "scope", "durable", "policy_sha256", "payloads"})
    integer(value["version"], 2, 2)
    require(value["scope"] == scope_bytes(selected).decode()
            and value["durable"] == selected["durable"]
            and value["policy_sha256"] == policy, "snapshot selection differs")
    require(type(value["payloads"]) is list
            and prior["count"] <= len(value["payloads"]) <= MAX_COUNT, "snapshot count differs")
    # The version-2 snapshot is emitted by a typed Rust struct in this
    # exact field order. Reconstruct it rather than silently normalizing.
    ordered = {key: value[key] for key in
               ("version", "scope", "durable", "policy_sha256", "payloads")}
    require(compact(ordered) == raw, "noncanonical snapshot encoding")
    hashes = []
    for sequence, payload in enumerate(value["payloads"], 1):
        require(type(payload) is str, "expected exact payload text")
        data = payload.encode("utf-8")
        envelope = decode(data, MAX_PAYLOAD)
        exact(envelope, {"version", "producer", "sequence", "event"})
        integer(envelope["version"], 1, 1)
        integer(envelope["sequence"], sequence, sequence)
        require(envelope["producer"] == selected["producer"], "payload producer differs")
        event = envelope["event"]
        require(type(event) is dict and len(event) == 1, "invalid market event tag")
        tag, body = next(iter(event.items()))
        require(tag in ("Trade", "Tick", "Depth", "Bar", "MarkPrice")
                and type(body) is dict and body.get("venue") == "Binance"
                and body.get("symbol") == selected["symbol"], "payload event scope differs")
        # This only checks envelope/scope and byte consistency, not all
        # Rust market-event validation or economic correctness.
        require(compact(envelope) == data, "noncompact payload encoding")
        hashes.append(common.sha(data))
    require(prefix_digest(value, prior["count"]) == prior["sha256"],
            "independent checkpoint does not match exact snapshot")
    return hashes


def successful_receipt(raw, pin, status, selected, version, extras):
    integer(status, 0, 0)
    value = selected_bytes(raw, pin, MAX_RECEIPT)
    exact(value, IDENTITY | {"version"} | set(extras))
    require(value["version"] == version, "unexpected receipt version")
    require({key: value[key] for key in IDENTITY} == selected, "receipt identity differs")
    # Actual operator stdout is one compact JSON object and a newline.
    require(raw == compact(value) + b"\n", "noncompact receipt or extra output")
    return value


def local_receipt(raw, pin, status, selected, policy, prior, count):
    flags = {"broker_provenance_verified", "broker_ack_state_verified",
             "staging_removed", "journal_mutated", "pull_attempted", "ack_attempted"}
    value = successful_receipt(raw, pin, status, selected,
                               "apexes-inbox-prefix-observation-v1",
                               flags | {"policy_sha256", "checkpoint", "committed_high_water",
                                        "staging_present", "prior_checkpoint_matched",
                                        "local_observation_only"})
    common.exact(value, flags, False)
    common.exact(value, ("local_observation_only", "prior_checkpoint_matched"), True)
    require(value["policy_sha256"] == policy and checkpoint(value["checkpoint"]) == prior,
            "local receipt independent selection differs")
    integer(value["committed_high_water"], count, count)
    require(type(value["staging_present"]) is bool, "invalid staging observation")
    return value["staging_present"]


def progress(value):
    exact(value, PROGRESS)
    for field in PROGRESS:
        integer(value[field], 0, 1 if field == "num_ack_pending" else MAX_SEQUENCE)
    require(value["ack_floor_consumer_sequence"] <= value["delivered_consumer_sequence"]
            and value["ack_floor_stream_sequence"] <= value["delivered_stream_sequence"]
            and (value["ack_floor_consumer_sequence"] == 0) ==
                (value["ack_floor_stream_sequence"] == 0), "contradictory progress")
    return value


def audit_receipt(raw, pin, status, selected, policy, prior, count, stage, kind):
    extra_flags = {"complete_stream_history_verified"} if kind == "retained-prefix" else set()
    value = successful_receipt(raw, pin, status, selected,
                               f"apexes-inbox-{kind}-observation-v1",
                               AUDIT_FLAGS | extra_flags | {"observation", "point_in_time_only"})
    common.exact(value, AUDIT_FLAGS | extra_flags, False)
    common.exact(value, ("point_in_time_only",), True)
    observation = value["observation"]
    fields = ({"rows", "ack_floor_mapped_producer_sequence"} if kind == "retained-prefix"
              else {"retained_producer_sequence", "retained_payload_sha256",
                    "retained_floor_bytes_match", "floor_within_independent_checkpoint"})
    exact(observation, OBSERVATION | fields)
    require(observation["policy_sha256"] == policy
            and checkpoint(observation["checkpoint"]) == prior,
            "audit independent selection differs")
    integer(observation["committed_high_water"], count, count)
    require(observation["staging_present"] is stage, "staging observations differ")
    progress(observation["progress"])
    return observation


def verify_floor(value, hashes, prior):
    floor = value["progress"]["ack_floor_stream_sequence"]
    producer = value["retained_producer_sequence"]
    payload = value["retained_payload_sha256"]
    if floor == 0:
        require(producer is None and payload is None, "zero floor has a payload")
        common.exact(value, ("retained_floor_bytes_match", "floor_within_independent_checkpoint"), False)
    else:
        integer(producer, 1, len(hashes))
        require(digest(payload) == hashes[producer - 1], "floor payload hash differs")
        common.exact(value, ("retained_floor_bytes_match",), True)
        require(value["floor_within_independent_checkpoint"] is (producer <= prior["count"]),
                "floor checkpoint classification differs")
    return producer


def verify_mapping(value, hashes, prior):
    rows = value["rows"]
    require(type(rows) is list and len(rows) == prior["count"], "incomplete selected mapping")
    previous = 0
    floor = value["progress"]["ack_floor_stream_sequence"]
    mapped = None
    for index, row in enumerate(rows, 1):
        exact(row, {"producer_sequence", "stream_sequence", "payload_sha256"})
        integer(row["producer_sequence"], index, index)
        previous = integer(row["stream_sequence"], previous + 1, MAX_SEQUENCE)
        require(digest(row["payload_sha256"]) == hashes[index - 1], "retained payload hash differs")
        if previous == floor:
            mapped = index
    reported = value["ack_floor_mapped_producer_sequence"]
    if mapped is None:
        require(reported is None, "unmapped floor asserted")
    else:
        integer(reported, mapped, mapped)
    return mapped


def review_bytes(raw, pins, statuses, selected, policy, prior):
    exact(raw, ROLES)
    exact(pins, ROLES)
    exact(statuses, {"local", "ack", "retained"})
    identity(selected)
    digest(policy)
    checkpoint(prior)
    hashes = snapshot_hashes(raw["snapshot"], pins["snapshot"], selected, policy, prior)
    stage = local_receipt(raw["local"], pins["local"], statuses["local"], selected,
                          policy, prior, len(hashes))
    floor = audit_receipt(raw["ack"], pins["ack"], statuses["ack"], selected,
                          policy, prior, len(hashes), stage, "ack-floor")
    retained = audit_receipt(raw["retained"], pins["retained"], statuses["retained"], selected,
                             policy, prior, len(hashes), stage, "retained-prefix")
    producer = verify_floor(floor, hashes, prior)
    mapped = verify_mapping(retained, hashes, prior)
    require(floor["progress"] == retained["progress"], "separate broker progress observations differ")
    if producer is not None and producer <= prior["count"]:
        require(mapped == producer, "floor and selected retained mapping differ")
    else:
        require(mapped is None, "unexpected mapped floor")
        if producer is not None:
            require(floor["progress"]["ack_floor_stream_sequence"] >
                    retained["rows"][-1]["stream_sequence"], "suffix floor contradicts retained mapping")
    return {
        "version": "apexes-inbox-audit-offline-review-v1",
        "identity": selected, "policy_sha256": policy, "checkpoint": prior,
        "selected_sha256": pins, "process_exit_status": statuses,
        "committed_high_water": len(hashes), "staging_present": stage,
        "recorded_progress": floor["progress"],
        "retained_rows": retained["rows"], "retained_floor_producer_sequence": producer,
        "floor_within_independent_checkpoint": mapped is not None,
        "selected_bytes_verified": True, "local_checkpoint_recomputed": True,
        "recorded_payload_hashes_match": True, "recorded_progress_agrees": True,
        "full_rust_event_validation_independently_verified": False,
        "process_status_independently_verified": False,
        "broker_provenance_verified": False, "independent_execution_verified": False,
        "atomic_snapshot_verified": False, "complete_stream_history_verified": False,
        "complete_ack_history_verified": False, "durable_ack_survival_verified": False,
        "distributed_ownership_verified": False, "physical_multi_host_qualified": False,
        "cleanup_authorized": False, "resume_authorized": False, "deployment_authorized": False,
    }


def review(selections, statuses, selected, policy, prior):
    exact(selections, ROLES)
    with ExitStack() as stack:
        leaves = {role: common.Leaf(stack, *selections[role],
                                    max_bytes=MAX_SNAPSHOT if role == "snapshot" else MAX_RECEIPT)
                  for role in ROLES}
        require(len({leaf.before[:2] for leaf in leaves.values()}) == len(ROLES),
                "duplicate selected file identity")
        result = review_bytes({role: leaf.bytes() for role, leaf in leaves.items()},
                              {role: leaf.selected for role, leaf in leaves.items()},
                              statuses, selected, policy, prior)
        for leaf in leaves.values():
            leaf.verify()
        for leaf in leaves.values():
            leaf.recheck()
        return result


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    for role in ROLES:
        p.add_argument("--" + role, nargs=2, required=True, metavar=("PATH", "SHA256"))
    for role in ("local", "ack", "retained"):
        p.add_argument("--" + role + "-exit", required=True, type=int)
    for key in sorted(IDENTITY):
        p.add_argument("--" + key, required=True)
    p.add_argument("--policy-sha256", required=True)
    p.add_argument("--checkpoint-count", required=True, type=int)
    p.add_argument("--checkpoint-sha256", required=True)
    args = p.parse_args(argv)
    try:
        result = review({role: getattr(args, role) for role in ROLES},
                        {role: getattr(args, role + "_exit") for role in ("local", "ack", "retained")},
                        {key: getattr(args, key) for key in IDENTITY}, args.policy_sha256,
                        {"count": args.checkpoint_count, "sha256": args.checkpoint_sha256})
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    except (ValueError, OSError, UnicodeError, TypeError, RecursionError):
        # Do not echo retained payloads, local paths or arbitrary input.
        print("inbox audit evidence refused", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
