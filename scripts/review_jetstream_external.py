#!/usr/bin/env python3
"""Offline review of three digest-selected external JetStream qualification records."""
import argparse
import json
from pathlib import Path
import re
import sys

from depth_evidence_pinning import pinned_directory, require
from jetstream_external_manifest import NODES, validate_identities, validate_manifest, validate_transition
from production_release_gate import unique_pairs, refuse_noninteger

SERVER = "2.15.3"
CLIENT = "2.17.0"
MAX_BYTES = 16 * 1024
RECORDS = ("manifest.json", "qualification-preflight.json", "qualification-evidence.json")
CLAIMS = ("physical_multi_host_qualified", "independent_execution_verified",
          "production_qualified", "power_loss_qualified")


def exact(value, fields):
    require(type(value) is dict and set(value) == set(fields), "unexpected receipt fields")


def boolean(value, expected):
    require(value is expected, "unexpected receipt assertion")


def integer(value, expected):
    require(type(value) is int and value == expected, "unexpected receipt counter")


def header(value, kind, manifest):
    integer(value["schema_version"], 2)
    require(value["kind"] == kind and value["server"] == SERVER and value["client"] == CLIENT,
            "unsupported receipt role or version")
    require(value["run"] == manifest["run"] and value["broker_addresses"] == manifest["nodes"],
            "receipt topology or run differs from selected manifest")
    for claim in CLAIMS:
        boolean(value[claim], False)


def review_preflight(value, manifest):
    exact(value, ("schema_version", "kind", "server", "client", "run", "broker_addresses",
                  "broker_ids", "accounts", *CLAIMS))
    header(value, "external_jetstream_preflight", manifest)
    identities = validate_identities(value["broker_ids"])
    exact(value["accounts"], NODES)
    for node in NODES:
        accounts = value["accounts"][node]
        exact(accounts, ("testnet", "mainnet"))
        for account in accounts.values():
            exact(account, ("server_id", "streams", "consumers", "storage", "memory"))
            require(account["server_id"] == identities[node], "preflight account identity mismatch")
            for field in ("streams", "consumers", "storage", "memory"):
                integer(account[field], 0)
    return identities


def cursor(value, *, count, floor, pending, allowed):
    exact(value, ("messages", "first_sequence", "last_sequence", "stream_leader",
                  "consumer_leader", "ack_floor", "ack_pending", "unconsumed"))
    for field, expected in (("messages", count), ("first_sequence", 1),
                            ("last_sequence", count), ("ack_floor", floor),
                            ("ack_pending", pending), ("unconsumed", 0)):
        integer(value[field], expected)
    for field in ("stream_leader", "consumer_leader"):
        require(type(value[field]) is str and value[field] in allowed, "unexpected elected leader")


def review(manifest, preflight, evidence):
    validate_manifest(manifest)
    before = review_preflight(preflight, manifest)
    exact(evidence, ("schema_version", "kind", "server", "client", "run", "broker_addresses",
                     "broker_ids_before", "broker_ids_after", "restarted_node", "restarted_server_id",
                     "before_outage", "during_outage", "after_restart", "replayed_sequences",
                     "unavailable_before_continue", "unavailable_before_restart", "rust_worker_passed",
                     "healed_replicas_current", "foreign_scope_empty", "foreign_scope_invisible",
                     "operator_host_independence_attestation_required", *CLAIMS))
    header(evidence, "external_jetstream_failover", manifest)
    require(evidence["broker_ids_before"] == before, "preflight identities differ from failover receipt")
    node = evidence["restarted_node"]
    after = validate_transition(before, evidence["broker_ids_after"], node)
    require(evidence["restarted_server_id"] == after[node], "restarted server identity mismatch")
    cursor(evidence["before_outage"], count=2, floor=1, pending=1, allowed=NODES)
    require(evidence["before_outage"]["stream_leader"] == node, "outage did not target recorded leader")
    cursor(evidence["during_outage"], count=2, floor=1, pending=1, allowed=set(NODES)-{node})
    cursor(evidence["after_restart"], count=3, floor=3, pending=0, allowed=NODES)
    seqs = evidence["replayed_sequences"]
    require(type(seqs) is list and len(seqs) == 3, "incomplete retained replay")
    for expected, actual in enumerate(seqs, 1):
        integer(actual, expected)
    for field in ("unavailable_before_continue", "unavailable_before_restart", "rust_worker_passed",
                  "healed_replicas_current", "foreign_scope_empty", "foreign_scope_invisible",
                  "operator_host_independence_attestation_required"):
        boolean(evidence[field], True)
    return {"schema_version": 1, "kind": "offline_external_jetstream_review",
            "selected_record_contract_verified": True, "run": manifest["run"],
            "restarted_node": node, "surviving_nodes": sorted(set(NODES)-{node}),
            "recorded_identity_transition_verified": True, "recorded_cursor_boundaries_verified": True,
            "recorded_replayed_sequences": seqs, "operator_host_independence_attestation_required": True,
            **{claim: False for claim in CLAIMS}}


def decode(raw):
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                      parse_float=refuse_noninteger, parse_constant=refuse_noninteger)


def selected(root, digests):
    exact(digests, RECORDS)
    for digest in digests.values():
        require(type(digest) is str and re.fullmatch(r"[0-9a-f]{64}", digest), "invalid selected digest")
    with pinned_directory(root) as directory:
        records = [decode(directory.read(name, MAX_BYTES, digests[name])) for name in RECORDS]
        result = review(*records)
    return {**result, "selected_record_bytes_verified": True, "selected_sha256": dict(digests)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--preflight-sha256", required=True)
    parser.add_argument("--evidence-sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = selected(args.root, dict(zip(RECORDS, (args.manifest_sha256,
                          args.preflight_sha256, args.evidence_sha256))))
    except (OSError, ValueError, TypeError, KeyError, RecursionError, OverflowError):
        print("external JetStream receipt review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
