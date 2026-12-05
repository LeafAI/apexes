#!/usr/bin/env python3
"""Offline review of four selected JetStream baseline drill receipts.

The retained examples bind the scope and ACL receipts to exact checked
bytes. These summary receipts cannot independently attest broker behavior,
physical multi-host recovery or a production deployment.
"""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import sys

import jetstream_example_contract as examples
from jetstream_acl_matrix import denial_matrix
import review_jetstream_drills as common
from production_release_gate import unique_pairs

require = common.require
ROLES = ("baseline", "replicas", "scopes", "acl")
VERSION = {"server": common.SERVER, "client": common.CLIENTS["partition"]}
FLAGS = {
    "baseline": ("publish_dedup_and_capacity_refusal", "versioned_market_fixture_and_headers",
                 "topic_isolation_backpressure_redelivery", "restart_retained_ack_and_replay"),
    "replicas": ("surviving_quorum_publish_dedup_redelivery",
                 "three_stream_and_consumer_replicas_current"),
    "scopes": ("capacity_isolation", "expected_stream_refusal", "deduplication",
               "independent_ack_floors_after_restart", "synthetic_events_only",
               "effective_config_verified_after_restart"),
    "acl": ("exact_delivery_and_confirmed_ack", "effective_config_preserved",
            "cross_account_admin_isolation"),
}
EXTRA = {
    "baseline": {"replayed_sequences"},
    "replicas": {"replayed_sequences", "failed_stream_leader", "elected_stream_leader"},
    "scopes": {"network_scoped_streams", "example_sha256"},
    "acl": {"accounts", "runtime_roles", "confirmed_denials", "example_sha256"},
}
EXAMPLE_NAMES = tuple(f"{network}-{kind}.json" for network in examples.NETWORKS
                      for kind in examples.KINDS) + ("accounts.conf",)


def exact(value, fields):
    require(type(value) is dict and set(value) == set(fields), "unexpected selected fields")


def example_digests(value):
    exact(value, EXAMPLE_NAMES)
    require(all(common.digest(item) for item in value.values()), "invalid example digest")
    return value


def parse(raw, selected, role):
    require(role in ROLES, "unknown baseline role")
    require(type(raw) is bytes and 0 < len(raw) <= common.MAX_RECEIPT,
            "receipt size outside bounds")
    require(common.digest(selected) and common.sha(raw) == selected, "receipt digest mismatch")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                       parse_float=common.reject_number, parse_constant=common.reject_number)
    exact(value, set(VERSION) | set(FLAGS[role]) | EXTRA[role])
    require(all(value[key] == version for key, version in VERSION.items()),
            "unexpected pinned component version")
    common.exact(value, FLAGS[role], True)
    if role in ("baseline", "replicas"):
        sequence = value["replayed_sequences"]
        require(type(sequence) is list and len(sequence) == 3 and
                all(type(item) is int and item == i for i, item in enumerate(sequence, 1)),
                "unexpected replay sequence")
    if role == "replicas":
        failed, elected = value["failed_stream_leader"], value["elected_stream_leader"]
        require(type(failed) is str and type(elected) is str and
                failed in common.NODES and elected in common.NODES and failed != elected,
                "invalid leader transition")
    if role == "scopes":
        common.integer(value["network_scoped_streams"], 2, 2)
    if role == "acl":
        common.integer(value["accounts"], 2, 2)
        common.integer(value["runtime_roles"], 4, 4)
        common.integer(value["confirmed_denials"], 1, common.MAX_COUNT)
    if role in ("scopes", "acl"):
        example_digests(value["example_sha256"])
    return {"receipt_sha256": selected, **value}


def unique_leaves(leaves):
    require(len({leaf.before[:2] for leaf in leaves}) == len(leaves),
            "duplicate selected file identity")


def review_examples(stack, root, selected):
    """Retain all nine fixed example descriptors across parsing and rehash."""
    example_digests(selected)
    leaves = {}
    for name in EXAMPLE_NAMES:
        limit = examples.MAX_ACCOUNTS if name == "accounts.conf" else examples.MAX_JSON
        leaves[name] = common.Leaf(stack, Path(root)/name, selected[name], max_bytes=limit)
    unique_leaves(list(leaves.values()))
    raw = {name: leaf.bytes() for name, leaf in leaves.items()}
    require(all(common.sha(value) == selected[name] for name, value in raw.items()),
            "example bytes differ from selected receipt")
    scopes = {}
    for network in examples.NETWORKS:
        values = {kind: examples.parse(raw[f"{network}-{kind}.json"]) for kind in examples.KINDS}
        scopes[network] = examples.validate_scope(network, values)
    account_bytes = raw["accounts.conf"]
    account_bytes.decode("utf-8")
    require(b"\x00" not in account_bytes, "invalid account include")
    return leaves, scopes


def denial_count(scopes):
    exact(scopes, examples.NETWORKS)
    return sum(len(denial_matrix(network, scopes[network], scopes[foreign]))
               for network, foreign in (("testnet", "mainnet"), ("mainnet", "testnet")))


def review(selections, example_root):
    exact(selections, ROLES)
    require(all(type(pair) in (tuple, list) and len(pair) == 2 for pair in selections.values()),
            "invalid receipt selection")
    require(all(common.digest(pair[1]) for pair in selections.values()), "invalid selected digest")
    require(len({pair[1] for pair in selections.values()}) == len(ROLES),
            "duplicate selected receipt digest")
    with ExitStack() as stack:
        receipts = {role: common.Leaf(stack, *selections[role]) for role in ROLES}
        unique_leaves(list(receipts.values()))
        drills = {role: parse(leaf.bytes(), leaf.selected, role) for role, leaf in receipts.items()}
        selected = drills["scopes"]["example_sha256"]
        require(selected == drills["acl"]["example_sha256"], "scope and ACL examples differ")
        leaves, scopes = review_examples(stack, example_root, selected)
        all_leaves = list(receipts.values()) + list(leaves.values())
        unique_leaves(all_leaves)
        expected = denial_count(scopes)
        require(drills["acl"]["confirmed_denials"] == expected, "incomplete ACL denial count")
        result = {
            "schema_version": 1, "kind": "offline_jetstream_baseline_receipt_review",
            "drills": drills, "drill_count": len(drills),
            "example_sha256": selected, "example_file_count": len(leaves),
            "expected_acl_denials": expected,
            "selected_receipt_bytes_verified": True,
            "recorded_drill_contracts_verified": True,
            "selected_example_bytes_verified": True,
            "example_scope_contract_verified": True,
            "acl_denial_count_verified": True,
            "individual_acl_denial_events_verified": False,
            "account_configuration_semantics_verified": False,
            "independent_execution_verified": False,
            "physical_multi_host_qualified": False,
            "production_transport_qualified": False,
            "deployment_authorized": False,
        }
        for leaf in all_leaves:
            leaf.verify()
        for leaf in all_leaves:
            leaf.recheck()
        return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--example-root", type=Path, required=True)
    for role in ROLES:
        parser.add_argument("--" + role, nargs=2, metavar=("FILE", "SHA256"), required=True)
    args = parser.parse_args(argv)
    try:
        result = review({role: getattr(args, role) for role in ROLES}, args.example_root)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, OverflowError):
        print("JetStream baseline receipt review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
