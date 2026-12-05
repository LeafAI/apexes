#!/usr/bin/env python3
"""Reconcile separately selected baseline, examples and recovery evidence (8.3).

This is an offline contract review, not an execution or deployment attestation.
"""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import sys

from depth_evidence_pinning import pinned_directory, require
import review_jetstream_baseline as baseline
import review_jetstream_qualification_index as index
import review_jetstream_recovery_suite as suite

MANIFEST = "closure.json"
MAX_MANIFEST = 8192
EXAMPLE_GROUPS = ("testnet", "mainnet")
CLAIMS = tuple(sorted(set(index.CLAIMS) | {
    "baseline_and_recovery_common_execution_verified",
    "baseline_and_recovery_same_configuration_verified",
    "individual_acl_denial_events_verified",
    "account_configuration_semantics_verified",
    "cross_source_replay_continuity_verified",
}))


def parse_manifest(raw):
    require(type(raw) is bytes and 0 < len(raw) <= MAX_MANIFEST,
            "closure size outside bounds")
    value = suite.decode(raw)
    baseline.exact(value, ("schema_version", "kind", "qualification_sha256",
                           "baseline_sha256", "example_sha256"))
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == "selected_jetstream_baseline_closure",
            "invalid closure header")
    index.campaign.digest(value["qualification_sha256"])
    baseline.exact(value["baseline_sha256"], baseline.ROLES)
    baseline.example_digests(value["example_sha256"])
    for digest in value["baseline_sha256"].values():
        index.campaign.digest(digest)
    digests = selected_digests(value)
    require(len(digests) == len(set(digests)), "repeated closure digest")
    return value


def selected_digests(value):
    return [value["qualification_sha256"], *value["baseline_sha256"].values(),
            *value["example_sha256"].values()]


def pin_baseline(directory):
    return {role: directory.pin(role + ".json") for role in baseline.ROLES}


def pin_examples(directory):
    leaves = {}
    for network in EXAMPLE_GROUPS:
        child = directory.child(network)
        for kind in baseline.examples.KINDS:
            name = f"{network}-{kind}.json"
            leaves[name] = child.pin(name)
    leaves["accounts.conf"] = directory.pin("accounts.conf")
    return leaves


def review_baseline(value, receipts, examples):
    drills = {}
    for role in baseline.ROLES:
        digest = value["baseline_sha256"][role]
        raw = receipts[role].read(baseline.common.MAX_RECEIPT, digest)
        drills[role] = baseline.parse(raw, digest, role)
    selected = value["example_sha256"]
    require(drills["scopes"]["example_sha256"] == selected
            and drills["acl"]["example_sha256"] == selected,
            "baseline example selection mismatch")
    raw = {}
    for name, leaf in examples.items():
        limit = (baseline.examples.MAX_ACCOUNTS if name == "accounts.conf"
                 else baseline.examples.MAX_JSON)
        raw[name] = leaf.read(limit, selected[name])
    scopes = {}
    for network in EXAMPLE_GROUPS:
        values = {kind: baseline.examples.parse(raw[f"{network}-{kind}.json"])
                  for kind in baseline.examples.KINDS}
        scopes[network] = baseline.examples.validate_scope(network, values)
    account_bytes = raw["accounts.conf"]
    account_bytes.decode("utf-8")
    require(b"\x00" not in account_bytes, "invalid account include")
    denials = baseline.denial_count(scopes)
    require(drills["acl"]["confirmed_denials"] == denials,
            "incomplete ACL denial count")
    return {
        "selected_receipt_count": len(drills),
        "selected_example_count": len(examples),
        "expected_acl_denials": denials,
        "recorded_acl_denials": drills["acl"]["confirmed_denials"],
        "recorded_network_scopes": drills["scopes"]["network_scoped_streams"],
        "recorded_runtime_roles": drills["acl"]["runtime_roles"],
        "recorded_replay_lengths": {role: len(drills[role]["replayed_sequences"])
                                    for role in ("baseline", "replicas")},
        "recorded_replica_leader_transition": {
            "failed": drills["replicas"]["failed_stream_leader"],
            "elected": drills["replicas"]["elected_stream_leader"]},
        "recorded_contract_flags": {role: {flag: drills[role][flag]
                                    for flag in baseline.FLAGS[role]}
                                    for role in baseline.ROLES},
    }


def selected(root, expected):
    index.campaign.digest(expected)
    root = Path(root)
    with ExitStack() as stack:
        outer = stack.enter_context(pinned_directory(root))
        manifest = outer.pin(MANIFEST)
        value = parse_manifest(manifest.read(MAX_MANIFEST, expected))
        require(expected not in selected_digests(value), "closure digest reused")
        # Bind child names to the outer directory before opening independent,
        # bounded roots. Their descriptors remain open for the whole review.
        children = {name: outer.child(name) for name in
                    ("baseline", "examples", "qualification")}
        roots = {name: stack.enter_context(pinned_directory(root / name))
                 for name in children}
        require(all(roots[name].before == child.before
                    for name, child in children.items()), "closure root identity mismatch")
        receipts = pin_baseline(roots["baseline"])
        examples = pin_examples(roots["examples"])
        pinned = index.pin_selection(roots["qualification"], value["qualification_sha256"])
        digests = [expected, *value["baseline_sha256"].values(),
                   *value["example_sha256"].values(), *pinned[-2]]
        leaves = [manifest, *receipts.values(), *examples.values(), *pinned[-1]]
        index.unique_selection(digests, leaves)
        baseline_result = review_baseline(value, receipts, examples)
        recovery = index.review_selection(value["qualification_sha256"], pinned)
        require(len(leaves) == 1 + baseline_result["selected_receipt_count"]
                + baseline_result["selected_example_count"] + recovery["selected_file_count"],
                "closure selected count mismatch")
        # Recheck the entire closure after both reviews, before releasing any
        # descriptors. ExitStack repeats each root's final validation.
        for directory in roots.values():
            directory.recheck()
        outer.recheck()
        result = {
            "schema_version": recovery["schema_version"],
            "kind": "offline_selected_jetstream_baseline_closure_review",
            "closure_sha256": expected,
            "selected_components": value,
            "selected_file_count": len(leaves),
            "all_selected_record_bytes_verified": True,
            "all_selected_contracts_verified": True,
            "selected_example_scope_contract_verified": True,
            "selected_acl_denial_count_verified": True,
            "baseline": baseline_result,
            "recovery": recovery,
            "selection_is_execution_order": False,
            "raw_server_ids_emitted": False,
            "raw_broker_addresses_emitted": False,
            **dict.fromkeys(CLAIMS, False),
        }
        if recovery["schema_version"] == 2:
            result.update(dict.fromkeys(index.outage_coverage.CLAIMS, False))
            result.update(dict.fromkeys(index.outage_campaign.CLAIMS, False))
        return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = selected(args.root, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError,
            RecursionError, OverflowError):
        print("Selected JetStream baseline closure review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
