#!/usr/bin/env python3
"""Review a fixed set of separately selected synthetic JetStream receipts.

A suite is evidence coverage, not a common execution or production approval.
"""
import argparse
import json
from pathlib import Path
import sys

from depth_evidence_pinning import pinned_directory, require
from production_release_gate import unique_pairs, refuse_noninteger
import review_jetstream_drills as drills
import review_jetstream_crash as crash
import review_jetstream_cluster_outage as outage

MANIFEST = "suite.json"
MAX_MANIFEST = 4096
ROLES = ("partition", "python_tls", "rust_tls", "crash", "outage")
REQUIRED = ("partition", "python_tls", "crash", "outage")
FILES = {role: role + ".json" for role in ROLES}
LIMITS = {**dict.fromkeys(ROLES[:3], drills.MAX_RECEIPT),
          "crash": crash.MAX_BYTES, "outage": outage.MAX_BYTES}
CLAIMS = (
    "independent_execution_verified",
    "common_execution_verified",
    "continuous_cluster_history_verified",
    "physical_multi_host_qualified",
    "power_loss_qualified",
    "immediate_crash_qualified",
    "production_transport_qualified",
    "deployment_authorized",
)


def decode(raw):
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                      parse_float=refuse_noninteger, parse_constant=refuse_noninteger)


def parse_manifest(raw):
    value = decode(raw)
    crash.exact(value, ("schema_version", "kind", "sha256"))
    crash.integer(value["schema_version"], 1, 1)
    require(value["kind"] == "selected_synthetic_jetstream_recovery_suite",
            "unexpected suite kind")
    selected = value["sha256"]
    require(type(selected) is dict and set(selected) in
            (set(REQUIRED), set(ROLES)), "unexpected selected roles")
    require(all(drills.digest(d) for d in selected.values()), "invalid receipt digest")
    require(len(set(selected.values())) == len(selected), "reused receipt digest")
    return {role: selected[role] for role in ROLES if role in selected}


def parse_receipt(role, raw, expected):
    require(role in ROLES, "unknown receipt role")
    require(drills.digest(expected) and drills.sha(raw) == expected,
            "selected receipt digest mismatch")
    require(0 < len(raw) <= LIMITS[role], "receipt size outside bounds")
    if role in drills.CLIENTS:
        return drills.parse(raw, expected, role)
    if role == "crash":
        return crash.review(decode(raw))
    return outage.review(decode(raw))


def observation(role, result):
    """Keep only bounded, role-specific observations, never raw broker identities."""
    row = {"replayed_sequences": result["replayed_sequences"]}
    if role == "partition":
        row.update(isolated_leader=result["isolated_leader"],
                   dropped_packets=result["dropped_packets"],
                   post_heal_replay_retries=result["post_heal_replay_retries"])
    elif role in ("python_tls", "rust_tls"):
        row.update(isolated_leader=result["isolated_leader"],
                   heal_convergence_ms=result["heal_convergence_ms"],
                   heal_convergence_budget_ms=result["heal_convergence_budget_ms"],
                   route_drops=result["route_drops"], client_drops=result["client_drops"])
    elif role == "crash":
        row.update(crash_count=result["crash_count"],
                   required_quiescence_ms=result["required_quiescence_ms"],
                   recorded_quiescent_ns=[r["quiescent_ns"] for r in result["crashes"]],
                   duplicate_publish_sequences=result["duplicate_publish_sequences"],
                   redelivered_sequence=result["redelivered_sequence"],
                   recorded_delivery_count=result["recorded_delivery_count"])
    else:
        row.update(terminated_nodes=result["terminated_nodes"],
                   required_quiescence_ms=result["required_quiescence_ms"],
                   recorded_quiescent_ns=result["quiescent_ns"],
                   signal_dispatch_ns=result["signal_dispatch_ns"],
                   duplicate_publish_sequences=result["duplicate_publish_sequences"],
                   redelivered_sequence=result["redelivered_sequence"],
                   recorded_delivery_count=result["recorded_delivery_count"])
        row.update(receipt_schema_version=result["receipt_schema_version"],
                   recorded_post_replay_boundary_verified=result["recorded_post_replay_boundary_verified"],
                   post_replay=result["post_replay"],
                   recorded_replay_admission_verified=result["recorded_replay_admission_verified"],
                   replay_admission=result["replay_admission"])
    return row


def coverage(observed):
    partition = observed["partition"]
    tls = [role for role in ("python_tls", "rust_tls") if role in observed]
    leader_counts = dict.fromkeys(drills.NODES, 0)
    tls_counts = dict.fromkeys(drills.NODES, 0)
    for role in ("partition", *tls):
        leader_counts[observed[role]["isolated_leader"]] += 1
    for role in tls:
        tls_counts[observed[role]["isolated_leader"]] += 1
    require(sum(leader_counts.values()) == 1 + len(tls)
            and sum(tls_counts.values()) == len(tls), "leader accounting mismatch")
    margins = {role: observed[role]["heal_convergence_budget_ms"]
               - observed[role]["heal_convergence_ms"] for role in tls}
    require(all(margin >= 0 for margin in margins.values()), "negative budget margin")
    return {
        "recorded_partition_isolation": partition["isolated_leader"],
        "named_isolation_counts": leader_counts,
        "named_tls_isolation_counts": tls_counts,
        "unobserved_named_isolation_targets": [n for n in drills.NODES if not leader_counts[n]],
        "unobserved_named_tls_targets": [n for n in drills.NODES if not tls_counts[n]],
        "tls_client_roles_selected": tls,
        "tls_budget_margin_ms_by_role": margins,
        "rust_tls_selected": "rust_tls" in observed,
        "recorded_process_restart": True,
        "recorded_complete_cluster_restart": True,
        "recorded_complete_outage_post_replay_boundary":
            observed["outage"]["recorded_post_replay_boundary_verified"],
        "recorded_complete_outage_replay_admission":
            observed["outage"]["recorded_replay_admission_verified"],
        "recorded_backpressure_refusal": True,
        "recorded_duplicate_suppression": True,
        "recorded_unacked_redelivery": True,
        "recorded_cross_account_denial_after_tls_reconnect": True,
        "replay_lengths_by_role": {role: len(row["replayed_sequences"])
                                   for role, row in observed.items()},
        "sequence_numbers_are_shared_across_roles": False,
        "named_nodes_are_shared_physical_hosts": False,
    }


def pin_selection(directory, expected):
    """Pin every selected synthetic receipt before parsing any of them."""
    require(drills.digest(expected), "invalid suite digest")
    selection = parse_manifest(directory.read(MANIFEST, MAX_MANIFEST, expected))
    require(expected not in selection.values(), "suite digest reused as receipt")
    leaves = {role: directory.pin(FILES[role]) for role in selection}
    identities = [leaf.before[:2] for leaf in leaves.values()]
    require(len(set(identities)) == len(identities), "duplicate selected file identity")
    return selection, leaves


def review_selection(expected, selection, leaves):
    observed = {}
    for role, digest in selection.items():
        raw = leaves[role].read(LIMITS[role], digest)
        observed[role] = observation(role, parse_receipt(role, raw, digest))
    return {
        "schema_version": 1,
        "kind": "offline_selected_synthetic_jetstream_recovery_suite_review",
        "suite_sha256": expected,
        "selected_receipt_count": len(selection),
        "selected_sha256": selection,
        "recorded_observations": observed,
        "recorded_coverage": coverage(observed),
        "selected_receipt_bytes_verified": True,
        "all_selected_contracts_verified": True,
        **dict.fromkeys(CLAIMS, False),
    }


def selected(root, expected):
    with pinned_directory(root) as directory:
        selection, leaves = pin_selection(directory, expected)
        result = review_selection(expected, selection, leaves)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = selected(args.root, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, OverflowError):
        print("Selected synthetic JetStream recovery suite review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
