#!/usr/bin/env python3
"""Review separately selected synthetic and external JetStream evidence.

No network access, credentials, host attestation, or production approval.
The index is a selection of receipts, not an execution timeline.
"""
import argparse
import json
from pathlib import Path
import sys

from depth_evidence_pinning import pinned_directory, require
import review_jetstream_failover_campaign as campaign
import review_jetstream_recovery_suite as suite
import review_jetstream_outage_campaign as outage_campaign
import jetstream_outage_index_coverage as outage_coverage

MANIFEST = "qualification.json"
MAX_MANIFEST = 4096
SYNTHETIC_DIR = "synthetic"
ROLES = ("synthetic_suite", "external_campaign")
V2_ROLES = (*ROLES, "outage_campaign")
OUTAGE_DIR = "outage-campaign"
CLAIMS = tuple(sorted(set(suite.CLAIMS) | set(campaign.CLAIMS) | {
    "cross_source_execution_verified",
    "cross_source_node_identity_verified",
    "cross_source_replay_continuity_verified",
    "external_tls_qualified",
    "external_complete_cluster_outage_qualified",
    "external_capacity_refusal_qualified",
    "external_immediate_crash_qualified",
    "operator_host_independence_attested",
}))


def parse_manifest(raw):
    require(type(raw) is bytes and 0 < len(raw) <= MAX_MANIFEST,
            "qualification index size outside bounds")
    value = suite.decode(raw)
    campaign.external.exact(value, ("schema_version", "kind", "sha256"))
    version = value["schema_version"]
    require(type(version) is int and version in (1, 2), "unsupported index version")
    roles = ROLES if version == 1 else V2_ROLES
    require(value["kind"] == "selected_jetstream_qualification_index",
            "unexpected qualification index kind")
    selected = value["sha256"]
    campaign.external.exact(selected, roles)
    for item in selected.values():
        campaign.digest(item)
    require(len(set(selected.values())) == len(roles),
            "repeated component digest")
    return {role: selected[role] for role in roles}


def unique_selection(digests, leaves):
    """Prevent any selected record from occupying two evidence roles."""
    require(len(digests) == len(leaves), "selected inventory count mismatch")
    require(len(set(digests)) == len(digests), "reused selected digest")
    identities = [leaf.before[:2] for leaf in leaves]
    require(len(set(identities)) == len(identities),
            "reused selected file identity")


def dense_counts(value, upper):
    campaign.external.exact(value, campaign.NODES)
    require(all(type(n) is int and 0 <= n <= upper for n in value.values()),
            "invalid recorded node count")
    return {node: value[node] for node in campaign.NODES}


def target_rows(synthetic, external):
    """Compare label coverage only; do not equate physical node identities."""
    synth = synthetic["recorded_coverage"]
    ext = external["recorded_failover_coverage"]
    isolation = dense_counts(synth["named_isolation_counts"], 3)
    tls = dense_counts(synth["named_tls_isolation_counts"], 2)
    restart = dense_counts(ext["restarted_node_counts"], external["selected_run_count"])
    consumer = dense_counts(ext["consumer_leader_also_restart_target_counts"],
                            external["selected_run_count"])
    require(sum(restart.values()) == external["selected_run_count"],
            "external restart accounting mismatch")
    require(all(tls[node] <= isolation[node] and consumer[node] <= restart[node]
                for node in campaign.NODES), "inconsistent target accounting")
    return [{
        "named_node": node,
        "synthetic_isolation_count": isolation[node],
        "synthetic_tls_isolation_count": tls[node],
        "external_restart_count": restart[node],
        "external_consumer_leader_restart_count": consumer[node],
        "observed_in_both_source_classes": bool(isolation[node] and restart[node]),
    } for node in campaign.NODES]


def gap_inventory(synthetic, external, rows):
    """Keep missing evidence and unsupported assertions distinct."""
    synth = synthetic["recorded_coverage"]
    ext = external["recorded_failover_coverage"]
    predicates = {
        "synthetic_rust_tls_receipt_missing": not synth["rust_tls_selected"],
        "synthetic_outage_post_replay_boundary_missing":
            not synth["recorded_complete_outage_post_replay_boundary"],
        "synthetic_outage_replay_admission_missing":
            not synth["recorded_complete_outage_replay_admission"],
        "synthetic_named_isolation_targets_missing":
            any(not row["synthetic_isolation_count"] for row in rows),
        "synthetic_named_tls_targets_missing":
            any(not row["synthetic_tls_isolation_count"] for row in rows),
        "external_named_restart_targets_missing":
            any(not row["external_restart_count"] for row in rows),
        "external_consumer_leader_restart_targets_missing":
            any(not row["external_consumer_leader_restart_count"] for row in rows),
        "external_stream_target_survivor_pairs_missing":
            bool(ext["unobserved_target_survivor_pairs"]["stream"]),
        "external_consumer_target_survivor_pairs_missing":
            bool(ext["unobserved_target_survivor_pairs"]["consumer"]),
    }
    return {
        "selected_coverage_gaps": [name for name, missing in predicates.items() if missing],
        "named_targets_without_synthetic_isolation":
            [row["named_node"] for row in rows if not row["synthetic_isolation_count"]],
        "named_targets_without_synthetic_tls_isolation":
            [row["named_node"] for row in rows if not row["synthetic_tls_isolation_count"]],
        "named_targets_without_external_restart":
            [row["named_node"] for row in rows if not row["external_restart_count"]],
        "named_targets_without_external_consumer_leader_restart":
            [row["named_node"] for row in rows
             if not row["external_consumer_leader_restart_count"]],
        "external_unobserved_target_survivor_pairs":
            ext["unobserved_target_survivor_pairs"],
        "outside_selected_contracts": [
            "independently_attested_physical_host_identity",
            "external_authenticated_tls_recovery",
            "external_complete_cluster_outage",
            "external_capacity_refusal",
            "immediate_crash_and_power_loss_durability",
            "continuous_cluster_history",
            "production_deployment_approval",
        ],
    }


def summarize(synthetic, external):
    """Only called on reviewer-produced results, never on supplied summaries."""
    rows = target_rows(synthetic, external)
    synth = synthetic["recorded_coverage"]
    ext = external["recorded_failover_coverage"]
    return {
        "synthetic": {
            "selected_receipt_count": synthetic["selected_receipt_count"],
            "tls_client_roles_selected": synth["tls_client_roles_selected"],
            "recorded_process_restart": synth["recorded_process_restart"],
            "recorded_complete_cluster_restart": synth["recorded_complete_cluster_restart"],
            "recorded_complete_outage_post_replay_boundary":
                synth["recorded_complete_outage_post_replay_boundary"],
            "recorded_complete_outage_replay_admission":
                synth["recorded_complete_outage_replay_admission"],
            "recorded_backpressure_refusal": synth["recorded_backpressure_refusal"],
            "recorded_duplicate_suppression": synth["recorded_duplicate_suppression"],
            "recorded_unacked_redelivery": synth["recorded_unacked_redelivery"],
            "recorded_cross_account_denial_after_tls_reconnect":
                synth["recorded_cross_account_denial_after_tls_reconnect"],
            "replay_lengths_by_role": synth["replay_lengths_by_role"],
        },
        "external": {
            "selected_run_count": external["selected_run_count"],
            "same_recorded_named_address_topology":
                external["same_recorded_named_address_topology"],
            "recorded_leader_change_counts": ext["recorded_leader_change_counts"],
            "target_to_surviving_leader_counts": ext["target_to_surviving_leader_counts"],
            "distinct_recorded_server_ids":
                external["recorded_identity_observations"]["distinct_recorded_server_ids"],
            "replay_lengths_by_selected_run":
                [len(run["recorded_replayed_sequences"]) for run in external["runs"]],
        },
        "named_target_coverage_by_source": rows,
        "named_node_labels_are_cross_source_identity": False,
        "replay_sequences_are_shared_across_sources": False,
        "selection_is_execution_order": False,
        "gap_inventory": gap_inventory(synthetic, external, rows),
    }


def pin_selection(directory, expected):
    campaign.digest(expected)
    index_leaf = directory.pin(MANIFEST)
    selection = parse_manifest(index_leaf.read(MAX_MANIFEST, expected))
    synthetic_dir = directory.child(SYNTHETIC_DIR)
    synthetic_expected = selection["synthetic_suite"]
    external_expected = selection["external_campaign"]
    synth_manifest = synthetic_dir.pin(suite.MANIFEST)
    ext_manifest = directory.pin(campaign.MANIFEST)
    synth_selected, synth_leaves = suite.pin_selection(synthetic_dir, synthetic_expected)
    ext_selected, ext_leaves = campaign.pin_selection(directory, external_expected)
    digests = [expected, synthetic_expected, external_expected,
               *synth_selected.values(),
               *(entry["sha256"][name] for entry in ext_selected
                 for name in campaign.external.RECORDS)]
    leaves = [index_leaf, synth_manifest, ext_manifest, *synth_leaves.values(),
              *(leaf for group in ext_leaves for leaf in group)]
    outage_selected = None
    if "outage_campaign" in selection:
        outage_dir = directory.child(OUTAGE_DIR)
        outage_expected = selection["outage_campaign"]
        outage_manifest = outage_dir.pin(outage_campaign.MANIFEST)
        outage_selected = outage_campaign.pin_selection(outage_dir, outage_expected)
        entries, run_leaves = outage_selected
        digests.extend([outage_expected, *(entry["sha256"] for entry in entries)])
        leaves.extend([outage_manifest, *run_leaves])
    unique_selection(digests, leaves)
    return (selection, synth_selected, synth_leaves, ext_selected, ext_leaves,
            outage_selected, digests, leaves)


def review_selection(expected, pinned):
    selection, synth_selected, synth_leaves, ext_selected, ext_leaves, outage_selected, _, leaves = pinned
    synthetic = suite.review_selection(selection["synthetic_suite"], synth_selected, synth_leaves)
    external = campaign.review_selection(selection["external_campaign"], ext_selected, ext_leaves)
    result = {
        "schema_version": 2 if outage_selected is not None else 1,
        "kind": "offline_selected_jetstream_qualification_index_review",
        "index_sha256": expected,
        "selected_components": selection,
        "selected_synthetic_receipts": synth_selected,
        "selected_external_runs": ext_selected,
        "selected_file_count": len(leaves),
        "all_selected_record_bytes_verified": True,
        "all_selected_contracts_verified": True,
        "raw_server_ids_emitted": False,
        "raw_broker_addresses_emitted": False,
        "recorded_coverage": summarize(synthetic, external),
        **dict.fromkeys(CLAIMS, False),
    }
    if outage_selected is not None:
        repeated = outage_campaign.review_selection(selection["outage_campaign"], *outage_selected)
        result["selected_outage_receipts"] = repeated["selected_receipts"]
        result["recorded_coverage"]["outage_campaign"] = outage_coverage.summarize(repeated)
        result["recorded_coverage"]["gap_inventory"]["outside_selected_contracts"].extend(
            outage_coverage.OUTSIDE_CONTRACTS)
        result.update(dict.fromkeys(outage_coverage.CLAIMS, False))
        result.update(dict.fromkeys(outage_campaign.CLAIMS, False))
    return result


def selected(root, expected):
    with pinned_directory(root) as directory:
        result = review_selection(expected, pin_selection(directory, expected))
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
        print("Selected JetStream qualification index review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
