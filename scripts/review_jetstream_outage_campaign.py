#!/usr/bin/env python3
"""Review a bounded selection of synthetic same-host outage receipts.

A campaign describes selected observations, not independently witnessed
executions or production readiness. All input bytes are digest-pinned.
"""
import argparse
import json
import jetstream_outage_observations as observations
import jetstream_outage_paths as paths
import jetstream_outage_post_replay as post_replay
import jetstream_outage_replay_admission as replay_admission
import jetstream_outage_replay_paths as replay_paths
import jetstream_outage_replay_cohorts as replay_cohorts
import jetstream_outage_role_projections as role_projections
from pathlib import Path
import sys

from depth_evidence_pinning import pinned_directory, require
from production_release_gate import unique_pairs, refuse_noninteger
import review_jetstream_cluster_outage as outage
import qualify_jetstream_cluster_outage as drill

MANIFEST = "campaign.json"
MAX_MANIFEST = 8192
MIN_RUNS = 2
MAX_RUNS = 4
CLAIMS = (*drill.CLAIMS, "independent_execution_verified",
          "failure_frequency_estimated", "availability_slo_verified")


def decode(raw):
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                      parse_float=refuse_noninteger, parse_constant=refuse_noninteger)


def digest(value):
    require(type(value) is str and len(value) == 64 and
            all(c in "0123456789abcdef" for c in value), "invalid digest")
    return value


def parse_manifest(raw):
    require(type(raw) is bytes and 0 < len(raw) <= MAX_MANIFEST, "invalid manifest size")
    value = decode(raw)
    outage.exact(value, ("schema_version", "kind", "receipts"))
    outage.integer(value["schema_version"], 1, 1)
    require(value["kind"] == "selected_jetstream_outage_campaign", "invalid campaign kind")
    receipts = value["receipts"]
    require(type(receipts) is list and MIN_RUNS <= len(receipts) <= MAX_RUNS,
            "invalid selected run count")
    for index, row in enumerate(receipts, 1):
        outage.exact(row, ("run", "sha256"))
        outage.integer(row["run"], index, index)
        digest(row["sha256"])
    require(len({r["sha256"] for r in receipts}) == len(receipts),
            "duplicate selected receipt")
    return receipts


def leader_counts(values):
    result = dict.fromkeys(drill.NODES, 0)
    for value in values:
        require(value in result, "unknown leader")
        result[value] += 1
    return result


def transitions(rows, role):
    """Retain exact observed label pairs, including unchanged leaders."""
    matrix = {node: dict.fromkeys(drill.NODES, 0) for node in drill.NODES}
    for row in rows:
        before = row["before"]["state"][role]["leader"]
        recovered = row["after"]["recovered"][role]["leader"]
        require(before in matrix and recovered in matrix, "unknown leader")
        matrix[before][recovered] += 1
    return matrix


def summarize(rows):
    require(MIN_RUNS <= len(rows) <= MAX_RUNS, "invalid campaign size")
    local = observations.collect(rows)
    replay = replay_paths.collect(rows)
    return {
        "schema_version": 1,
        "kind": "offline_jetstream_outage_campaign_review",
        "selected_run_count": len(rows),
        "all_selected_contracts_verified": True,
        "all_selected_bytes_verified": True,
        "before_stream_leaders": leader_counts(
            r["before"]["state"]["stream"]["leader"] for r in rows),
        "recovered_stream_leaders": leader_counts(
            r["after"]["recovered"]["stream"]["leader"] for r in rows),
        "before_consumer_leaders": leader_counts(
            r["before"]["state"]["consumer"]["leader"] for r in rows),
        "recovered_consumer_leaders": leader_counts(
            r["after"]["recovered"]["consumer"]["leader"] for r in rows),
        "stream_leader_changes": sum(
            r["before"]["state"]["stream"]["leader"] !=
            r["after"]["recovered"]["stream"]["leader"] for r in rows),
        "consumer_leader_changes": sum(
            r["before"]["state"]["consumer"]["leader"] !=
            r["after"]["recovered"]["consumer"]["leader"] for r in rows),
        "stream_leader_transitions": transitions(rows, "stream"),
        "consumer_leader_transitions": transitions(rows, "consumer"),
        "leadership_paths": paths.collect(rows, drill.NODES),
        "receipt_local_observations": local,
        "post_replay_coverage": post_replay.collect(rows),
        "replay_admission_coverage": replay_admission.collect(rows),
        "replay_path_coverage": replay,
        "replay_outage_cohorts": replay_cohorts.summarize(local, replay["observations_by_selection"],
                                                       replay["receipt_versions_by_selection"]),
        "role_boundary_projections": role_projections.summarize(local, replay["observations_by_selection"],
                                                              replay["receipt_versions_by_selection"]),
        "redelivery_attempts": [r["after"]["redelivered"]["deliveries"] for r in rows],
        "minimum_quiescent_ns": min(r["quiescent_ns"] for r in rows),
        "maximum_signal_dispatch_ns": max(r["outage"]["signal_dispatch_ns"] for r in rows),
        "selection_is_execution_order": False,
        **dict.fromkeys(CLAIMS, False),
    }


def pin_selection(directory, expected):
    """Pin the manifest and all selected receipts for a composable review."""
    digest(expected)
    manifest = directory.pin(MANIFEST)
    receipts = parse_manifest(manifest.read(MAX_MANIFEST, expected))
    require(expected not in {r["sha256"] for r in receipts}, "reused manifest digest")
    leaves = [directory.pin(f'run-{row["run"]}.json') for row in receipts]
    identities = [leaf.before[:2] for leaf in [manifest, *leaves]]
    require(len(set(identities)) == len(identities), "reused receipt identity")
    return receipts, leaves


def review_selection(expected, receipts, leaves):
    require(len(receipts) == len(leaves), "outage selection count mismatch")
    rows = []
    for row, leaf in zip(receipts, leaves):
        value = decode(leaf.read(outage.MAX_BYTES, row["sha256"]))
        outage.review(value)
        rows.append(value)
    result = summarize(rows)
    result.update(manifest_sha256=expected, selected_receipts=receipts)
    return result


def selected(root, expected):
    with pinned_directory(root) as directory:
        result = review_selection(expected, *pin_selection(directory, expected))
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = selected(args.root, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, RecursionError, OverflowError):
        print("JetStream outage campaign review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
