"""Bounded, redacted comparison of reviewer-produced repeated outage observations.

Never merge counts across campaigns or infer host identity, execution order,
failure probability or operational approval from selected synthetic receipts.
"""
from depth_evidence_pinning import require
import review_jetstream_outage_campaign as campaign
import jetstream_outage_paths as paths
import jetstream_outage_observations as observations
import jetstream_outage_post_replay as post_replay
import jetstream_outage_replay_admission as replay_admission
import jetstream_outage_replay_paths as replay_paths
import jetstream_outage_replay_cohorts as replay_cohorts
import jetstream_outage_role_projections as role_projections

NODES = campaign.drill.NODES
CLAIMS = (
    "outage_campaign_same_execution_as_suite_verified",
    "outage_campaign_same_cluster_as_external_verified",
    "outage_campaign_independent_trials_verified",
    "outage_campaign_failure_rate_estimated",
    "outage_campaign_availability_slo_verified",
)
OUTSIDE_CONTRACTS = (
    "independently_observed_repeated_cluster_outage",
    "representative_outage_sampling",
    "outage_failure_frequency_or_availability_slo",
)


def bounded_int(value, minimum, maximum):
    require(type(value) is int and minimum <= value <= maximum,
            "invalid repeated outage count")
    return value


def histogram(value, count):
    require(type(value) is dict and set(value) == set(NODES),
            "invalid repeated outage node inventory")
    result = {node: bounded_int(value[node], 0, count) for node in NODES}
    require(sum(result.values()) == count, "outage node accounting mismatch")
    return result


def transition_bounds(before, after, count):
    # Marginal histograms alone cannot identify the individual transitions.
    # Compute the attainable min/max number of changed labels, not an estimate.
    lower = sum(max(0, before[node] - after[node]) for node in NODES)
    upper = count - max(0, max(before[node] + after[node] - count for node in NODES))
    return lower, upper



def transition_matrix(value, before, recovered, changes, count):
    require(type(value) is dict and set(value) == set(NODES),
            "invalid outage transition sources")
    result = {}
    for source in NODES:
        row = value[source]
        require(type(row) is dict and set(row) == set(NODES),
                "invalid outage transition targets")
        result[source] = {target: bounded_int(row[target], 0, count) for target in NODES}
        require(sum(result[source].values()) == before[source],
                "outage transition source accounting mismatch")
    for target in NODES:
        require(sum(result[source][target] for source in NODES) == recovered[target],
                "outage transition target accounting mismatch")
    require(sum(result[source][target] for source in NODES for target in NODES
                if source != target) == changes, "outage change accounting mismatch")
    return result

def leadership(review, role, count):
    before = histogram(review[f"before_{role}_leaders"], count)
    recovered = histogram(review[f"recovered_{role}_leaders"], count)
    lower, upper = transition_bounds(before, recovered, count)
    changes = bounded_int(review[f"{role}_leader_changes"], lower, upper)
    matrix = transition_matrix(review[f"{role}_leader_transitions"],
                               before, recovered, changes, count)
    return {
        "recorded_named_leader_transitions": matrix,
        "unobserved_distinct_named_leader_pairs": [
            [source, target] for source in NODES for target in NODES
            if source != target and not matrix[source][target]
        ],
        "before_named_leader_counts": before,
        "recovered_named_leader_counts": recovered,
        "recorded_named_leader_changes": changes,
        "before_named_labels_not_observed": [node for node in NODES if not before[node]],
        "recovered_named_labels_not_observed": [node for node in NODES if not recovered[node]],
    }


def summarize(review):
    """Accept only a locally produced campaign review; emit bounded observations."""
    count = bounded_int(review["selected_run_count"], campaign.MIN_RUNS, campaign.MAX_RUNS)
    require(review["all_selected_contracts_verified"] is True
            and review["all_selected_bytes_verified"] is True
            and review["selection_is_execution_order"] is False,
            "unverified repeated outage selection")
    require(all(review[name] is False for name in campaign.CLAIMS),
            "unsupported repeated outage claim")
    redelivery = review["redelivery_attempts"]
    require(type(redelivery) is list and len(redelivery) == count,
            "outage redelivery accounting mismatch")
    redelivery = [bounded_int(n, 2, 20) for n in redelivery]
    minimum = bounded_int(review["minimum_quiescent_ns"],
                          campaign.drill.QUIESCENCE_MS * 1_000_000, campaign.outage.MAX_NS)
    maximum = bounded_int(review["maximum_signal_dispatch_ns"], 0, campaign.outage.MAX_NS)
    stream = leadership(review, "stream", count)
    consumer = leadership(review, "consumer", count)
    trajectories = paths.validate(review["leadership_paths"], NODES, count, stream, consumer)
    joint = observations.summarize(
        review["receipt_local_observations"], NODES, count, trajectories, redelivery,
        minimum, maximum, campaign.drill.QUIESCENCE_MS * 1_000_000, campaign.outage.MAX_NS)
    post = post_replay.validate(review["post_replay_coverage"], count)
    admission = replay_admission.validate(review["replay_admission_coverage"], post)
    replay = replay_paths.validate(review["replay_path_coverage"], joint, post, admission)
    cohorts = replay_cohorts.validate(review["replay_outage_cohorts"], joint, replay)
    projections = role_projections.validate(review["role_boundary_projections"], joint, replay)
    return {
        "role_boundary_projections": projections,
        "replay_outage_cohorts": cohorts,
        "replay_path_coverage": replay,
        "post_replay_coverage": post,
        "replay_admission_coverage": admission,
        "leadership_paths": trajectories,
        "receipt_local_coverage": joint,
        "selected_run_count": count,
        "stream": stream,
        "consumer": consumer,
        "recorded_redelivery_attempts_by_selection": redelivery,
        "minimum_recorded_quiescent_ns": minimum,
        "maximum_recorded_signal_dispatch_ns": maximum,
        "named_labels_are_cross_source_identity": False,
        "selection_is_execution_order": False,
        "counts_are_additive_across_source_classes": False,
        "selected_contract_coverage_gaps": [
            name for role, value in (("stream", stream), ("consumer", consumer))
            for name, missing in (
                (role + "_before_named_labels_missing", value["before_named_labels_not_observed"]),
                (role + "_recovered_named_labels_missing", value["recovered_named_labels_not_observed"]),
                (role + "_distinct_named_leader_pairs_missing",
                 value["unobserved_distinct_named_leader_pairs"]),
                (role + "_final_named_labels_missing",
                 trajectories[role]["final_named_labels_not_observed"]),
            ) if missing
        ] + [
            stage + "_stream_consumer_named_pairs_missing"
            for stage, missing in joint["unobserved_named_leader_pairs_by_boundary"].items()
            if missing
        ] + (["legacy_receipts_without_post_replay_boundary"]
             if post["legacy_receipts_without_post_replay_boundary"] else [])
            + (["legacy_receipts_without_replay_admission"]
               if admission["legacy_receipts_without_replay_admission"] else []),
    }
