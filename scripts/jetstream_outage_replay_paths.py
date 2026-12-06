"""Receipt-local comparisons of pre-replay, admission and post-replay labels.

A named-label comparison is not a simultaneous snapshot, continuous election
history, independent trial, or causal explanation of recorded timing.
"""
from collections import Counter
from itertools import product

from depth_evidence_pinning import require
import review_jetstream_cluster_outage as receipt
import jetstream_outage_replay_admission as admission

NODES = receipt.drill.NODES
ROLES = ("stream", "durable_consumer")
RELATIONS = ("both", "stream_only", "durable_only", "neither")
CLAIMS = (
    "boundaries_are_simultaneous",
    "continuous_election_history_verified",
    "named_labels_are_cross_execution_identity",
    "creation_duration_is_availability_slo",
    "delivery_causally_attributed_to_leadership",
    "independent_trials_verified",
)


def relation(label, stream, durable):
    if label == stream == durable:
        return "both"
    if label == stream:
        return "stream_only"
    if label == durable:
        return "durable_only"
    return "neither"


def timing(values):
    return {
        "count": len(values),
        "sum": sum(values),
        "minimum": min(values, default=None),
        "maximum": max(values, default=None),
    }


def matrix(pairs):
    counts = Counter(pairs)
    return {a: {b: counts[a, b] for b in NODES} for a in NODES}


def label(value):
    require(type(value) is str and value in NODES, "invalid replay path leader")
    return value


def role_labels(value):
    receipt.exact(value, ROLES)
    return tuple(label(value[key]) for key in ROLES)


def selected_row(row, version, position):
    receipt.exact(row, ("run", "pre_replay", "post_replay", "admission",
                        "delivery_count", "quiescent_ns", "signal_dispatch_ns"))
    receipt.integer(row["run"], position, position)
    role_labels(row["pre_replay"])
    receipt.integer(row["delivery_count"], 2, 20)
    receipt.integer(row["quiescent_ns"], receipt.drill.QUIESCENCE_MS * 1_000_000,
                    receipt.MAX_NS)
    receipt.integer(row["signal_dispatch_ns"], 0, receipt.MAX_NS)
    if version >= 2:
        post = row["post_replay"]
        receipt.exact(post, (*ROLES, "replay_consumer"))
        for name in (*ROLES, "replay_consumer"):
            label(post[name])
    else:
        require(row["post_replay"] is None, "legacy replay post boundary invented")
    if version >= 3:
        start = row["admission"]
        receipt.exact(start, ("leader", "creation_elapsed_ns"))
        label(start["leader"])
        receipt.integer(start["creation_elapsed_ns"], 0, receipt.MAX_NS)
    else:
        require(row["admission"] is None, "legacy replay admission invented")
    return row


def pre_labels(state):
    return {"stream": state["stream"]["leader"],
            "durable_consumer": state["consumer"]["leader"]}


def collect(rows):
    versions, selected = [], []
    for position, row in enumerate(rows, 1):
        checked = receipt.review(row)
        versions.append(checked["receipt_schema_version"])
        post = checked["post_replay"]
        start = checked["replay_admission"]
        selected.append({
            "run": position,
            "pre_replay": pre_labels(row["after"]["final"]),
            "post_replay": (
                {**pre_labels(post["durable_and_stream"]),
                 "replay_consumer": post["replay_consumer"]["leader"]}
                if post is not None else None
            ),
            "admission": (
                {"leader": start["initial_consumer"]["leader"],
                 "creation_elapsed_ns": start["creation_elapsed_ns"]}
                if start is not None else None
            ),
            "delivery_count": checked["recorded_delivery_count"],
            "quiescent_ns": checked["quiescent_ns"],
            "signal_dispatch_ns": checked["signal_dispatch_ns"],
        })
    return summarize(versions, selected)


def condition(row, start):
    boundary = row["pre_replay"] if start else row["post_replay"]
    replay = row["admission"]["leader"] if start else boundary["replay_consumer"]
    return relation(replay, boundary["stream"], boundary["durable_consumer"])


def cohort(rows, with_creation):
    result = {
        "selected_count": len(rows),
        "redelivery_attempt_counts": {
            str(n): sum(row["delivery_count"] == n for row in rows)
            for n in range(2, 21)
        },
        "quiescent_ns": timing([row["quiescent_ns"] for row in rows]),
        "signal_dispatch_ns": timing([row["signal_dispatch_ns"] for row in rows]),
    }
    if with_creation:
        result["creation_elapsed_ns"] = timing([
            row["admission"]["creation_elapsed_ns"] for row in rows])
    return result


def summarize(versions, selected):
    require(type(versions) is list and 2 <= len(versions) <= 4,
            "invalid replay path selection count")
    require(type(selected) is list and len(selected) == len(versions),
            "replay path selection mismatch")
    for position, (version, row) in enumerate(zip(versions, selected), 1):
        receipt.integer(version, 1, 3)
        selected_row(row, version, position)
    post = [row for row in selected if row["post_replay"] is not None]
    modern = [row for row in post if row["admission"] is not None]
    role_transitions = {
        role: matrix((row["pre_replay"][role], row["post_replay"][role])
                     for row in post)
        for role in ROLES
    }
    post_cohorts = {
        key: cohort([row for row in post if condition(row, False) == key], False)
        for key in RELATIONS
    }
    admission_cohorts = {
        key: cohort([row for row in modern if condition(row, True) == key], True)
        for key in RELATIONS
    }
    joined = {
        a: {
            b: {
                change: cohort([
                    row for row in modern
                    if condition(row, True) == a and condition(row, False) == b
                    and (row["admission"]["leader"] !=
                         row["post_replay"]["replay_consumer"]) == (change == "changed")
                ], True)
                for change in ("unchanged", "changed")
            }
            for b in RELATIONS
        }
        for a in RELATIONS
    }
    # Explicit coverage cells avoid conflating absence of a selected observation
    # with a zero-duration or zero-redelivery observation.
    missing = [[a, b, change] for a, b, change in product(
        RELATIONS, RELATIONS, ("unchanged", "changed"))
        if not joined[a][b][change]["selected_count"]]
    return {
        "receipt_versions_by_selection": versions,
        "observations_by_selection": selected,
        "post_replay_supported_count": len(post),
        "admission_supported_count": len(modern),
        "legacy_without_post_replay_count": len(selected) - len(post),
        "legacy_without_admission_count": len(selected) - len(modern),
        "pre_to_post_named_leader_transitions": role_transitions,
        "post_replay_relation_cohorts": post_cohorts,
        "admission_relation_cohorts": admission_cohorts,
        "admission_to_post_relation_cohorts": joined,
        "unobserved_admission_to_post_cells": missing,
        "post_replay_total": cohort(post, False),
        "admission_total": cohort(modern, True),
        **dict.fromkeys(CLAIMS, False),
    }


def validate(value, observations, post, starts):
    """Reconstruct only from the three independently checked source inventories.

    Selection ordinals, not labels or timing values, establish the join.
    Never combine aggregate marginals to manufacture a joint observation.
    """
    versions = post["receipt_versions_by_selection"]
    before = observations["observations_by_selection"]
    post_by_run = {row["run"]: row["named_leaders"]
                   for row in post["selected_post_replay_observations"]}
    starts_by_run = {row["run"]: row
                     for row in starts["selected_replay_admission_observations"]}
    rows = []
    for row in before:
        position = row["run"]
        start = starts_by_run.get(position)
        rows.append({
            "run": position,
            "pre_replay": {"stream": row["stream"]["final"],
                           "durable_consumer": row["consumer"]["final"]},
            "post_replay": post_by_run.get(position),
            "admission": (
                {"leader": start["initial_leader"],
                 "creation_elapsed_ns": start["creation_elapsed_ns"]}
                if start is not None else None
            ),
            **{key: row[key] for key in (
                "delivery_count", "quiescent_ns", "signal_dispatch_ns")},
        })
    rebuilt = summarize(versions, rows)
    require(admission.exact_tree(value, rebuilt), "replay path cohort mismatch")
    return rebuilt
