"""Ordinal-bound outage/replay cohort support for selected synthetic receipts.

Classes describe observed endpoint labels, not elections, continuous leadership,
availability, independent trials or a causal relationship to timing.
"""
from itertools import product

from depth_evidence_pinning import require
import jetstream_outage_paths as paths
import jetstream_outage_observations as observations
import jetstream_outage_replay_paths as replay
import jetstream_outage_replay_admission as admission
import review_jetstream_cluster_outage as receipt

VERSIONS = (1, 2, 3)
CLASSES = paths.CLASSES
ROLES = paths.ROLES
CHANGES = ("unchanged", "changed")
RELATIONS = replay.RELATIONS
MISSING = "not_recorded"
CLAIMS = (
    "selection_is_execution_order",
    "continuous_election_history_verified",
    "delivery_causally_attributed_to_leadership",
    "independent_trials_verified",
    "availability_slo_verified",
    "named_labels_are_cross_execution_identity",
)


def relation(row, initial):
    if initial:
        if row["admission"] is None:
            return MISSING
        return replay.condition(row, True)
    if row["post_replay"] is None:
        return MISSING
    return replay.condition(row, False)


def changes(row):
    if row["post_replay"] is None:
        return (MISSING, MISSING)
    return tuple(CHANGES[int(row["pre_replay"][role] != row["post_replay"][role])]
                 for role in replay.ROLES)


def endpoint_change(row):
    if row["admission"] is None:
        return MISSING
    return CHANGES[int(row["admission"]["leader"] != row["post_replay"]["replay_consumer"])]


def row_classes(row):
    return tuple(paths.classify(*(row[role][stage] for stage in paths.STAGES))
                 for role in ROLES)


def validate_rows(before, selected, versions):
    require(type(versions) is list and 2 <= len(versions) <= 4,
            "invalid outage replay cohort inventory")
    require(type(before) is list and type(selected) is list
            and len(before) == len(selected) == len(versions), "outage replay cohort row mismatch")
    list(observations.validated_rows(before, replay.NODES, len(versions),
                                     receipt.drill.QUIESCENCE_MS*1_000_000, receipt.MAX_NS))
    for position, (old, new, version) in enumerate(zip(before, selected, versions), 1):
        receipt.integer(version, 1, 3)
        replay.selected_row(new, version, position)
        require(old["run"] == new["run"] == position
                and old["stream"]["final"] == new["pre_replay"]["stream"]
                and old["consumer"]["final"] == new["pre_replay"]["durable_consumer"]
                and all(old[key] == new[key] for key in
                        ("delivery_count", "quiescent_ns", "signal_dispatch_ns")),
                "outage replay ordinal join mismatch")


def timing(values):
    return {**replay.timing(values), "sum_squared": sum(v*v for v in values)}


def support(rows):
    # Creation duration only has a denominator for version 3.
    starts = [row["admission"]["creation_elapsed_ns"] for row in rows
              if row["admission"] is not None]
    return {
        "selected_count": len(rows),
        "receipt_versions": {str(v): sum(
            (3 if row["admission"] is not None else 2 if row["post_replay"] is not None else 1) == v
            for row in rows) for v in VERSIONS},
        "redelivery_attempt_counts": {
            str(n): sum(row["delivery_count"] == n for row in rows) for n in range(2,21)},
        "quiescent_ns": timing([row["quiescent_ns"] for row in rows]),
        "signal_dispatch_ns": timing([row["signal_dispatch_ns"] for row in rows]),
        "creation_elapsed_ns": timing(starts),
    }


def matrix(rows, labels, key):
    return {a: {b: support([row for old, row in rows if key(old,row) == (a,b)])
                for b in labels} for a in labels}


def summarize(before, selected, versions):
    validate_rows(before, selected, versions)
    paired = list(zip(before,selected))
    total = support(selected)
    by_classes = matrix(paired, CLASSES, lambda old,row: row_classes(old))
    by_changes = matrix([(old,row) for old,row in paired if row["post_replay"] is not None],
                        CHANGES, lambda old,row: changes(row))
    # The sparse list records only supported exact joint cells, at most four
    # entries. This avoids emitting a dense cross-product of unsupported cells.
    cells = {}
    for old,row in paired:
        key = (*row_classes(old), *changes(row), relation(row, True),
               relation(row, False), endpoint_change(row))
        cells.setdefault(key, []).append(row)
    rank = (CLASSES,CLASSES,(*CHANGES,MISSING),(*CHANGES,MISSING),
            (*RELATIONS,MISSING),(*RELATIONS,MISSING),(*CHANGES,MISSING))
    keys = sorted(cells, key=lambda key: tuple(values.index(v) for values,v in zip(rank,key)))
    joint = []
    for key in keys:
        stream,consumer,stream_change,consumer_change,start,post,replay_change = key
        joint.append({
            "stream_outage_path":stream,
            "durable_outage_path":consumer,
            "stream_final_to_post":stream_change,
            "durable_final_to_post":consumer_change,
            "replay_admission_relation":start,
            "post_replay_relation":post,
            "replay_admission_to_post":replay_change,
            "selection_ordinals":[row["run"] for row in cells[key]],
            "support":support(cells[key]),
        })
    require(sum(c["support"]["selected_count"] for c in joint) == len(selected),
            "outage replay joint inventory mismatch")
    return {
        "receipt_versions_by_selection":versions,
        "total":total,
        "by_outage_path_class_pair":by_classes,
        "by_final_to_post_role_change_pair":by_changes,
        "post_replay_supported_count":sum(row["post_replay"] is not None for row in selected),
        "replay_admission_supported_count":sum(row["admission"] is not None for row in selected),
        "observed_joint_cells":joint,
        "missing_boundary_class":MISSING,
        "unlisted_joint_cells_are_unobserved":True,
        **dict.fromkeys(CLAIMS,False),
    }


def collect(rows):
    old = observations.collect(rows)
    reviewed = replay.collect(rows)
    return summarize(old, reviewed["observations_by_selection"],
                     reviewed["receipt_versions_by_selection"])


def validate(value, old, replay_report):
    rebuilt = summarize(old["observations_by_selection"],
                        replay_report["observations_by_selection"],
                        replay_report["receipt_versions_by_selection"])
    require(admission.exact_tree(value, rebuilt), "outage replay joint cohort mismatch")
    # Reconcile the two dense class projections with independently verified
    # marginals. The missing post-replay cohort is not a zero-change cohort.
    for a in CLASSES:
        for b in CLASSES:
            require(rebuilt["by_outage_path_class_pair"][a][b]["selected_count"]
                    == old["path_class_pairs"][a][b], "outage class pair mismatch")
    for index, role in enumerate(replay.ROLES):
        expected = replay_report["pre_to_post_named_leader_transitions"][role]
        unchanged = sum(expected[n][n] for n in replay.NODES)
        actual = sum(rebuilt["by_final_to_post_role_change_pair"][a][b]["selected_count"]
                     for a,b in product(CHANGES,repeat=2) if (a,b)[index] == "unchanged")
        require(actual == unchanged, "outage replay role change projection mismatch")
    require(rebuilt["post_replay_supported_count"] == replay_report["post_replay_supported_count"]
            and rebuilt["replay_admission_supported_count"] == replay_report["admission_supported_count"],
            "outage replay boundary count mismatch")
    return rebuilt
