"""Receipt-local co-observations at three selected outage boundaries.

Keep stream and consumer labels coupled to the same selected receipt. These
are discrete observations, not a history of elections or causal evidence.
"""
from collections import Counter

from depth_evidence_pinning import require
import jetstream_outage_paths as paths

FIELDS = ("run", "stream", "consumer", "delivery_count", "quiescent_ns",
          "signal_dispatch_ns")


def collect(rows):
    return [{
        "run": index,
        **{role: dict(zip(paths.STAGES, paths.observed(row, role)))
           for role in paths.ROLES},
        "delivery_count": row["after"]["redelivered"]["deliveries"],
        "quiescent_ns": row["quiescent_ns"],
        "signal_dispatch_ns": row["outage"]["signal_dispatch_ns"],
    } for index, row in enumerate(rows, 1)]


def bounded(value, low, high):
    require(type(value) is int and low <= value <= high,
            "invalid receipt-local observation count")
    return value


def labels(value, nodes):
    require(type(value) is dict and set(value) == set(paths.STAGES),
            "invalid receipt-local leadership stages")
    result = tuple(value[stage] for stage in paths.STAGES)
    require(all(type(label) is str and label in nodes for label in result),
            "invalid receipt-local leadership label")
    return result


def validated_rows(value, nodes, count, minimum_ns, maximum_ns):
    require(type(value) is list and len(value) == count,
            "receipt-local observation inventory mismatch")
    for index, row in enumerate(value, 1):
        require(type(row) is dict and set(row) == set(FIELDS),
                "invalid receipt-local observation fields")
        bounded(row["run"], index, index)
        bounded(row["delivery_count"], 2, 20)
        bounded(row["quiescent_ns"], minimum_ns, maximum_ns)
        bounded(row["signal_dispatch_ns"], 0, maximum_ns)
        yield {role: labels(row[role], nodes) for role in paths.ROLES}


def path_counts(entries):
    return {tuple(row[stage] for stage in paths.STAGES): row["count"]
            for row in entries}


def boundary_pairs(rows, nodes, stage):
    matrix = {node: dict.fromkeys(nodes, 0) for node in nodes}
    for row in rows:
        matrix[row["stream"][stage]][row["consumer"][stage]] += 1
    return matrix


def agreement(row):
    return tuple(row["stream"][i] == row["consumer"][i]
                 for i in range(len(paths.STAGES)))


def class_pairs(rows):
    counts = {name: dict.fromkeys(paths.CLASSES, 0) for name in paths.CLASSES}
    for row in rows:
        counts[paths.classify(*row["stream"])][paths.classify(*row["consumer"])] += 1
    return counts


def summarize(value, nodes, count, trajectories, redelivery, minimum, maximum,
              minimum_ns, maximum_ns):
    rows = list(validated_rows(value, nodes, count, minimum_ns, maximum_ns))
    for role in paths.ROLES:
        require(Counter(row[role] for row in rows) ==
                path_counts(trajectories[role]["observed_paths"]),
                "receipt-local path accounting mismatch")
    require([row["delivery_count"] for row in value] == redelivery,
            "receipt-local delivery accounting mismatch")
    require(min(row["quiescent_ns"] for row in value) == minimum,
            "receipt-local minimum quiescence mismatch")
    require(max(row["signal_dispatch_ns"] for row in value) == maximum,
            "receipt-local maximum dispatch mismatch")
    pairs = {stage: boundary_pairs(rows, nodes, i)
             for i, stage in enumerate(paths.STAGES)}
    agreements = Counter(agreement(row) for row in rows)
    # Each bit describes one boundary only, never continuity in between.
    patterns = [{"same_named_leader": dict(zip(paths.STAGES, pattern)), "count": n}
                for pattern, n in sorted(agreements.items())]
    return {
        "observations_by_selection": value,
        "stream_consumer_named_leader_pairs": pairs,
        "same_named_leader_counts": {
            stage: sum(matrix[node][node] for node in nodes)
            for stage, matrix in pairs.items()},
        "agreement_patterns": patterns,
        "path_class_pairs": class_pairs(rows),
        "unobserved_named_leader_pairs_by_boundary": {
            stage: [[stream, consumer] for stream in nodes for consumer in nodes
                    if not matrix[stream][consumer]]
            for stage, matrix in pairs.items()},
        "selection_is_execution_order": False,
        "continuous_election_history_verified": False,
        "delivery_causally_attributed_to_leadership": False,
    }
