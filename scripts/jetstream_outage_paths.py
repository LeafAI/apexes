"""Exact three-boundary named leadership observations, not election histories."""
from itertools import product
from depth_evidence_pinning import require

ROLES = ("stream", "consumer")
STAGES = ("before", "recovered", "final")
CLASSES = ("unchanged", "recovery_change_only", "final_change_only",
           "returned_to_initial", "three_distinct")


def classify(a, b, c):
    if a == b == c:
        return "unchanged"
    if a != b == c:
        return "recovery_change_only"
    if a == b != c:
        return "final_change_only"
    if a == c:
        return "returned_to_initial"
    return "three_distinct"


def observed(row, role):
    return (row["before"]["state"][role]["leader"],
            row["after"]["recovered"][role]["leader"],
            row["after"]["final"][role]["leader"])


def collect(rows, nodes):
    result = {}
    for role in ROLES:
        counts = dict.fromkeys(product(nodes, repeat=3), 0)
        for row in rows:
            key = observed(row, role)
            require(key in counts, "unknown leader label")
            counts[key] += 1
        result[role] = [
            {"before": a, "recovered": b, "final": c, "count": n}
            for (a, b, c), n in counts.items() if n
        ]
    return result


def projection(counts, nodes, first, second):
    matrix = {a: dict.fromkeys(nodes, 0) for a in nodes}
    for key, n in counts.items():
        matrix[key[first]][key[second]] += n
    return matrix


def changes(matrix):
    return sum(n for a, row in matrix.items() for b, n in row.items() if a != b)


def validate_role(entries, nodes, count, previous):
    require(type(entries) is list and 1 <= len(entries) <= count,
            "invalid leadership path inventory")
    keys = list(product(nodes, repeat=3))
    counts = {}
    for row in entries:
        require(type(row) is dict and set(row) == set((*STAGES, "count")),
                "invalid leadership path fields")
        key = tuple(row[stage] for stage in STAGES)
        require(all(type(node) is str and node in nodes for node in key),
                "invalid leadership path label")
        require(key not in counts, "duplicate leadership path")
        n = row["count"]
        require(type(n) is int and 1 <= n <= count, "invalid leadership path count")
        counts[key] = n
    require(list(counts) == [key for key in keys if key in counts],
            "noncanonical leadership path order")
    require(sum(counts.values()) == count, "leadership path count mismatch")
    first = projection(counts, nodes, 0, 1)
    require(first == previous["recorded_named_leader_transitions"],
            "leadership path projection mismatch")
    second = projection(counts, nodes, 1, 2)
    endpoint = projection(counts, nodes, 0, 2)
    final = {b: sum(second[a][b] for a in nodes) for b in nodes}
    classes = dict.fromkeys(CLASSES, 0)
    for key, n in counts.items():
        classes[classify(*key)] += n
    return {
        "observed_paths": entries,
        "path_class_counts": classes,
        "final_named_leader_counts": final,
        "recovered_to_final_transitions": second,
        "before_to_final_transitions": endpoint,
        "recovered_to_final_label_changes": changes(second),
        "before_to_final_label_changes": changes(endpoint),
        "final_named_labels_not_observed": [n for n in nodes if not final[n]],
        "continuous_election_history_verified": False,
    }


def validate(value, nodes, count, stream, consumer):
    require(type(value) is dict and set(value) == set(ROLES),
            "invalid leadership path roles")
    return {role: validate_role(value[role], nodes, count, previous)
            for role, previous in (("stream", stream), ("consumer", consumer))}
