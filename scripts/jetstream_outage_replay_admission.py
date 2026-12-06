"""Receipt-local fresh replay admission support; no inference from old receipts."""
from collections import Counter
from depth_evidence_pinning import require
import review_jetstream_cluster_outage as receipt

NODES = receipt.drill.NODES
CLAIMS = ("creation_timing_is_availability_slo",
          "creation_attempts_estimate_failure_probability",
          "named_leaders_are_cross_execution_identity")


def summarize(versions, rows):
    require(type(versions) is list and 2 <= len(versions) <= 4,
            "invalid replay admission selection count")
    for v in versions:
        receipt.integer(v, 1, 3)
    positions = [i for i, v in enumerate(versions, 1) if v == 3]
    require(type(rows) is list and len(rows) == len(positions),
            "replay admission selection mismatch")
    pairs = Counter()
    elapsed = []
    for position, row in zip(positions, rows):
        receipt.exact(row, ("run", "initial_leader", "terminal_leader", "creation_elapsed_ns"))
        receipt.integer(row["run"], position, position)
        a, b = row["initial_leader"], row["terminal_leader"]
        require(type(a) is str and type(b) is str and a in NODES and b in NODES,
                "unknown replay admission leader")
        receipt.integer(row["creation_elapsed_ns"], 0, receipt.MAX_NS)
        pairs[a, b] += 1
        elapsed.append(row["creation_elapsed_ns"])
    return {
        "selected_replay_admission_observations": rows,
        "recorded_replay_admission_count": len(positions),
        "legacy_receipts_without_replay_admission": len(versions)-len(positions),
        "initial_named_leader_counts": {a: sum(pairs[a,b] for b in NODES) for a in NODES},
        "terminal_named_leader_counts": {b: sum(pairs[a,b] for a in NODES) for b in NODES},
        "initial_to_terminal_named_leader_counts": {
            a: {b: pairs[a,b] for b in NODES} for a in NODES},
        "recorded_named_leader_changes": sum(n for (a,b),n in pairs.items() if a != b),
        "creation_elapsed_ns": {
            "count":len(elapsed), "sum":sum(elapsed),
            "minimum":min(elapsed,default=None), "maximum":max(elapsed,default=None)},
        **dict.fromkeys(CLAIMS,False),
    }


def collect(rows):
    versions, selected = [], []
    for position, row in enumerate(rows, 1):
        checked = receipt.review(row)
        versions.append(checked["receipt_schema_version"])
        admission = checked["replay_admission"]
        if admission is not None:
            selected.append({
                "run":position,
                "initial_leader":admission["initial_consumer"]["leader"],
                "terminal_leader":checked["post_replay"]["replay_consumer"]["leader"],
                "creation_elapsed_ns":admission["creation_elapsed_ns"],
            })
    return summarize(versions, selected)


def exact_tree(a, b):
    if type(a) is not type(b):
        return False
    if isinstance(b, dict):
        return set(a)==set(b) and all(exact_tree(a[k],v) for k,v in b.items())
    if isinstance(b, list):
        return len(a)==len(b) and all(exact_tree(x,y) for x,y in zip(a,b))
    return a==b


def validate(value, post):
    """Reconcile positions and terminal leader with separately rebuilt v2/v3 coverage."""
    require(type(value) is dict, "invalid replay admission coverage")
    rebuilt = summarize(post["receipt_versions_by_selection"],
                        value["selected_replay_admission_observations"])
    require(exact_tree(value,rebuilt), "replay admission aggregate mismatch")
    terminal = {row["run"]:row["named_leaders"]["replay_consumer"]
                for row in post["selected_post_replay_observations"]}
    for row in rebuilt["selected_replay_admission_observations"]:
        require(terminal.get(row["run"]) == row["terminal_leader"],
                "replay admission terminal leader mismatch")
    return rebuilt
