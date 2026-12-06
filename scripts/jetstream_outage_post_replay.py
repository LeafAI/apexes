"""Bounded receipt-local post-replay coverage, never cross-execution identity."""
from collections import Counter
from depth_evidence_pinning import require
import review_jetstream_cluster_outage as receipt

NODES = receipt.drill.NODES
ROLES = ("stream", "durable_consumer", "replay_consumer")
CLAIMS = (
    "post_replay_observations_are_atomic",
    "post_replay_named_leaders_are_cross_execution_identity",
    "post_replay_independent_execution_verified",
)


def leaders(post):
    return (post["durable_and_stream"]["stream"]["leader"],
            post["durable_and_stream"]["consumer"]["leader"],
            post["replay_consumer"]["leader"])


def collect(rows):
    versions = []
    selected = []
    for ordinal, row in enumerate(rows, 1):
        checked = receipt.review(row)
        version = checked["receipt_schema_version"]
        versions.append(version)
        if version == 2:
            selected.append({"run":ordinal, "named_leaders":dict(zip(
                ROLES,leaders(checked["post_replay"])))})
    return summarize_rows(versions, selected)


def summarize_rows(versions, selected):
    """Reconcile exact selection positions and role/leader joint inventory."""
    require(type(versions) is list and 2 <= len(versions) <= 4,
            "invalid post-replay selection count")
    for version in versions:
        receipt.integer(version, 1, 2)
    indices = [i for i,v in enumerate(versions,1) if v == 2]
    require(type(selected) is list and len(selected) == len(indices),
            "post-replay receipt version coverage mismatch")
    triples = Counter()
    for ordinal, row in zip(indices,selected):
        receipt.exact(row, ("run","named_leaders"))
        receipt.integer(row["run"],ordinal,ordinal)
        named = row["named_leaders"]
        receipt.exact(named,ROLES)
        require(all(type(named[r]) is str and named[r] in NODES for r in ROLES),
                "unknown post-replay named leader")
        triples[tuple(named[r] for r in ROLES)] += 1
    supported = len(indices)
    histograms = {role:{node:sum(n for triple,n in triples.items() if triple[i] == node)
                       for node in NODES} for i,role in enumerate(ROLES)}
    agreement = {
        "all_same":sum(n for (a,b,c),n in triples.items() if a==b==c),
        "stream_durable_only":sum(n for (a,b,c),n in triples.items() if a==b!=c),
        "stream_replay_only":sum(n for (a,b,c),n in triples.items() if a==c!=b),
        "durable_replay_only":sum(n for (a,b,c),n in triples.items() if b==c!=a),
        "all_distinct":sum(n for (a,b,c),n in triples.items() if len({a,b,c})==3),
    }
    require(sum(agreement.values())==supported
            and all(sum(h.values())==supported for h in histograms.values()),
            "post-replay coverage inventory mismatch")
    return {
        "receipt_versions_by_selection":versions,
        "selected_post_replay_observations":selected,
        "recorded_post_replay_boundary_count":supported,
        "legacy_receipts_without_post_replay_boundary":len(versions)-supported,
        "named_leader_counts":histograms,
        "named_leader_agreement_counts":agreement,
        "joint_named_leader_counts":[
            {"stream":a,"durable_consumer":b,"replay_consumer":c,"count":triples[a,b,c]}
            for a in NODES for b in NODES for c in NODES],
        **dict.fromkeys(CLAIMS,False),
    }


def validate(value, expected_count):
    """Rebuild every bounded aggregate from selected receipt-local positions."""
    require(type(value) is dict, "invalid post-replay coverage")
    rebuilt = summarize_rows(value["receipt_versions_by_selection"],
                             value["selected_post_replay_observations"])
    require(len(rebuilt["receipt_versions_by_selection"]) == expected_count,
            "post-replay campaign count mismatch")
    # Python bool/int equality is insufficient for evidence counts.
    def exact_tree(a,b):
        if type(a) is not type(b):
            return False
        if isinstance(b,dict):
            return set(a)==set(b) and all(exact_tree(a[k],v) for k,v in b.items())
        if isinstance(b,list):
            return len(a)==len(b) and all(exact_tree(x,y) for x,y in zip(a,b))
        return a==b
    require(exact_tree(value,rebuilt), "post-replay aggregate mismatch")
    return rebuilt
