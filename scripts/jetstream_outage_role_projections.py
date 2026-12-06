"""Receipt-local equality topology across selected outage and replay boundaries.

Node names are meaningful within one receipt only. Canonicalize by first
appearance, with missing observations explicit, and retain exact ordinal
support. Never infer simultaneous leadership or an election between samples.
"""
from itertools import combinations, product

from depth_evidence_pinning import require
import jetstream_outage_replay_paths as replay
import jetstream_outage_replay_cohorts as cohorts
import jetstream_outage_replay_admission as admission

BOUNDARIES = ("before", "recovered", "final", "post_replay")
SLOTS = tuple(f"{stage}.{role}" for stage in BOUNDARIES[:3]
              for role in ("stream", "durable_consumer")) + (
                  "admission.replay_consumer",
                  "post_replay.stream", "post_replay.durable_consumer",
                  "post_replay.replay_consumer")
PAIRS = tuple(combinations(SLOTS, 2))
# These describe two pairs of endpoints, never a simultaneous exchange.
PAIR_CLASSES = ("both_retained", "stream_only_retained", "durable_only_retained",
                "distinct_pair_reversed", "neither_retained")
CLAIMS = ("labels_identify_hosts_across_receipts",
          "leadership_boundaries_are_simultaneous",
          "continuous_election_history_verified",
          "role_exchange_caused_redelivery",
          "independent_trials_verified",
          "availability_slo_verified")


def slots(old, new):
    labels = {}
    for stage in BOUNDARIES[:3]:
        labels[f"{stage}.stream"] = old["stream"][stage]
        labels[f"{stage}.durable_consumer"] = old["consumer"][stage]
    start, end = new["admission"], new["post_replay"]
    labels["admission.replay_consumer"] = None if start is None else start["leader"]
    for role in (*replay.ROLES, "replay_consumer"):
        labels[f"post_replay.{role}"] = None if end is None else end[role]
    return labels


def canonical(labels):
    require(type(labels) is dict and set(labels) == set(SLOTS),
            "invalid role projection slots")
    names = {}
    result = []
    for slot in SLOTS:
        label = labels[slot]
        if label is None:
            result.append(None)
        else:
            replay.label(label)
            if label not in names:
                names[label] = len(names)
            result.append(names[label])
    require(len(names) <= len(replay.NODES), "role projection label budget exceeded")
    return tuple(result)


def pair_class(first, last):
    require(len(first) == len(last) == 2 and
            all(x in replay.NODES for x in (*first, *last)), "invalid role pair")
    a,b = first
    c,d = last
    if a == c and b == d:
        return "both_retained"
    if a == c:
        return "stream_only_retained"
    if b == d:
        return "durable_only_retained"
    if a == d and b == c:
        return "distinct_pair_reversed"
    return "neither_retained"


def stage_pair(labels, stage):
    return tuple(labels[f"{stage}.{r}"] for r in replay.ROLES)


def evidence(paired):
    rows = [row for _,row in paired]
    return {"selection_ordinals": [r["run"] for r in rows],
            "support": cohorts.support(rows)}


def projection(paired, left, right):
    same, different, missing = [], [], []
    for labels, row in paired:
        a,b = labels[left], labels[right]
        if a is None or b is None:
            missing.append((labels,row))
        elif a == b:
            same.append((labels,row))
        else:
            different.append((labels,row))
    # Missing observations are not mismatches. Keep support denominators for
    # delivery and timing explicit, even for empty classes.
    return {"left":left,"right":right,
            "same":evidence(same),"different":evidence(different),
            "not_recorded":evidence(missing)}


def stage_projection(paired, first, last):
    classified = {k:[] for k in PAIR_CLASSES}
    missing = []
    for labels,row in paired:
        a,b = stage_pair(labels,first),stage_pair(labels,last)
        if None in (*a,*b):
            missing.append((labels,row))
        else:
            classified[pair_class(a,b)].append((labels,row))
    return {"from_boundary":first,"to_boundary":last,
            "classes":{k:evidence(v) for k,v in classified.items()},
            "not_recorded":evidence(missing)}


def summarize(old, selected, versions):
    cohorts.validate_rows(old, selected, versions)
    paired = [(slots(a,b),b) for a,b in zip(old,selected)]
    groups = {}
    for labels,row in paired:
        key = canonical(labels)
        groups.setdefault(key,[]).append((labels,row))
    # Fixed slot order and lexicographic canonical codes; -1 is only a sort
    # sentinel for absent observations, never a node identity.
    order = sorted(groups, key=lambda key: tuple(-1 if k is None else k for k in key))
    return {"slot_order":list(SLOTS),
            "receipt_versions_by_selection":versions,
            "selected_count":len(paired),
            "canonical_patterns":[{"labels":list(key),
                "distinct_observed_labels":len(set(key)-{None}),
                **evidence(groups[key])} for key in order],
            "pairwise_projections":[projection(paired,a,b) for a,b in PAIRS],
            "role_pair_boundary_projections":[stage_projection(paired,a,b)
                                               for a,b in combinations(BOUNDARIES,2)],
            "unlisted_patterns_are_unobserved":True,
            "missing_slots_are_not_different_labels":True,
            **dict.fromkeys(CLAIMS,False)}


def count(cell):
    return cell["support"]["selected_count"]


def validate(value, old, replay_report):
    rebuilt = summarize(old["observations_by_selection"],
                        replay_report["observations_by_selection"],
                        replay_report["receipt_versions_by_selection"])
    require(admission.exact_tree(value,rebuilt), "outage role projection mismatch")
    n = rebuilt["selected_count"]
    inventory = list(range(1,n+1))
    patterns = rebuilt["canonical_patterns"]
    require(sorted(i for p in patterns for i in p["selection_ordinals"]) == inventory,
            "outage canonical ordinal inventory mismatch")
    pairwise = {(p["left"],p["right"]):p for p in rebuilt["pairwise_projections"]}
    stages = {(p["from_boundary"],p["to_boundary"]):p
              for p in rebuilt["role_pair_boundary_projections"]}
    for p in pairwise.values():
        require(sorted(i for k in ("same","different","not_recorded")
                       for i in p[k]["selection_ordinals"]) == inventory,
                "outage pair projection ordinal inventory mismatch")
    for p in stages.values():
        require(sorted(i for cell in [*p["classes"].values(),p["not_recorded"]]
                       for i in cell["selection_ordinals"]) == inventory,
                "outage role pair ordinal inventory mismatch")
    # Verify both same-boundary role projections and individual before-to-final
    # path edges against independently reviewed campaign marginals.
    for stage in BOUNDARIES[:3]:
        p = pairwise[f"{stage}.stream",f"{stage}.durable_consumer"]
        require(count(p["same"]) == old["same_named_leader_counts"][stage]
                and count(p["not_recorded"]) == 0,
                "outage same-boundary role projection mismatch")
    for role,oldrole in (("stream","stream"),("durable_consumer","consumer")):
        for first,last in combinations(BOUNDARIES[:3],2):
            p = pairwise[f"{first}.{role}",f"{last}.{role}"]
            expected = sum(row[oldrole][first] == row[oldrole][last]
                           for row in old["observations_by_selection"])
            require(count(p["same"]) == expected and count(p["not_recorded"]) == 0,
                    "outage role path projection mismatch")
        p = pairwise[f"final.{role}",f"post_replay.{role}"]
        expected = replay_report["pre_to_post_named_leader_transitions"][role]
        require(count(p["same"]) == sum(expected[node][node] for node in replay.NODES)
                and count(p["not_recorded"]) == n-replay_report["post_replay_supported_count"],
                "outage final to post role projection mismatch")
    # The replay admission/post equality is not implied by matching its relation
    # to stream and durable. Reconcile with the independent joined cohorts.
    p = pairwise["admission.replay_consumer","post_replay.replay_consumer"]
    joined = replay_report["admission_to_post_relation_cohorts"]
    require(count(p["same"]) == sum(joined[a][b]["unchanged"]["selected_count"]
                                    for a,b in product(replay.RELATIONS,repeat=2))
            and count(p["different"]) == sum(joined[a][b]["changed"]["selected_count"]
                                             for a,b in product(replay.RELATIONS,repeat=2))
            and count(p["not_recorded"]) == n-replay_report["admission_supported_count"],
            "outage admission to post equality projection mismatch")
    # Replay role equality at each boundary independently projects relation
    # cohorts into the exact supported denominator.
    for stage,slot,ref in (
        ("final","admission.replay_consumer","admission_relation_cohorts"),
        ("post_replay","post_replay.replay_consumer","post_replay_relation_cohorts")):
        reference = replay_report[ref]
        for role,only in (("stream","stream_only"),("durable_consumer","durable_only")):
            p = pairwise[f"{stage}.{role}",slot]
            supported = sum(c["selected_count"] for c in reference.values())
            require(count(p["same"]) == reference["both"]["selected_count"]+
                    reference[only]["selected_count"]
                    and count(p["not_recorded"]) == n-supported,
                    "outage replay relation projection mismatch")
    # Pair classes partition supported rows. Project retained same-role counts
    # into their independently built pairwise equality cells.
    for (a,b),p in stages.items():
        for role,cls in (("stream","stream_only_retained"),
                         ("durable_consumer","durable_only_retained")):
            ref = pairwise[f"{a}.{role}",f"{b}.{role}"]
            require(count(p["classes"]["both_retained"])+count(p["classes"][cls])
                    == count(ref["same"]) and count(p["not_recorded"]) == count(ref["not_recorded"]),
                    "outage pair class projection mismatch")
    return rebuilt
