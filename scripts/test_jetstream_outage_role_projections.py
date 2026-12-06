"""Independent raw-receipt oracle for label-invariant topology and projections."""
from copy import deepcopy
from itertools import combinations, permutations, product
import unittest
from unittest.mock import patch

import jetstream_outage_role_projections as topology
import jetstream_outage_index_coverage as coverage
import jetstream_outage_replay_paths as replay
import review_jetstream_cluster_outage as receipt
import review_jetstream_outage_campaign as campaign
import review_jetstream_qualification_index as index
import test_review_jetstream_outage_index as fixture
from test_jetstream_outage_replay_paths import row_for
from test_jetstream_outage_replay_cohorts import with_paths, support

NODES=replay.NODES
FIELD="role_boundary_projections"
SLOTS=topology.SLOTS
STAGES=topology.BOUNDARIES


def values(row):
    stages=(row["before"]["state"],row["after"]["recovered"],row["after"]["final"])
    labels=[stage[r]["leader"] for stage in stages for r in ("stream","consumer")]
    start=receipt.review(row)["replay_admission"]
    labels.append(None if start is None else start["initial_consumer"]["leader"])
    post=row["after"].get("post_replay")
    if row["schema_version"]==1:
        labels.extend([None]*3)
    else:
        labels.extend(post["durable_and_stream"][r]["leader"] for r in ("stream","consumer"))
        labels.append(post["replay_consumer"]["leader"])
    return labels


def pattern(labels):
    seen=[]
    result=[]
    for label in labels:
        if label is None:
            result.append(None)
        else:
            if label not in seen:
                seen.append(label)
            result.append(seen.index(label))
    return tuple(result)


def cell(rows, ids):
    return {"selection_ordinals":ids,"support":support([rows[i-1] for i in ids])}


def classification(a,b):
    equal=(a[0]==b[0],a[1]==b[1])
    if equal==(False,False):
        if a==b[::-1]:
            return "distinct_pair_reversed"
        return "neither_retained"
    return {(True,True):"both_retained",(True,False):"stream_only_retained",
            (False,True):"durable_only_retained"}[equal]


def stage_pair(labels,stage):
    return tuple(labels[SLOTS.index(stage+"."+r)] for r in ("stream","durable_consumer"))


def oracle(rows):
    vectors=[values(r) for r in rows]
    groups={}
    for i,v in enumerate(vectors,1):
        groups.setdefault(pattern(v),[]).append(i)
    sorted_patterns=sorted(groups,key=lambda k:tuple(-1 if x is None else x for x in k))
    pairs=[]
    for a,b in combinations(range(len(SLOTS)),2):
        ids={k:[] for k in ("same","different","not_recorded")}
        for i,v in enumerate(vectors,1):
            k="not_recorded" if None in (v[a],v[b]) else "same" if v[a]==v[b] else "different"
            ids[k].append(i)
        pairs.append({"left":SLOTS[a],"right":SLOTS[b],**{k:cell(rows,v) for k,v in ids.items()}})
    boundaries=[]
    for a,b in combinations(STAGES,2):
        classes={k:[] for k in topology.PAIR_CLASSES}
        missing=[]
        for i,v in enumerate(vectors,1):
            first,last=stage_pair(v,a),stage_pair(v,b)
            if None in (*first,*last):
                missing.append(i)
            else:
                classes[classification(first,last)].append(i)
        boundaries.append({"from_boundary":a,"to_boundary":b,
                           "classes":{k:cell(rows,v) for k,v in classes.items()},
                           "not_recorded":cell(rows,missing)})
    return {"slot_order":list(SLOTS),"receipt_versions_by_selection":[r["schema_version"] for r in rows],
            "selected_count":len(rows),
            "canonical_patterns":[{"labels":list(k),"distinct_observed_labels":len(set(k)-{None}),
                                   **cell(rows,groups[k])} for k in sorted_patterns],
            "pairwise_projections":pairs,"role_pair_boundary_projections":boundaries,
            "unlisted_patterns_are_unobserved":True,"missing_slots_are_not_different_labels":True,
            **dict.fromkeys(topology.CLAIMS,False)}


def report(rows):
    return campaign.summarize(rows)[FIELD]


def get_pair(value,a,b):
    return next(p for p in value["pairwise_projections"] if (p["left"],p["right"])==(a,b))


def get_stage(value,a,b):
    return next(p for p in value["role_pair_boundary_projections"]
                if (p["from_boundary"],p["to_boundary"])==(a,b))


def raw_result(rows):
    summary=campaign.summarize(rows)
    return summary,coverage.summarize(summary)


class PatternTests(unittest.TestCase):
    def test_every_named_pair_combination_classification(self):
        for a,b,c,d in product(NODES,repeat=4):
            with self.subTest(a=a,b=b,c=c,d=d):
                self.assertEqual(topology.pair_class((a,b),(c,d)),classification((a,b),(c,d)))

    def test_canonical_first_appearance_invariant_under_all_permutations(self):
        a,b,c=NODES
        original=(a,a,b,c,b,a,None,c,b,None)
        expected=(0,0,1,2,1,0,None,2,1,None)
        for names in permutations(NODES):
            mapping=dict(zip(NODES,names))
            values=[None if x is None else mapping[x] for x in original]
            self.assertEqual(topology.canonical(dict(zip(SLOTS,values))),expected)

    def test_invalid_slot_fields_and_node_names_refused(self):
        data=dict.fromkeys(SLOTS,NODES[0])
        for value in ({**data,"extra":NODES[0]},dict(list(data.items())[1:]),
                      {**data,SLOTS[0]:"foreign"},{**data,SLOTS[0]:False}):
            with self.subTest(value=value),self.assertRaises(ValueError):
                topology.canonical(value)

    def test_canonical_label_names_are_not_sorted_lexically(self):
        a,b,c=NODES
        labels=dict(zip(SLOTS,(c,b,a,c,b,a,c,b,a,c)))
        self.assertEqual(topology.canonical(labels),(0,1,2,0,1,2,0,1,2,0))

    def test_mixed_versions_match_raw_oracle(self):
        rows=[row_for(1,1),row_for(2,2),row_for(3,3,elapsed=0),row_for(4,3,elapsed=receipt.MAX_NS)]
        summary,verified=raw_result(rows)
        self.assertEqual(summary[FIELD],oracle(rows))
        self.assertEqual(verified[FIELD],oracle(rows))

    def test_equal_topology_under_label_permutation_collapses_pattern(self):
        a,b,c=NODES
        rows=[with_paths(row_for(1,3,pre=(b,c),post=(c,b,a),initial=c),(a,b,b),(a,b,c)),
              with_paths(row_for(2,3,pre=(c,a),post=(a,c,b),initial=a),(b,c,c),(b,c,a))]
        actual=report(rows)
        self.assertEqual(actual,oracle(rows))
        self.assertEqual(len(actual["canonical_patterns"]),1)
        self.assertEqual(actual["canonical_patterns"][0]["selection_ordinals"],[1,2])

    def test_role_reversal_is_not_ordinary_double_change(self):
        a,b,c=NODES
        rows=[row_for(1,3,pre=(a,b),post=(b,a,c)),
              row_for(2,3,pre=(a,b),post=(c,a,b)),
              row_for(3,3,pre=(a,a),post=(b,b,c))]
        p=get_stage(report(rows),"final","post_replay")
        self.assertEqual(p["classes"]["distinct_pair_reversed"]["selection_ordinals"],[1])
        self.assertEqual(p["classes"]["neither_retained"]["selection_ordinals"],[2,3])

    def test_all_five_role_pair_classes(self):
        a,b,c=NODES
        for first,last in product(product(NODES,repeat=2),repeat=2):
            rows=[row_for(i,2,pre=first,post=(*last,c)) for i in (1,2)]
            p=get_stage(report(rows),"final","post_replay")
            self.assertEqual(p["classes"][classification(first,last)]["selection_ordinals"],[1,2])

    def test_all_45_slot_pairs_and_six_boundary_pairs(self):
        result=report([row_for(1,1),row_for(2,3)])
        self.assertEqual([(p["left"],p["right"]) for p in result["pairwise_projections"]],
                         list(combinations(SLOTS,2)))
        self.assertEqual([(p["from_boundary"],p["to_boundary"]) for p in result["role_pair_boundary_projections"]],
                         list(combinations(STAGES,2)))

    def test_legacy_boundaries_missing_not_different(self):
        rows=[row_for(1,1),row_for(2,2),row_for(3,3,initial=NODES[0])]
        p=get_pair(report(rows),"admission.replay_consumer","post_replay.replay_consumer")
        self.assertEqual(p["not_recorded"]["selection_ordinals"],[1,2])
        self.assertEqual(p["not_recorded"]["support"]["creation_elapsed_ns"]["count"],0)
        self.assertEqual(len(p["same"]["selection_ordinals"])+len(p["different"]["selection_ordinals"]),1)

    def test_legacy_post_boundary_is_unavailable_for_role_pairs(self):
        rows=[row_for(1,1),row_for(2,2)]
        result=report(rows)
        for stage in STAGES[:-1]:
            p=get_stage(result,stage,"post_replay")
            self.assertEqual(p["not_recorded"]["selection_ordinals"],[1])

    def test_zero_creation_observation_not_empty(self):
        rows=[row_for(1,1),row_for(2,3,elapsed=0)]
        p=get_pair(report(rows),"admission.replay_consumer","post_replay.replay_consumer")
        observed=next(p[k] for k in ("same","different") if p[k]["selection_ordinals"])
        self.assertEqual(observed["support"]["creation_elapsed_ns"],
                         {"count":1,"sum":0,"sum_squared":0,"minimum":0,"maximum":0})
        self.assertIsNone(p["not_recorded"]["support"]["creation_elapsed_ns"]["minimum"])

    def test_exact_support_extrema_and_moments(self):
        rows=[row_for(i,3,elapsed=t,dispatch=t,delivery=d) for i,t,d in
              ((1,0,2),(2,receipt.MAX_NS,20),(3,7,3),(4,10,2))]
        v=report(rows)
        self.assertEqual(v,oracle(rows))
        for p in v["pairwise_projections"]:
            cells=[p[k]["support"]["creation_elapsed_ns"] for k in ("same","different","not_recorded")]
            self.assertEqual(sum(c["sum_squared"] for c in cells),receipt.MAX_NS**2+149)

    def test_exact_ordinal_partition_in_every_projection(self):
        rows=[row_for(i,v) for i,v in enumerate((1,2,3,3),1)]
        result=report(rows)
        self.assertEqual(sorted(i for p in result["canonical_patterns"] for i in p["selection_ordinals"]),[1,2,3,4])
        for p in result["pairwise_projections"]:
            self.assertEqual(sorted(i for k in ("same","different","not_recorded")
                                    for i in p[k]["selection_ordinals"]),[1,2,3,4])
        for p in result["role_pair_boundary_projections"]:
            self.assertEqual(sorted(i for c in [*p["classes"].values(),p["not_recorded"]]
                                    for i in c["selection_ordinals"]),[1,2,3,4])

    def test_selection_reorder_is_not_execution_history(self):
        rows=[row_for(1,1),row_for(2,3,elapsed=17),row_for(3,2)]
        self.assertEqual(report(rows[::-1]),oracle(rows[::-1]))
        self.assertTrue(all(report(rows)[k] is False for k in topology.CLAIMS))


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.rows=[row_for(1,1),row_for(2,3,elapsed=0,delivery=20)]
        self.summary,self.verified=raw_result(self.rows)

    def test_strict_reconstruction_rejects_mutations(self):
        for mutate in (
            lambda v:v.update(selected_count=True),
            lambda v:v.update(extra=False),
            lambda v:v["slot_order"].reverse(),
            lambda v:v["canonical_patterns"][0]["labels"].__setitem__(0,False),
            lambda v:v["canonical_patterns"][0]["selection_ordinals"].append(2),
            lambda v:v["pairwise_projections"][0]["same"]["support"].update(selected_count=99),
            lambda v:v["pairwise_projections"][0]["not_recorded"]["support"]["creation_elapsed_ns"].update(minimum=0),
            lambda v:v["role_pair_boundary_projections"].reverse(),
            lambda v:v.update(missing_slots_are_not_different_labels=1),
        ):
            modified=deepcopy(self.summary)
            mutate(modified[FIELD])
            with self.subTest(mutate=mutate),self.assertRaisesRegex(ValueError,"role projection mismatch"):
                coverage.summarize(modified)

    def test_all_negative_claims_must_be_exact_false(self):
        for claim,bad in product(topology.CLAIMS,(True,0,None)):
            modified=deepcopy(self.summary)
            modified[FIELD][claim]=bad
            with self.subTest(claim=claim,bad=bad),self.assertRaises(ValueError):
                coverage.summarize(modified)

    def test_independent_same_boundary_counts_reconciled(self):
        old=deepcopy(self.verified["receipt_local_coverage"])
        old["same_named_leader_counts"]["before"]+=1
        with self.assertRaisesRegex(ValueError,"same-boundary"):
            topology.validate(self.verified[FIELD],old,self.verified["replay_path_coverage"])

    def test_independent_final_to_post_matrix_reconciled(self):
        new=deepcopy(self.verified["replay_path_coverage"])
        new["pre_to_post_named_leader_transitions"]["stream"][NODES[0]][NODES[0]]+=1
        with self.assertRaisesRegex(ValueError,"final to post"):
            topology.validate(self.verified[FIELD],self.verified["receipt_local_coverage"],new)

    def test_independent_admission_post_relation_reconciled(self):
        new=deepcopy(self.verified["replay_path_coverage"])
        new["admission_to_post_relation_cohorts"]["both"]["both"]["unchanged"]["selected_count"]+=1
        with self.assertRaisesRegex(ValueError,"admission to post"):
            topology.validate(self.verified[FIELD],self.verified["receipt_local_coverage"],new)

    def test_independent_replay_relation_count_reconciled(self):
        new=deepcopy(self.verified["replay_path_coverage"])
        new["post_replay_relation_cohorts"]["both"]["selected_count"]+=1
        with self.assertRaisesRegex(ValueError,"replay relation"):
            topology.validate(self.verified[FIELD],self.verified["receipt_local_coverage"],new)

    def test_ordinal_join_rejects_different_final_label(self):
        new=deepcopy(self.summary["replay_path_coverage"]["observations_by_selection"])
        original=new[0]["pre_replay"]["stream"]
        new[0]["pre_replay"]["stream"]=next(n for n in NODES if n!=original)
        with self.assertRaisesRegex(ValueError,"ordinal join"):
            topology.summarize(self.summary["receipt_local_observations"],new,[1,3])

    def test_selected_index_retains_exact_pattern_projection(self):
        f=fixture.V2Tests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        f.rows=self.rows
        result=index.selected(f.root,f.publish())
        self.assertEqual(result["recorded_coverage"]["outage_campaign"][FIELD],oracle(self.rows))

    def test_selected_index_rejects_tampered_canonical_pattern(self):
        f=fixture.V2Tests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        f.rows=self.rows
        digest=f.publish()
        original=campaign.summarize
        def altered(rows):
            v=original(rows)
            v[FIELD]["canonical_patterns"][0]["labels"][0]=2
            return v
        with patch.object(campaign,"summarize",altered),self.assertRaises(ValueError):
            index.selected(f.root,digest)


if __name__=="__main__":
    unittest.main()
