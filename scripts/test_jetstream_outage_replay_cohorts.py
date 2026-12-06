"""Independent oracle for ordinal-bound mixed-version outage/replay cohorts."""
from collections import defaultdict
from copy import deepcopy
from itertools import product
import unittest
from unittest.mock import patch

import jetstream_outage_replay_cohorts as cohorts
import jetstream_outage_index_coverage as coverage
import jetstream_outage_replay_paths as replay
import review_jetstream_cluster_outage as receipt
import review_jetstream_outage_campaign as campaign
import review_jetstream_qualification_index as index
import test_review_jetstream_outage_index as selected
from test_jetstream_outage_replay_paths import row_for
from test_jetstream_outage_post_replay import cluster

FIELD = "replay_outage_cohorts"
NODES = replay.NODES
CLASSES = cohorts.CLASSES
MISSING = cohorts.MISSING
CHANGES = cohorts.CHANGES


def path_class(labels):
    a,b,c = labels
    if a==b:
        return "unchanged" if b==c else "final_change_only"
    if b==c:
        return "recovery_change_only"
    return "returned_to_initial" if a==c else "three_distinct"


def change(a,b):
    return "unchanged" if a==b else "changed"


def relation(l,a,b):
    return {(True,True):"both",(True,False):"stream_only",
            (False,True):"durable_only",(False,False):"neither"}[l==a,l==b]


def classify(row):
    old = [row["before"]["state"],row["after"]["recovered"],row["after"]["final"]]
    s,d = [path_class(tuple(boundary[role]["leader"] for boundary in old))
           for role in ("stream","consumer")]
    v = row["schema_version"]
    if v==1:
        return (s,d,MISSING,MISSING,MISSING,MISSING,MISSING)
    post = row["after"]["post_replay"]
    new = post["durable_and_stream"]
    a,b = (old[-1][role]["leader"] for role in ("stream","consumer"))
    c,e = (new[role]["leader"] for role in ("stream","consumer"))
    replay_label = post["replay_consumer"]["leader"]
    end = relation(replay_label,c,e)
    if v==2:
        return (s,d,change(a,c),change(b,e),MISSING,end,MISSING)
    start = receipt.review(row)["replay_admission"]["initial_consumer"]["leader"]
    return (s,d,change(a,c),change(b,e),relation(start,a,b),end,change(start,replay_label))


def stats(values):
    return {"count":len(values),"sum":sum(values),"sum_squared":sum(x*x for x in values),
            "minimum":min(values,default=None),"maximum":max(values,default=None)}


def support(rows):
    return {
        "selected_count":len(rows),
        "receipt_versions":{str(v):sum(r["schema_version"]==v for r in rows) for v in (1,2,3)},
        "redelivery_attempt_counts":{str(n):sum(r["after"]["redelivered"]["deliveries"]==n for r in rows)
                                     for n in range(2,21)},
        "quiescent_ns":stats([r["quiescent_ns"] for r in rows]),
        "signal_dispatch_ns":stats([r["outage"]["signal_dispatch_ns"] for r in rows]),
        "creation_elapsed_ns":stats([receipt.review(r)["replay_admission"]["creation_elapsed_ns"]
                                     for r in rows if r["schema_version"]==3]),
    }


KEYS = ("stream_outage_path","durable_outage_path","stream_final_to_post",
        "durable_final_to_post","replay_admission_relation","post_replay_relation",
        "replay_admission_to_post")


def oracle(rows):
    keys = [classify(r) for r in rows]
    grouped = defaultdict(list)
    for i,key in enumerate(keys,1):
        grouped[key].append(i)
    rank = [CLASSES,CLASSES,(*CHANGES,MISSING),(*CHANGES,MISSING),
            (*replay.RELATIONS,MISSING),(*replay.RELATIONS,MISSING),(*CHANGES,MISSING)]
    ordered = sorted(grouped,key=lambda k:tuple(values.index(v) for values,v in zip(rank,k)))
    return {
        "receipt_versions_by_selection":[r["schema_version"] for r in rows],
        "total":support(rows),
        "by_outage_path_class_pair":{
            a:{b:support([r for r,k in zip(rows,keys) if k[:2]==(a,b)]) for b in CLASSES}
            for a in CLASSES},
        "by_final_to_post_role_change_pair":{
            a:{b:support([r for r,k in zip(rows,keys) if k[2:4]==(a,b)]) for b in CHANGES}
            for a in CHANGES},
        "post_replay_supported_count":sum(r["schema_version"]>=2 for r in rows),
        "replay_admission_supported_count":sum(r["schema_version"]==3 for r in rows),
        "observed_joint_cells":[{
            **dict(zip(KEYS,key)), "selection_ordinals":grouped[key],
            "support":support([rows[i-1] for i in grouped[key]]),
        } for key in ordered],
        "missing_boundary_class":MISSING,
        "unlisted_joint_cells_are_unobserved":True,
        **dict.fromkeys(cohorts.CLAIMS,False),
    }


def result(rows):
    return campaign.summarize(rows)[FIELD]


def with_paths(row,stream,durable):
    for boundary,a,b in zip((row["before"]["state"],row["after"]["recovered"],
                             row["after"]["final"]),stream,durable):
        boundary["stream"].update(cluster(a))
        boundary["consumer"].update(cluster(b))
    return row


def representatives():
    a,b,c=NODES
    return ((a,a,a),(a,b,b),(a,a,b),(a,b,a),(a,b,c))


class CohortTests(unittest.TestCase):
    def test_mixed_versions_exact_oracle(self):
        rows=[row_for(1,1),row_for(2,3,elapsed=0,delivery=20),
              row_for(3,2,dispatch=0),row_for(4,3,elapsed=receipt.MAX_NS)]
        self.assertEqual(result(rows),oracle(rows))
        self.assertEqual(coverage.summarize(campaign.summarize(rows))[FIELD],oracle(rows))

    def test_every_outage_class_pair(self):
        for s,d in product(representatives(),repeat=2):
            rows=[with_paths(row_for(i),s,d) for i in (1,2)]
            with self.subTest(s=s,d=d):
                self.assertEqual(result(rows),oracle(rows))
                value=result(rows)
                self.assertEqual(len(value["observed_joint_cells"]),1)
                self.assertEqual(value["observed_joint_cells"][0]["selection_ordinals"],[1,2])

    def test_all_final_to_post_role_change_pairs(self):
        a,b,c=NODES
        for x,y in product((a,b),repeat=2):
            rows=[row_for(i,pre=(a,a),post=(x,y,c)) for i in (1,2)]
            value=result(rows)
            self.assertEqual(value,oracle(rows))
            self.assertEqual(value["by_final_to_post_role_change_pair"][change(a,x)][change(a,y)]["selected_count"],2)

    def test_all_replay_relation_pairs_and_endpoint_changes(self):
        a,b,c=NODES
        for x,y,z in product((a,b,c),repeat=3):
            rows=[row_for(i,pre=(a,b),post=(x,y,z),initial=c) for i in (1,2)]
            self.assertEqual(result(rows),oracle(rows))

    def test_legacy_no_invented_replay_observations(self):
        value=result([row_for(1,1),row_for(2,1)])
        self.assertEqual(value["post_replay_supported_count"],0)
        self.assertEqual(value["replay_admission_supported_count"],0)
        for cell in value["observed_joint_cells"]:
            self.assertTrue(all(cell[k]==MISSING for k in KEYS[2:]))
            self.assertEqual(cell["support"]["creation_elapsed_ns"],stats([]))
        for a,b in product(CHANGES,repeat=2):
            self.assertEqual(value["by_final_to_post_role_change_pair"][a][b],support([]))

    def test_version_two_post_boundary_is_not_missing_or_unchanged_admission(self):
        value=result([row_for(1,2),row_for(2,2)])
        self.assertEqual(value["post_replay_supported_count"],2)
        for cell in value["observed_joint_cells"]:
            self.assertIn(cell["stream_final_to_post"],CHANGES)
            self.assertIn(cell["post_replay_relation"],replay.RELATIONS)
            self.assertEqual(cell["replay_admission_relation"],MISSING)
            self.assertEqual(cell["replay_admission_to_post"],MISSING)

    def test_zero_creation_is_real_support_not_empty(self):
        value=result([row_for(1,1),row_for(2,3,elapsed=0)])
        self.assertEqual(value["total"]["creation_elapsed_ns"],stats([0]))
        for cell in value["observed_joint_cells"]:
            if cell["selection_ordinals"]==[1]:
                self.assertEqual(cell["support"]["creation_elapsed_ns"],stats([]))
            else:
                self.assertEqual(cell["support"]["creation_elapsed_ns"],stats([0]))

    def test_moments_exact_at_bounds_and_nonadditive_extrema(self):
        rows=[row_for(i,elapsed=e,delivery=d,dispatch=e) for i,e,d in
              ((1,0,2),(2,receipt.MAX_NS,20),(3,7,3),(4,5,2))]
        value=result(rows)
        self.assertEqual(value["total"],support(rows))
        for field in ("quiescent_ns","signal_dispatch_ns","creation_elapsed_ns"):
            total=value["total"][field]
            parts=[c["support"][field] for c in value["observed_joint_cells"]]
            for k in ("count","sum","sum_squared"):
                self.assertEqual(total[k],sum(p[k] for p in parts))
            self.assertEqual(total["minimum"],min(p["minimum"] for p in parts if p["count"]))
            self.assertEqual(total["maximum"],max(p["maximum"] for p in parts if p["count"]))

    def test_selection_ordinals_partition_exactly_once(self):
        rows=[row_for(i,v,initial=NODES[i%3]) for i,v in enumerate((3,1,2,3),1)]
        value=result(rows)
        ordinals=[n for cell in value["observed_joint_cells"] for n in cell["selection_ordinals"]]
        self.assertEqual(sorted(ordinals),[1,2,3,4])
        self.assertLessEqual(len(value["observed_joint_cells"]),4)

    def test_reorder_selection_does_not_create_execution_history(self):
        rows=[row_for(1,1),row_for(2,3,elapsed=10)]
        a,b=result(rows),result(rows[::-1])
        for k in ("total","by_outage_path_class_pair","by_final_to_post_role_change_pair"):
            self.assertEqual(a[k],b[k])
        self.assertFalse(a["selection_is_execution_order"])
        self.assertEqual(b,oracle(rows[::-1]))


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.rows=[row_for(1,1),row_for(2,3,elapsed=0,delivery=20)]
        self.summary=campaign.summarize(self.rows)

    def test_strict_tree_refuses_bool_aliases_unknown_fields_and_tampering(self):
        for mutate in (
            lambda v:v.update(post_replay_supported_count=True),
            lambda v:v.update(unlisted_joint_cells_are_unobserved=1),
            lambda v:v.update(unknown=0),
            lambda v:v["total"]["receipt_versions"].update({"1":True}),
            lambda v:v["total"]["creation_elapsed_ns"].update(minimum=False),
            lambda v:v["total"]["signal_dispatch_ns"].update(sum_squared=0),
            lambda v:v["observed_joint_cells"][0]["selection_ordinals"].append(2),
            lambda v:v["observed_joint_cells"].reverse(),
            lambda v:v["observed_joint_cells"][0].update(stream_outage_path="other"),
            lambda v:v["by_outage_path_class_pair"][CLASSES[0]][CLASSES[0]].update(selected_count=99),
        ):
            tampered=deepcopy(self.summary)
            mutate(tampered[FIELD])
            with self.subTest(mutate=mutate),self.assertRaises(ValueError):
                coverage.summarize(tampered)

    def test_every_claim_must_be_exact_false(self):
        for claim,bad in product(cohorts.CLAIMS,(True,0,None)):
            altered=deepcopy(self.summary)
            altered[FIELD][claim]=bad
            with self.subTest(claim=claim,bad=bad),self.assertRaises(ValueError):
                coverage.summarize(altered)

    def test_independent_ordinal_join_refuses_changed_fields(self):
        old=self.summary["receipt_local_observations"]
        replay_report=self.summary["replay_path_coverage"]
        for key in ("run","delivery_count","quiescent_ns","signal_dispatch_ns"):
            altered=deepcopy(replay_report["observations_by_selection"])
            altered[0][key]+=1
            with self.subTest(key=key),self.assertRaises(ValueError):
                cohorts.summarize(old,altered,[1,3])

    def test_independent_join_refuses_mismatched_final_label(self):
        old=self.summary["receipt_local_observations"]
        replay_report=self.summary["replay_path_coverage"]
        for role in replay.ROLES:
            altered=deepcopy(replay_report["observations_by_selection"])
            current=altered[0]["pre_replay"][role]
            altered[0]["pre_replay"][role]=next(n for n in NODES if n!=current)
            with self.subTest(role=role),self.assertRaisesRegex(ValueError,"ordinal join"):
                cohorts.summarize(old,altered,[1,3])

    def test_independent_inventory_refuses_bad_versions_and_row_counts(self):
        old=self.summary["receipt_local_observations"]
        new=self.summary["replay_path_coverage"]["observations_by_selection"]
        for versions in ([1],[1,2],[True,3],[1,4],[1,3,3]):
            with self.subTest(versions=versions),self.assertRaises(ValueError):
                cohorts.summarize(old,new,versions)

    def test_self_consistent_wrong_outage_path_rejected(self):
        old=deepcopy(self.summary["receipt_local_observations"])
        new=self.summary["replay_path_coverage"]
        current=old[0]["stream"]["before"]
        old[0]["stream"]["before"]=next(n for n in NODES if n!=current)
        modified=deepcopy(self.summary)
        modified[FIELD]=cohorts.summarize(old,new["observations_by_selection"],[1,3])
        with self.assertRaisesRegex(ValueError,"joint cohort mismatch"):
            coverage.summarize(modified)

    def test_projection_checks_independent_class_counts_and_role_changes(self):
        verified=coverage.summarize(self.summary)
        value=verified[FIELD]
        old=deepcopy(verified["receipt_local_coverage"])
        old["path_class_pairs"][CLASSES[0]][CLASSES[0]]+=1
        with self.assertRaisesRegex(ValueError,"class pair mismatch"):
            cohorts.validate(value,old,verified["replay_path_coverage"])
        new=deepcopy(verified["replay_path_coverage"])
        new["pre_to_post_named_leader_transitions"]["stream"][NODES[0]][NODES[0]]+=1
        with self.assertRaisesRegex(ValueError,"role change projection"):
            cohorts.validate(value,verified["receipt_local_coverage"],new)

    def test_selected_index_has_same_bounded_cohorts(self):
        fixture=selected.V2Tests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.rows=self.rows
        result=index.selected(fixture.root,fixture.publish())
        actual=result["recorded_coverage"]["outage_campaign"][FIELD]
        self.assertEqual(actual,oracle(self.rows))
        self.assertFalse(actual["availability_slo_verified"])
        self.assertFalse(result["outage_campaign_independent_trials_verified"])

    def test_selected_index_rejects_cohort_mutation(self):
        fixture=selected.V2Tests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.rows=self.rows
        digest=fixture.publish()
        original=campaign.summarize
        def changed(rows):
            value=original(rows)
            value[FIELD]["total"]["creation_elapsed_ns"]["sum"]=1234
            return value
        with patch.object(campaign,"summarize",changed),self.assertRaisesRegex(ValueError,"joint cohort"):
            index.selected(fixture.root,digest)


if __name__=="__main__":
    unittest.main()
