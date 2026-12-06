"""Versioned post-replay boundaries and selected campaign coverage."""
from copy import deepcopy
import hashlib
import itertools
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import qualify_jetstream_cluster_outage as drill
import review_jetstream_cluster_outage as review
import review_jetstream_outage_campaign as campaign
import jetstream_outage_post_replay as post
import jetstream_outage_index_coverage as index_coverage
import review_jetstream_qualification_index as index
import review_jetstream_recovery_suite as suite
import test_review_jetstream_outage_index as index_fixture
import test_review_jetstream_recovery_suite as suite_fixture
from test_jetstream_cluster_outage import receipt, state, message
from test_jetstream_outage_campaign import distinct_receipt

NODES = drill.NODES


def cluster(leader):
    return {"leader":leader,"followers":sorted(set(NODES)-{leader})}


def v2(n=1, labels=NODES):
    row=distinct_receipt(n)
    row["schema_version"]=2
    boundary=state(4,4,0)
    boundary["stream"]=cluster(labels[0])
    boundary["consumer"].update(cluster(labels[1]))
    row["after"]["post_replay"]={
        "durable_consumer_empty_fetch":True,
        "replay_consumer_empty_fetch":True,
        "durable_and_stream":boundary,
        "replay_consumer":{**cluster(labels[2]),"ack_floor":4,"ack_pending":0,"unconsumed":0},
    }
    return row


class VersionTests(unittest.TestCase):
    def test_legacy_receipt_does_not_invent_post_replay_evidence(self):
        result=review.review(receipt())
        self.assertEqual(result["receipt_schema_version"],1)
        self.assertFalse(result["recorded_post_replay_boundary_verified"])
        self.assertIsNone(result["post_replay"])
        self.assertTrue(result["recorded_cluster_and_cursor_boundaries_verified"])

    def test_version_two_keeps_exact_separate_consumer_states(self):
        row=v2()
        result=review.review(row)
        self.assertEqual(result["receipt_schema_version"],2)
        self.assertTrue(result["recorded_post_replay_boundary_verified"])
        self.assertEqual(result["post_replay"],row["after"]["post_replay"])
        self.assertNotEqual(result["post_replay"]["replay_consumer"],
                            result["post_replay"]["durable_and_stream"]["consumer"])
        self.assertFalse(result["independent_execution_verified"])
        self.assertTrue(all(result[k] is False for k in drill.CLAIMS))

    def test_version_and_field_inventory_cannot_be_downgraded(self):
        for version in (0,4,True,2.0,"2"):
            row=v2()
            row["schema_version"]=version
            with self.subTest(version=version),self.assertRaises(ValueError):
                review.review(row)
        row=v2()
        row["schema_version"]=1
        with self.assertRaises(ValueError):
            review.review(row)
        row=receipt()
        row["schema_version"]=2
        with self.assertRaises(ValueError):
            review.review(row)

    def test_missing_or_extra_post_replay_fields_refused(self):
        for field in v2()["after"]["post_replay"]:
            row=v2()
            del row["after"]["post_replay"][field]
            with self.subTest(field=field),self.assertRaises(ValueError):
                review.review(row)
        row=v2()
        row["after"]["post_replay"]["independent_execution_verified"]=True
        with self.assertRaises(ValueError):
            review.review(row)

    def test_both_empty_checks_must_be_exact_true(self):
        for field in ("durable_consumer_empty_fetch","replay_consumer_empty_fetch"):
            for value in (False,1,None,"true"):
                row=v2()
                row["after"]["post_replay"][field]=value
                with self.subTest(field=field,value=value),self.assertRaises(ValueError):
                    review.review(row)

    def test_every_post_replay_cursor_and_stream_boundary(self):
        for field,value in (("ack_floor",3),("ack_floor",True),("ack_pending",1),
                            ("unconsumed",1),("unconsumed",False)):
            for role in ("replay_consumer","durable_consumer"):
                row=v2()
                p=row["after"]["post_replay"]
                target=p["replay_consumer"] if role=="replay_consumer" else p["durable_and_stream"]["consumer"]
                target[field]=value
                with self.subTest(role=role,field=field),self.assertRaises(ValueError):
                    review.review(row)
        for field,value in (("messages",3),("first_sequence",2),("last_sequence",5)):
            row=v2()
            row["after"]["post_replay"]["durable_and_stream"][field]=value
            with self.assertRaises(ValueError):
                review.review(row)

    def test_every_replica_role_requires_exact_current_membership(self):
        for role in post.ROLES:
            for field,value in (("leader","unknown"),("followers",[]),
                                ("followers",[NODES[0],NODES[0]])):
                row=v2()
                p=row["after"]["post_replay"]
                target=(p["replay_consumer"] if role=="replay_consumer" else
                        p["durable_and_stream"]["consumer" if role=="durable_consumer" else role])
                target[field]=value
                with self.subTest(role=role,field=field),self.assertRaises(ValueError):
                    review.review(row)

    def test_replay_leadership_may_differ_from_pre_replay_leadership(self):
        for labels in itertools.product(NODES,repeat=3):
            row=v2(labels=labels)
            self.assertEqual(post.leaders(review.review(row)["post_replay"]),labels)

    def test_digest_selected_version_two_and_tampered_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/"outage.json"
            raw=json.dumps(v2(),sort_keys=True).encode()
            path.write_bytes(raw)
            digest=hashlib.sha256(raw).hexdigest()
            result=review.selected(directory,digest)
            self.assertTrue(result["recorded_post_replay_boundary_verified"])
            path.write_bytes(raw+b" ")
            with self.assertRaises(ValueError):
                review.selected(directory,digest)


class CampaignTests(unittest.TestCase):
    def test_all_legacy_explicitly_missing(self):
        rows=[distinct_receipt(1),distinct_receipt(2)]
        result=campaign.summarize(rows)
        c=result["post_replay_coverage"]
        self.assertEqual(c["receipt_versions_by_selection"],[1,1])
        self.assertEqual(c["selected_post_replay_observations"],[])
        self.assertEqual(c["recorded_post_replay_boundary_count"],0)
        self.assertEqual(c["legacy_receipts_without_post_replay_boundary"],2)
        self.assertTrue(all(r["count"]==0 for r in c["joint_named_leader_counts"]))
        self.assertIn("legacy_receipts_without_post_replay_boundary",
                      index_coverage.summarize(result)["selected_contract_coverage_gaps"])

    def test_mixed_version_selection_positions_not_renumbered(self):
        rows=[distinct_receipt(1),v2(2),distinct_receipt(3),v2(4,(NODES[1],)*3)]
        result=campaign.summarize(rows)
        c=result["post_replay_coverage"]
        self.assertEqual(c["receipt_versions_by_selection"],[1,2,1,2])
        self.assertEqual([r["run"] for r in c["selected_post_replay_observations"]],[2,4])
        self.assertEqual(c["recorded_post_replay_boundary_count"],2)
        self.assertEqual(c["legacy_receipts_without_post_replay_boundary"],2)
        self.assertEqual(c["named_leader_agreement_counts"]["all_same"],1)
        self.assertEqual(c["named_leader_agreement_counts"]["all_distinct"],1)
        self.assertEqual(index_coverage.summarize(result)["post_replay_coverage"],c)

    def test_each_named_leader_triple_and_agreement_class(self):
        for labels in itertools.product(NODES,repeat=3):
            c=post.collect([v2(1,labels),v2(2,labels)])
            for row in c["joint_named_leader_counts"]:
                key=tuple(row[r] for r in post.ROLES)
                self.assertEqual(row["count"],2 if key==labels else 0)
            for r,label in zip(post.ROLES,labels):
                self.assertEqual(c["named_leader_counts"][r],
                                 {node:2 if node==label else 0 for node in NODES})
            a,b,d=labels
            expected=("all_same" if a==b==d else "stream_durable_only" if a==b else
                      "stream_replay_only" if a==d else "durable_replay_only" if b==d else "all_distinct")
            self.assertEqual(c["named_leader_agreement_counts"][expected],2)
            self.assertEqual(sum(c["named_leader_agreement_counts"].values()),2)

    def test_all_v2_removes_only_post_replay_gap(self):
        result=index_coverage.summarize(campaign.summarize([v2(1),v2(2)]))
        self.assertNotIn("legacy_receipts_without_post_replay_boundary",
                         result["selected_contract_coverage_gaps"])
        self.assertTrue(result["selected_contract_coverage_gaps"])
        self.assertTrue(all(result["post_replay_coverage"][k] is False for k in post.CLAIMS))

    def test_aggregate_mutations_and_bool_aliases_refused(self):
        original=post.collect([v2(1),distinct_receipt(2)])
        for mutate in (
            lambda c:c.update(recorded_post_replay_boundary_count=True),
            lambda c:c.update(legacy_receipts_without_post_replay_boundary=False),
            lambda c:c.update(unknown=0),
            lambda c:c["receipt_versions_by_selection"].__setitem__(0,True),
            lambda c:c["selected_post_replay_observations"][0].update(run=True),
            lambda c:c["selected_post_replay_observations"][0].update(run=2),
            lambda c:c["named_leader_counts"]["stream"].update({"node-0":True}),
            lambda c:c["named_leader_agreement_counts"].update(all_distinct=0),
            lambda c:c["joint_named_leader_counts"][0].update(count=False),
            lambda c:c.update(post_replay_observations_are_atomic=True),
            lambda c:c["selected_post_replay_observations"][0]["named_leaders"].update(stream="other"),
        ):
            changed=deepcopy(original)
            mutate(changed)
            with self.subTest(mutation=mutate),self.assertRaises(ValueError):
                post.validate(changed,2)

    def test_selection_position_inventory_refuses_duplicates(self):
        selected=post.collect([v2(1),v2(2)])["selected_post_replay_observations"]
        for rows in ([selected[0],selected[0]],selected[::-1],selected[:1]):
            with self.assertRaises(ValueError):
                post.summarize_rows([2,2],rows)

    def test_campaign_count_must_match_outer_summary(self):
        c=post.collect([v2(1),v2(2)])
        with self.assertRaises(ValueError):
            post.validate(c,3)


class SelectedTests(unittest.TestCase):
    def test_pinned_mixed_campaign_index_preserves_exact_selection(self):
        fixture=index_fixture.V2Tests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.rows=[v2(1),distinct_receipt(2)]
        result=fixture.read()
        c=result["recorded_coverage"]["outage_campaign"]["post_replay_coverage"]
        self.assertEqual(c["receipt_versions_by_selection"],[2,1])
        self.assertEqual(c["selected_post_replay_observations"][0]["run"],1)
        self.assertEqual(result["selected_file_count"],17)
        self.assertFalse(result["deployment_authorized"])
        expected=fixture.publish()
        path=fixture.directory/"run-1.json"
        raw=path.read_bytes()
        path.write_bytes(raw+b" ")
        with self.assertRaises(ValueError):
            index.selected(fixture.root,expected)

    def test_legacy_and_v2_single_suite_receipts_distinguished(self):
        fixture=suite_fixture.SelectedSuite()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        legacy=suite.selected(fixture.root,fixture.write())
        self.assertFalse(legacy["recorded_coverage"]["recorded_complete_outage_post_replay_boundary"])
        fixture.values["outage"]=v2()
        modern=suite.selected(fixture.root,fixture.write())
        self.assertTrue(modern["recorded_coverage"]["recorded_complete_outage_post_replay_boundary"])
        self.assertEqual(modern["recorded_observations"]["outage"]["receipt_schema_version"],2)
        self.assertEqual(modern["recorded_observations"]["outage"]["post_replay"],v2()["after"]["post_replay"])


class LiveBoundaryTests(unittest.IsolatedAsyncioTestCase):
    def setup_mocks(self):
        durable=object()
        replay=object()
        js=SimpleNamespace(pull_subscribe_bind=AsyncMock(side_effect=[durable,replay]),
                           add_consumer=AsyncMock(),consumer_info=AsyncMock())
        events=[]
        async def snapshot(_js,*args):
            events.append(("snapshot",args))
            return state(args[0],args[1],args[2])
        async def publish(_js,seq,duplicate=False):
            events.append(("publish",seq,duplicate))
            return {"sequence":seq,"duplicate":duplicate}
        async def fetch(sub,seq,consumer,redelivered=False):
            events.append(("fetch",consumer,seq))
            self.assertIs(sub,durable if consumer==drill.DURABLE else replay)
            return SimpleNamespace(ack_sync=AsyncMock()),message(seq,2 if redelivered else 1)
        async def empty(sub):
            events.append(("empty",drill.DURABLE if sub is durable else drill.REPLAY))
        info=SimpleNamespace(name=drill.REPLAY,stream_name=drill.STREAM,
                             config=drill.consumer_config(drill.REPLAY),
                             cluster=SimpleNamespace(leader=NODES[2],replicas=[
                                 SimpleNamespace(name=n,current=True,offline=False) for n in NODES[:2]]),
                             ack_floor=SimpleNamespace(stream_seq=4),num_ack_pending=0,num_pending=0)
        async def observe(label,operation,predicate):
            events.append(("observe",label))
            self.assertTrue(predicate(info))
            return info
        return js,events,{"snapshot":snapshot,"publish":publish,"fetch":fetch,
                          "empty":empty,"observe":observe,"admit_replay":AsyncMock(return_value={})}

    async def execute(self,js,mocks):
        with patch.multiple(drill,**mocks):
            return await drill.after_outage(js)

    async def test_exact_replay_cursor_and_post_replay_observation_order(self):
        js,events,mocks=self.setup_mocks()
        result=await self.execute(js,mocks)
        self.assertEqual(events[-4:],[
            ("empty",drill.REPLAY),("observe","fully replicated replay cursor"),
            ("snapshot",(4,4,0,0)),("empty",drill.DURABLE)])
        self.assertEqual(events.count(("snapshot",(4,4,0,0))),2)
        self.assertEqual(events.count(("empty",drill.DURABLE)),2)
        self.assertEqual(result["post_replay"],v2()["after"]["post_replay"])
        row=receipt()
        result.pop("replay_admission")
        row.update(schema_version=2,after=result)
        self.assertTrue(review.review(row)["recorded_post_replay_boundary_verified"])

    async def test_each_new_boundary_failure_prevents_receipt(self):
        for target in ("observe","snapshot","empty"):
            js,events,mocks=self.setup_mocks()
            original=mocks[target]
            calls=0
            async def fail(*args,**kwargs):
                nonlocal calls
                calls+=1
                limit={"observe":1,"snapshot":3,"empty":3}[target]
                if calls==limit:
                    raise ValueError("injected post-replay boundary failure")
                return await original(*args,**kwargs)
            mocks[target]=fail
            with self.subTest(target=target),self.assertRaisesRegex(ValueError,"injected"):
                await self.execute(js,mocks)
            self.assertEqual(calls,{"observe":1,"snapshot":3,"empty":3}[target])

    async def test_empty_replay_pull_refusal_not_recorded_as_success(self):
        js,events,mocks=self.setup_mocks()
        original=mocks["empty"]
        calls=0
        async def fail(sub):
            nonlocal calls
            calls+=1
            if calls==2:
                raise ValueError("unexpected replay delivery")
            await original(sub)
        mocks["empty"]=fail
        with self.assertRaisesRegex(ValueError,"unexpected replay delivery"):
            await self.execute(js,mocks)
        self.assertFalse(any(e[0]=="observe" for e in events))


if __name__=="__main__":
    unittest.main()
