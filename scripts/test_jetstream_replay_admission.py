"""Fresh replay creation and version-three digest-selected boundaries."""
import asyncio
from copy import deepcopy
import hashlib
import itertools
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import nats.errors
from nats.js.errors import NotFoundError, APIError
import qualify_jetstream_cluster_outage as drill
import review_jetstream_cluster_outage as review
import review_jetstream_outage_campaign as campaign
import jetstream_outage_replay_admission as admission
import jetstream_outage_index_coverage as index_coverage
import review_jetstream_qualification_index as index
import review_jetstream_recovery_suite as suite
import test_review_jetstream_outage_index as index_fixture
import test_review_jetstream_recovery_suite as suite_fixture
from test_jetstream_outage_post_replay import v2, cluster
import test_jetstream_outage_post_replay as post_fixture
from test_jetstream_outage_campaign import distinct_receipt

NODES = drill.NODES
FIELD = "replay_admission_coverage"


def v3(n=1, initial=NODES[0], terminal=NODES[2], elapsed=100):
    row=v2(n, (NODES[0],NODES[1],terminal))
    row["schema_version"]=3
    row["after"]["replay_admission"]={
        "absence_error_code":10014,
        "creation_acknowledged":True,
        "creation_requests":1,
        "creation_timeout_ms":15000,
        "creation_elapsed_ns":elapsed,
        "initial_consumer":{
            **cluster(initial), "ack_floor":0,"ack_pending":0,"unconsumed":4,
            "ack_floor_consumer_sequence":0,"delivered_consumer_sequence":0,
            "delivered_stream_sequence":0,"redelivered":0,
        },
    }
    return row


def info(leader=NODES[0]):
    return SimpleNamespace(
        name=drill.REPLAY,stream_name=drill.STREAM,
        config=drill.consumer_config(drill.REPLAY),
        ack_floor=SimpleNamespace(stream_seq=0,consumer_seq=0),
        delivered=SimpleNamespace(stream_seq=0,consumer_seq=0),
        num_ack_pending=0,num_pending=4,num_redelivered=0,
        cluster=SimpleNamespace(leader=leader,replicas=[
            SimpleNamespace(name=n,current=True,offline=False)
            for n in NODES if n!=leader]),
    )


def absent():
    return NotFoundError(code=404,err_code=10014)


class AdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def test_exact_single_create_then_read_only_replicated_observation(self):
        events=[]
        async def read(stream,name,timeout=None):
            self.assertEqual((stream,name),(drill.STREAM,drill.REPLAY))
            events.append("read")
            if len(events)==1:
                raise absent()
            return info(NODES[1])
        async def create(stream,config,timeout):
            events.append("create")
            self.assertEqual(stream,drill.STREAM)
            self.assertEqual(config,drill.consumer_config(drill.REPLAY))
            self.assertEqual(timeout,15)
            return info()
        async def observe(label,operation,predicate):
            self.assertEqual(label,"fully replicated untouched replay cursor")
            result=await operation()
            self.assertTrue(predicate(result))
            return result
        js=SimpleNamespace(consumer_info=AsyncMock(side_effect=read),
                           add_consumer=AsyncMock(side_effect=create))
        with patch.object(drill,"observe",observe):
            value=await drill.admit_replay(js)
        self.assertEqual(events,["read","create","read"])
        self.assertEqual(js.add_consumer.await_count,1)
        self.assertGreaterEqual(value["creation_elapsed_ns"],0)
        expected=v3(initial=NODES[1],elapsed=value["creation_elapsed_ns"])
        self.assertEqual(value,expected["after"]["replay_admission"])

    async def test_preexisting_consumer_never_adopted_or_replaced(self):
        js=SimpleNamespace(consumer_info=AsyncMock(return_value=info()),
                           add_consumer=AsyncMock())
        with self.assertRaisesRegex(drill.StageFailure,"already exists"):
            await drill.admit_replay(js)
        js.add_consumer.assert_not_awaited()

    async def test_only_exact_consumer_not_found_allows_creation(self):
        for error in (
            NotFoundError(code=404,err_code=10059),
            NotFoundError(code=404),
            NotFoundError(code=500,err_code=10014),
            APIError(code=404,err_code=10014),
            nats.errors.TimeoutError(),
            nats.errors.NoRespondersError(),
        ):
            js=SimpleNamespace(consumer_info=AsyncMock(side_effect=error),
                               add_consumer=AsyncMock())
            with self.subTest(error=type(error)),self.assertRaises(drill.StageFailure):
                await drill.admit_replay(js)
            js.add_consumer.assert_not_awaited()

    async def test_read_timeout_then_explicit_absence_allows_exactly_one_creation(self):
        js=SimpleNamespace(consumer_info=AsyncMock(side_effect=[
            nats.errors.TimeoutError(), asyncio.TimeoutError(), absent(), info()]),
            add_consumer=AsyncMock(return_value=info()))
        async def observed(label, operation, predicate):
            result=await operation()
            self.assertTrue(predicate(result))
            return result
        with patch.object(drill,"observe",observed), patch.object(drill.asyncio,"sleep",AsyncMock()):
            result=await drill.admit_replay(js)
        self.assertEqual(result["creation_requests"],1)
        self.assertEqual(js.consumer_info.await_count,4)
        self.assertEqual(js.add_consumer.await_count,1)
        for call in js.consumer_info.await_args_list[:3]:
            self.assertEqual(call.kwargs,{"timeout":drill.REPLAY_ABSENCE_TIMEOUT})

    async def test_timeout_exhaustion_never_creates(self):
        js=SimpleNamespace(consumer_info=AsyncMock(side_effect=nats.errors.TimeoutError()),
                           add_consumer=AsyncMock())
        with patch.object(drill.asyncio,"sleep",AsyncMock()) as sleep:
            with self.assertRaisesRegex(drill.StageFailure,"replay absence"):
                await drill.admit_replay(js)
        self.assertEqual(js.consumer_info.await_count,drill.REPLAY_ABSENCE_ATTEMPTS)
        self.assertEqual(sleep.await_count,drill.REPLAY_ABSENCE_ATTEMPTS-1)
        js.add_consumer.assert_not_awaited()

    async def test_timeout_followed_by_existing_consumer_never_creates(self):
        js=SimpleNamespace(consumer_info=AsyncMock(side_effect=[
            nats.errors.TimeoutError(),info()]),add_consumer=AsyncMock())
        with patch.object(drill.asyncio,"sleep",AsyncMock()):
            with self.assertRaisesRegex(drill.StageFailure,"already exists"):
                await drill.admit_replay(js)
        self.assertEqual(js.consumer_info.await_count,2)
        js.add_consumer.assert_not_awaited()

    async def test_timeout_followed_by_wrong_not_found_never_creates(self):
        js=SimpleNamespace(consumer_info=AsyncMock(side_effect=[
            nats.errors.TimeoutError(),NotFoundError(code=404,err_code=10059)]),
            add_consumer=AsyncMock())
        with patch.object(drill.asyncio,"sleep",AsyncMock()):
            with self.assertRaisesRegex(drill.StageFailure,"unexpected not-found"):
                await drill.admit_replay(js)
        self.assertEqual(js.consumer_info.await_count,2)
        js.add_consumer.assert_not_awaited()

    async def test_hung_read_is_bounded_and_never_creates(self):
        async def hang(*args,**kwargs):
            await asyncio.Event().wait()
        js=SimpleNamespace(consumer_info=AsyncMock(side_effect=hang),
                           add_consumer=AsyncMock())
        with patch.object(drill,"REPLAY_ABSENCE_TIMEOUT",0.01), patch.object(drill.asyncio,"sleep",AsyncMock()):
            with self.assertRaisesRegex(drill.StageFailure,"replay absence"):
                await drill.admit_replay(js)
        self.assertEqual(js.consumer_info.await_count,drill.REPLAY_ABSENCE_ATTEMPTS)
        js.add_consumer.assert_not_awaited()

    async def test_cancelled_read_does_not_retry_or_create(self):
        js=SimpleNamespace(consumer_info=AsyncMock(side_effect=asyncio.CancelledError()),
                           add_consumer=AsyncMock())
        with self.assertRaises(asyncio.CancelledError):
            await drill.admit_replay(js)
        self.assertEqual(js.consumer_info.await_count,1)
        js.add_consumer.assert_not_awaited()

    async def test_ambiguous_create_timeout_never_retried_or_adopted(self):
        for error in (nats.errors.TimeoutError(),APIError(code=503,err_code=10005)):
            js=SimpleNamespace(consumer_info=AsyncMock(side_effect=absent()),
                               add_consumer=AsyncMock(side_effect=error))
            with self.assertRaises(drill.StageFailure):
                await drill.admit_replay(js)
            self.assertEqual(js.add_consumer.await_count,1)
            self.assertEqual(js.consumer_info.await_count,1)

    async def test_create_ack_must_match_exact_identity_and_configuration(self):
        for mutate in (
            lambda i:setattr(i,"name","other"),
            lambda i:setattr(i,"stream_name","other"),
            lambda i:setattr(i.config,"durable_name","other"),
            lambda i:setattr(i.config,"num_replicas",1),
            lambda i:setattr(i.config,"max_ack_pending",2),
            lambda i:setattr(i.config,"filter_subject","other"),
        ):
            result=info()
            mutate(result)
            js=SimpleNamespace(consumer_info=AsyncMock(side_effect=absent()),
                               add_consumer=AsyncMock(return_value=result))
            with self.subTest(mutate=mutate),self.assertRaisesRegex(ValueError,"creation response"):
                await drill.admit_replay(js)
            self.assertEqual(js.add_consumer.await_count,1)
            self.assertEqual(js.consumer_info.await_count,1)

    async def test_each_untouched_cursor_and_replica_constraint(self):
        for mutate in (
            lambda i:setattr(i.ack_floor,"consumer_seq",1),
            lambda i:setattr(i.ack_floor,"stream_seq",1),
            lambda i:setattr(i.delivered,"consumer_seq",1),
            lambda i:setattr(i.delivered,"stream_seq",1),
            lambda i:setattr(i,"num_ack_pending",1),
            lambda i:setattr(i,"num_pending",3),
            lambda i:setattr(i,"num_redelivered",1),
            lambda i:setattr(i.cluster.replicas[0],"current",False),
            lambda i:setattr(i.cluster.replicas[0],"offline",True),
            lambda i:i.cluster.replicas.pop(),
        ):
            initial=info()
            mutate(initial)
            self.assertFalse(drill.untouched_replay(initial))
            js=SimpleNamespace(consumer_info=AsyncMock(side_effect=absent()),
                               add_consumer=AsyncMock(return_value=info()))
            with patch.object(drill,"observe",AsyncMock(return_value=initial)):
                with self.subTest(mutate=mutate),self.assertRaisesRegex(ValueError,"not untouched"):
                    await drill.admit_replay(js)
            self.assertEqual(js.add_consumer.await_count,1)

    async def test_read_only_observation_failure_never_recreates(self):
        js=SimpleNamespace(consumer_info=AsyncMock(side_effect=absent()),
                           add_consumer=AsyncMock(return_value=info()))
        with patch.object(drill,"observe",AsyncMock(side_effect=drill.StageFailure("injected"))):
            with self.assertRaisesRegex(drill.StageFailure,"injected"):
                await drill.admit_replay(js)
        self.assertEqual(js.add_consumer.await_count,1)

    async def test_admission_refusal_precedes_replay_bind_and_pull(self):
        helper=post_fixture.LiveBoundaryTests()
        js,events,mocks=helper.setup_mocks()
        mocks["admit_replay"]=AsyncMock(side_effect=drill.StageFailure("admission refused"))
        with patch.multiple(drill,**mocks):
            with self.assertRaisesRegex(drill.StageFailure,"admission refused"):
                await drill.after_outage(js)
        self.assertEqual(js.pull_subscribe_bind.await_count,1)
        self.assertFalse(any(e[0]=="fetch" and e[1]==drill.REPLAY for e in events))

    async def test_after_outage_emits_admission_and_post_replay(self):
        helper=post_fixture.LiveBoundaryTests()
        js,events,mocks=helper.setup_mocks()
        row=v3()
        selected=row["after"]["replay_admission"]
        mocks["admit_replay"]=AsyncMock(return_value=selected)
        with patch.multiple(drill,**mocks):
            result=await drill.after_outage(js)
        row["after"]=result
        self.assertEqual(review.review(row)["replay_admission"],selected)
        self.assertTrue(review.review(row)["recorded_post_replay_boundary_verified"])


class ReceiptTests(unittest.TestCase):
    def test_legacy_versions_do_not_invent_admission(self):
        for row in (distinct_receipt(1),v2()):
            r=review.review(row)
            self.assertIsNone(r["replay_admission"])
            self.assertFalse(r["recorded_replay_admission_verified"])

    def test_v3_preserves_both_boundaries(self):
        row=v3()
        result=review.review(row)
        self.assertEqual(result["receipt_schema_version"],3)
        self.assertTrue(result["recorded_replay_admission_verified"])
        self.assertTrue(result["recorded_post_replay_boundary_verified"])
        self.assertEqual(result["replay_admission"],row["after"]["replay_admission"])
        self.assertFalse(result["independent_execution_verified"])

    def test_version_cannot_be_relabelled(self):
        for old in (1,2):
            row=v3()
            row["schema_version"]=old
            with self.assertRaises(ValueError):
                review.review(row)
            row=distinct_receipt(1) if old==1 else v2()
            row["schema_version"]=3
            with self.assertRaises(ValueError):
                review.review(row)

    def test_exact_field_inventory(self):
        for field in v3()["after"]["replay_admission"]:
            row=v3()
            del row["after"]["replay_admission"][field]
            with self.subTest(field=field),self.assertRaises(ValueError):
                review.review(row)
        row=v3()
        row["after"]["replay_admission"]["retry_count"]=0
        with self.assertRaises(ValueError):
            review.review(row)

    def test_exact_types_ranges_and_single_creation(self):
        for field,bad in (
            ("absence_error_code",10059),("creation_acknowledged",1),
            ("creation_acknowledged",False),("creation_requests",2),
            ("creation_requests",True),("creation_timeout_ms",5000),
            ("creation_elapsed_ns",-1),("creation_elapsed_ns",True),
            ("creation_elapsed_ns",review.MAX_NS+1),
        ):
            row=v3()
            row["after"]["replay_admission"][field]=bad
            with self.subTest(field=field,bad=bad),self.assertRaises(ValueError):
                review.review(row)

    def test_initial_zero_cursor_and_four_unconsumed_exact(self):
        for field,value in v3()["after"]["replay_admission"]["initial_consumer"].items():
            if field in ("leader","followers"):
                continue
            for bad in (True,value+1):
                row=v3()
                row["after"]["replay_admission"]["initial_consumer"][field]=bad
                with self.subTest(field=field,bad=bad),self.assertRaises(ValueError):
                    review.review(row)

    def test_current_named_membership_exact(self):
        for field,value in (("leader","other"),("followers",[]),
                            ("followers",[NODES[1],NODES[1]])):
            row=v3()
            row["after"]["replay_admission"]["initial_consumer"][field]=value
            with self.assertRaises(ValueError):
                review.review(row)


class CampaignTests(unittest.TestCase):
    def test_mixed_versions_preserve_selection_positions(self):
        summary=campaign.summarize([distinct_receipt(1),v3(2),v2(3),v3(4,elapsed=0)])
        value=summary[FIELD]
        self.assertEqual([r["run"] for r in value["selected_replay_admission_observations"]],[2,4])
        self.assertEqual(value["recorded_replay_admission_count"],2)
        self.assertEqual(value["legacy_receipts_without_replay_admission"],2)
        self.assertEqual(value["creation_elapsed_ns"],{"count":2,"sum":100,"minimum":0,"maximum":100})
        result=index_coverage.summarize(summary)
        self.assertEqual(result[FIELD],value)
        self.assertIn("legacy_receipts_without_replay_admission",result["selected_contract_coverage_gaps"])

    def test_all_legacy_empty_not_zero_elapsed_observation(self):
        summary=campaign.summarize([distinct_receipt(1),v2(2)])
        value=summary[FIELD]
        self.assertEqual(value["creation_elapsed_ns"],{"count":0,"sum":0,"minimum":None,"maximum":None})
        self.assertEqual(value["recorded_replay_admission_count"],0)

    def test_each_initial_terminal_pair_and_exact_timing(self):
        for a,b in itertools.product(NODES,repeat=2):
            summary=campaign.summarize([v3(1,a,b,0),v3(2,a,b,review.MAX_NS)])
            value=index_coverage.summarize(summary)[FIELD]
            self.assertEqual(value["recorded_named_leader_changes"],2*int(a!=b))
            self.assertEqual(value["creation_elapsed_ns"]["sum"],review.MAX_NS)
            for x,y in itertools.product(NODES,repeat=2):
                self.assertEqual(value["initial_to_terminal_named_leader_counts"][x][y],
                                 2*int((x,y)==(a,b)))

    def test_tampered_aggregates_refused_including_bool_aliases(self):
        original=campaign.summarize([v3(1),v2(2)])
        for mutate in (
            lambda c:c.update(recorded_replay_admission_count=True),
            lambda c:c.update(recorded_named_leader_changes=0),
            lambda c:c["initial_named_leader_counts"].update({"node-0":True}),
            lambda c:c["creation_elapsed_ns"].update(minimum=101),
            lambda c:c["selected_replay_admission_observations"][0].update(run=2),
            lambda c:c["selected_replay_admission_observations"][0].update(creation_elapsed_ns=True),
            lambda c:c.update(creation_timing_is_availability_slo=True),
        ):
            changed=deepcopy(original)
            mutate(changed[FIELD])
            with self.subTest(mutate=mutate),self.assertRaises(ValueError):
                index_coverage.summarize(changed)

    def test_terminal_leader_reconciles_with_post_replay_independently(self):
        summary=campaign.summarize([v3(1),v2(2)])
        rows=deepcopy(summary[FIELD]["selected_replay_admission_observations"])
        rows[0]["terminal_leader"]=NODES[1]
        summary[FIELD]=admission.summarize([3,2],rows)
        with self.assertRaisesRegex(ValueError,"terminal leader mismatch"):
            index_coverage.summarize(summary)

    def test_all_v3_removes_only_legacy_admission_gap(self):
        r=index_coverage.summarize(campaign.summarize([v3(1),v3(2)]))
        self.assertNotIn("legacy_receipts_without_replay_admission",r["selected_contract_coverage_gaps"])
        self.assertNotIn("legacy_receipts_without_post_replay_boundary",r["selected_contract_coverage_gaps"])
        self.assertTrue(r["selected_contract_coverage_gaps"])


class SelectedTests(unittest.TestCase):
    def test_pinned_v3_raw_bytes_and_mutation(self):
        with tempfile.TemporaryDirectory() as root:
            path=Path(root)/"outage.json"
            raw=json.dumps(v3(),sort_keys=True).encode()
            path.write_bytes(raw)
            digest=hashlib.sha256(raw).hexdigest()
            self.assertTrue(review.selected(root,digest)["recorded_replay_admission_verified"])
            path.write_bytes(raw+b" ")
            with self.assertRaises(ValueError):
                review.selected(root,digest)

    def test_selected_index_keeps_mixed_versions_and_digest_closure(self):
        fixture=index_fixture.V2Tests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.rows=[v3(1),v2(2)]
        result=fixture.read()
        coverage=result["recorded_coverage"]["outage_campaign"]
        self.assertEqual(coverage[FIELD]["recorded_replay_admission_count"],1)
        self.assertEqual(coverage["post_replay_coverage"]["recorded_post_replay_boundary_count"],2)
        expected=fixture.publish()
        path=fixture.directory/"run-1.json"
        path.write_bytes(path.read_bytes()+b" ")
        with self.assertRaises(ValueError):
            index.selected(fixture.root,expected)

    def test_selected_suite_distinguishes_v2_and_v3(self):
        fixture=suite_fixture.SelectedSuite()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.values["outage"]=v2()
        r=suite.selected(fixture.root,fixture.write())
        self.assertFalse(r["recorded_coverage"]["recorded_complete_outage_replay_admission"])
        fixture.values["outage"]=v3()
        r=suite.selected(fixture.root,fixture.write())
        self.assertTrue(r["recorded_coverage"]["recorded_complete_outage_replay_admission"])
        self.assertEqual(r["recorded_observations"]["outage"]["replay_admission"],
                         v3()["after"]["replay_admission"])


if __name__=="__main__":
    unittest.main()
