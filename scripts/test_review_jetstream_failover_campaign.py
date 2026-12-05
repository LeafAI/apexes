"""Selected campaign coverage and refusal tests without broker connections."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import review_jetstream_failover_campaign as campaign
import review_jetstream_external as external
from test_review_jetstream_external import fixture, identity, NODES


def records(ordinal, target=0, stream=1, consumer=1, before_consumer=None,
            after_stream=2, after_consumer=2, letters="ABCD"):
    manifest, preflight, event = fixture()
    run = f"{ordinal:032x}"
    before = dict(zip(NODES,map(identity,letters[:3])))
    after = {**before,NODES[target]:identity(letters[3])}
    manifest["run"] = preflight["run"] = event["run"] = run
    preflight["broker_ids"] = before
    for node in NODES:
        for row in preflight["accounts"][node].values():
            row["server_id"] = before[node]
    event.update(broker_ids_before=before,broker_ids_after=after,
                 restarted_node=NODES[target],restarted_server_id=after[NODES[target]])
    for phase,s,c in (("before_outage",target,target if before_consumer is None else before_consumer),
                      ("during_outage",stream,consumer),
                      ("after_restart",after_stream,after_consumer)):
        event[phase].update(stream_leader=NODES[s],consumer_leader=NODES[c])
    return manifest,preflight,event


def encode(value):
    return (json.dumps(value,sort_keys=True)+"\n").encode()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def selection(ordinal, rows):
    return {"ordinal":ordinal,"sha256":{name:sha(encode(row))
                                         for name,row in zip(external.RECORDS,rows)}}


def review(*runs):
    return campaign.review_runs([(selection(i,rows),rows) for i,rows in enumerate(runs,1)])


class CoverageTests(unittest.TestCase):
    def test_all_named_targets_and_survivor_pairs_observed(self):
        runs = [records(i,target,leader,leader,after_stream=target)
                for i,(target,leader) in enumerate(((0,1),(0,2),(1,0),(1,2),(2,0),(2,1)),1)]
        result = review(*runs)
        data = result["recorded_failover_coverage"]
        self.assertEqual(result["selected_run_count"],6)
        self.assertEqual(data["restarted_node_counts"],dict.fromkeys(NODES,2))
        self.assertTrue(data["all_named_nodes_observed_as_restart_target"])
        self.assertEqual(data["unobserved_target_survivor_pairs"],{"stream":[],"consumer":[]})
        self.assertEqual(data["recorded_leader_change_counts"]["stream_leader"],
                         {"before_to_during":6,"during_to_after":6,"after_equals_before":6})
        self.assertEqual(data["co_located_stream_consumer_leaders_by_phase"],
                         {"before_outage":6,"during_outage":6,"after_restart":2})
        for target,row in data["target_to_surviving_leader_counts"]["stream"].items():
            self.assertEqual(row,{node:int(node!=target) for node in NODES})
        for claim in campaign.CLAIMS:
            self.assertIs(result[claim],False)

    def test_incomplete_targets_and_separate_consumer_leaders(self):
        result = review(records(1,0,1,2,before_consumer=2,after_consumer=2),
                        records(2,0,1,1,before_consumer=0,after_consumer=0))
        data = result["recorded_failover_coverage"]
        self.assertEqual(data["observed_restarted_nodes"],["node-0"])
        self.assertEqual(data["unobserved_restarted_nodes"],["node-1","node-2"])
        self.assertFalse(data["all_named_nodes_observed_as_restart_target"])
        self.assertEqual(data["target_to_surviving_leader_counts"]["stream"]["node-0"],
                         {"node-0":0,"node-1":2,"node-2":0})
        self.assertEqual(data["target_to_surviving_leader_counts"]["consumer"]["node-0"],
                         {"node-0":0,"node-1":1,"node-2":1})
        self.assertEqual(data["consumer_leader_also_restart_target_counts"]["node-0"],1)
        self.assertEqual(data["recorded_leader_change_counts"]["consumer_leader"],
                         {"before_to_during":1,"during_to_after":1,"after_equals_before":2})
        self.assertEqual(len(data["unobserved_target_survivor_pairs"]["stream"]),5)
        self.assertEqual(len(data["unobserved_target_survivor_pairs"]["consumer"]),4)

    def test_identity_reuse_by_node_not_count_of_machines(self):
        result = review(records(1,letters="ABCD"),records(2,letters="DBEA"),
                        records(3,letters="BFEG"))
        data = result["recorded_identity_observations"]
        self.assertEqual(data["distinct_recorded_server_ids"],7)
        self.assertEqual(data["preflight_id_previously_seen_on_same_named_node"],
                         {"node-0":1,"node-1":1,"node-2":1})
        self.assertEqual(data["preflight_id_previously_seen_on_other_named_node"],
                         {"node-0":1,"node-1":0,"node-2":0})
        self.assertEqual(data["replacement_id_previously_seen_in_earlier_selected_run"],
                         {"node-0":1,"node-1":0,"node-2":0})
        self.assertFalse(data["distinct_ids_are_physical_host_count"])
        self.assertFalse(data["cross_run_identity_reuse_is_continuity"])

    def test_changed_topology_and_duplicate_run_identifier_refused(self):
        first,second = records(1),records(2)
        for row in (second[0]["nodes"],second[1]["broker_addresses"],second[2]["broker_addresses"]):
            row["node-0"]="10.0.0.2"
        external.review(*second)
        with self.assertRaisesRegex(ValueError,"topology changed"):
            review(first,second)
        with self.assertRaisesRegex(ValueError,"repeated run identifier"):
            review(first,records(1,letters="EFGH"))

    def test_invalid_single_run_is_not_hidden_by_other_valid_run(self):
        first,second=records(1),records(2)
        second[2]["replayed_sequences"]=[1,3,2]
        with self.assertRaises(ValueError):
            review(first,second)

    def test_no_address_id_or_run_id_exposed(self):
        rows=records(1)
        result=review(rows,records(2))
        raw=json.dumps(result)
        for value in (rows[0]["run"],*rows[0]["nodes"].values(),
                      *rows[1]["broker_ids"].values()):
            self.assertNotIn(value,raw)
        self.assertFalse(result["selection_order_is_verified_execution_order"])

    def test_corrupt_matrix_accounting_refused(self):
        state=campaign.Coverage()
        state.add(records(1)[2])
        state.target_stream["node-0"]["node-0"] += 1
        with self.assertRaises(ValueError):
            state.report()


class ManifestTests(unittest.TestCase):
    def value(self):
        return {"schema_version":1,"kind":"selected_external_jetstream_campaign",
                "runs":[selection(i,records(i)) for i in (1,2)]}

    def test_exact_manifest_and_order(self):
        value=self.value()
        self.assertEqual(campaign.parse_manifest(encode(value)),value["runs"])
        for mutate in (
            lambda x:x.update(schema_version=True),
            lambda x:x.update(kind="other"),
            lambda x:x.update(runs=x["runs"][:1]),
            lambda x:x.update(runs=x["runs"]*4),
            lambda x:x["runs"].reverse(),
            lambda x:x["runs"][1].update(ordinal=True),
            lambda x:x["runs"][1].update(path="../private"),
            lambda x:x["runs"][1]["sha256"].update({"extra":"a"*64}),
            lambda x:x["runs"][1]["sha256"].update({"manifest.json":"A"*64}),
            lambda x:x["runs"][1]["sha256"].update(x["runs"][0]["sha256"]),
        ):
            value=self.value()
            mutate(value)
            with self.assertRaises(ValueError):
                campaign.parse_manifest(encode(value))

    def test_duplicate_and_noninteger_json_refused(self):
        raw=encode(self.value())
        for invalid in (raw.replace(b'"schema_version": 1',b'"schema_version": 1.0'),
                        raw.replace(b'"schema_version": 1',b'"schema_version": 1, "schema_version": 1'),
                        raw.replace(b'"schema_version": 1',b'"schema_version": NaN'),b'\xff'):
            with self.assertRaises(ValueError):
                campaign.parse_manifest(invalid)


class SelectedTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        self.digest=self.build([records(1),records(2)])

    def path(self,ordinal):
        return self.root/f"batch-{(ordinal-1)//3+1:02d}"/f"run-{ordinal:02d}"

    def build(self,runs):
        entries=[]
        for i,rows in enumerate(runs,1):
            path=self.path(i)
            path.mkdir(parents=True,exist_ok=True)
            for name,row in zip(external.RECORDS,rows):
                (path/name).write_bytes(encode(row))
            entries.append(selection(i,rows))
        raw=encode({"schema_version":1,"kind":"selected_external_jetstream_campaign","runs":entries})
        (self.root/campaign.MANIFEST).write_bytes(raw)
        return sha(raw)

    def verify(self):
        return campaign.selected(self.root,self.digest)

    def test_full_selection_and_fixed_layout(self):
        self.digest=self.build([records(i) for i in range(1,7)])
        os.mkfifo(self.path(6)/"credentials.json")
        result=self.verify()
        self.assertEqual(result,self.verify())
        self.assertEqual(result["selected_run_count"],6)
        self.assertEqual(result["campaign_sha256"],self.digest)
        self.assertTrue(result["selected_record_bytes_verified"])

    def test_digest_binding_each_leaf_and_manifest(self):
        for path in (self.root/campaign.MANIFEST,
                     *(self.path(i)/name for i in (1,2) for name in external.RECORDS)):
            raw=path.read_bytes()
            path.write_bytes(raw+b" ")
            with self.subTest(path=path),self.assertRaises(ValueError):
                self.verify()
            path.write_bytes(raw)

    def test_symlink_and_hardlink_refused(self):
        path=self.path(2)/external.RECORDS[0]
        raw=path.read_bytes()
        alias=self.root/"alias"
        os.link(path,alias)
        with self.assertRaises(ValueError):
            self.verify()
        alias.unlink()
        path.unlink()
        alias.write_bytes(raw)
        path.symlink_to(alias)
        with self.assertRaises(OSError):
            self.verify()

    def test_all_leaves_pinned_before_first_record_parse(self):
        path=self.path(2)/external.RECORDS[2]
        original=external.decode
        calls=0
        def swap(raw):
            nonlocal calls
            value=original(raw)
            calls+=1
            if calls==2:
                other=self.root/"replacement"
                other.write_bytes(path.read_bytes())
                other.replace(path)
            return value
        with patch.object(external,"decode",side_effect=swap),self.assertRaises(ValueError):
            self.verify()

    def test_replacement_after_semantic_review_refused(self):
        path=self.path(1)/external.RECORDS[0]
        original=campaign.review_runs
        def swap(runs):
            result=original(runs)
            other=self.root/"replacement"
            other.write_bytes(path.read_bytes())
            other.replace(path)
            return result
        with patch.object(campaign,"review_runs",side_effect=swap),self.assertRaises(ValueError):
            self.verify()

    def test_cli_deterministic_and_no_partial_output(self):
        command=[sys.executable,"-B",str(Path(campaign.__file__).resolve()),"--root",str(self.root),"--sha256"]
        good=subprocess.run(command+[self.digest],capture_output=True,check=True)
        self.assertEqual(json.loads(good.stdout),self.verify())
        bad=subprocess.run(command+["0"*64],capture_output=True)
        self.assertEqual(bad.returncode,1)
        self.assertEqual(bad.stdout,b"")
        self.assertNotIn(str(self.root).encode(),bad.stderr)


if __name__=="__main__":
    unittest.main()
