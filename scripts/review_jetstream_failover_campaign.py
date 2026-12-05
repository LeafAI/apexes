#!/usr/bin/env python3
"""Review separate selected external failover receipts for coverage gaps.

No broker connections, deployment, identity attestation or inferred chronology.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import re
import sys

from depth_evidence_pinning import pinned_directory, require
from jetstream_external_manifest import NODES
import review_jetstream_external as external

MANIFEST = "campaign.json"
MAX_MANIFEST = 8192
MAX_RUNS = 6
PHASES = ("before_outage", "during_outage", "after_restart")
LEADERS = ("stream_leader", "consumer_leader")
CLAIMS = (*external.CLAIMS, "continuous_cluster_history_verified",
          "leader_election_latency_verified", "deployment_authorized")


def digest(value):
    require(type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value),
            "invalid campaign digest")
    return value


def parse_manifest(raw):
    value = external.decode(raw)
    external.exact(value, ("schema_version", "kind", "runs"))
    external.integer(value["schema_version"], 1)
    require(value["kind"] == "selected_external_jetstream_campaign",
            "unexpected campaign kind")
    runs = value["runs"]
    require(type(runs) is list and 2 <= len(runs) <= MAX_RUNS,
            "invalid campaign run count")
    seen = set()
    for i, entry in enumerate(runs, 1):
        external.exact(entry, ("ordinal", "sha256"))
        external.integer(entry["ordinal"], i)
        external.exact(entry["sha256"], external.RECORDS)
        for selected in entry["sha256"].values():
            digest(selected)
            require(selected not in seen, "repeated selected receipt digest")
            seen.add(selected)
    return runs


def dense(counts):
    return {node:counts[node] for node in NODES}


class IdentityObservations:
    """Unique IDs per selected run, not counts of real machines or restarts."""
    def __init__(self):
        self.prior = {}
        self.same_node_reused = Counter()
        self.other_node_reused = Counter()
        self.reused_after = Counter()
        self.distinct = set()
        self.run_count = 0

    def add(self, before, after, restarted):
        self.run_count += 1
        rows = []
        for node in NODES:
            identifier = before[node]
            previous = self.prior.get(identifier, set())
            if node in previous:
                self.same_node_reused[node] += 1
            if previous - {node}:
                self.other_node_reused[node] += 1
            rows.append((node, identifier))
        replacement = after[restarted]
        if replacement in self.prior:
            self.reused_after[restarted] += 1
        rows.append((restarted, replacement))
        require(len({identifier for _,identifier in rows}) == 4,
                "unexpected distinct identities within run")
        for node,identifier in rows:
            self.prior.setdefault(identifier,set()).add(node)
            self.distinct.add(identifier)

    def report(self):
        require(set(self.prior) == self.distinct
                and 4 <= len(self.distinct) <= self.run_count*4,
                "identity accounting mismatch")
        return {
            "distinct_recorded_server_ids":len(self.distinct),
            "preflight_id_previously_seen_on_same_named_node":dense(self.same_node_reused),
            "preflight_id_previously_seen_on_other_named_node":dense(self.other_node_reused),
            "replacement_id_previously_seen_in_earlier_selected_run":dense(self.reused_after),
            "distinct_ids_are_physical_host_count":False,
            "cross_run_identity_reuse_is_continuity":False,
        }


class Coverage:
    def __init__(self):
        self.target = Counter()
        self.leaders = {phase:{key:Counter() for key in LEADERS} for phase in PHASES}
        self.target_stream = {node:Counter() for node in NODES}
        self.target_consumer = {node:Counter() for node in NODES}
        self.co_located = Counter()
        self.changed = {key:Counter() for key in LEADERS}
        self.consumer_target = Counter()
        self.runs = 0

    def add(self, event):
        self.runs += 1
        target = event["restarted_node"]
        self.target[target] += 1
        for phase in PHASES:
            cursor = event[phase]
            for key in LEADERS:
                self.leaders[phase][key][cursor[key]] += 1
            self.co_located[phase] += int(cursor["stream_leader"] == cursor["consumer_leader"])
        before,during,after = (event[phase] for phase in PHASES)
        self.target_stream[target][during["stream_leader"]] += 1
        self.target_consumer[target][during["consumer_leader"]] += 1
        self.consumer_target[target] += int(before["consumer_leader"] == target)
        for key in LEADERS:
            self.changed[key]["before_to_during"] += int(before[key] != during[key])
            self.changed[key]["during_to_after"] += int(during[key] != after[key])
            self.changed[key]["after_equals_before"] += int(after[key] == before[key])

    def report(self):
        require(sum(self.target.values()) == self.runs,"target count mismatch")
        require(all(sum(counts.values()) == self.runs
                    for group in self.leaders.values() for counts in group.values()),
                "leader count mismatch")
        require(self.leaders["before_outage"]["stream_leader"] == self.target,
                "target stream count mismatch")
        require(self.changed["stream_leader"]["before_to_during"] == self.runs,
                "stream transition count mismatch")
        require(sum(self.consumer_target.values()) <= self.changed["consumer_leader"]["before_to_during"],
                "consumer transition count mismatch")
        matrix = {}
        for key,counts in (("stream",self.target_stream),("consumer",self.target_consumer)):
            for node,group in counts.items():
                require(sum(group.values()) == self.target[node] and group[node] == 0,
                        "target-survivor matrix mismatch")
            for leader in NODES:
                require(sum(group[leader] for group in counts.values()) ==
                        self.leaders["during_outage"][key+"_leader"][leader],
                        "surviving leader count mismatch")
            matrix[key] = {node:dense(group) for node,group in counts.items()}
        covered = [node for node in NODES if self.target[node]]
        missing = [node for node in NODES if not self.target[node]]
        missing_pairs = {key:[{"restarted_node":target,"surviving_leader":leader}
                             for target in NODES for leader in NODES
                             if target != leader and matrix[key][target][leader] == 0]
                         for key in matrix}
        return {
            "restarted_node_counts":dense(self.target),
            "observed_restarted_nodes":covered,
            "unobserved_restarted_nodes":missing,
            "all_named_nodes_observed_as_restart_target":not missing,
            "leaders_by_recorded_phase":{
                phase:{key:dense(counts) for key,counts in group.items()}
                for phase,group in self.leaders.items()},
            "target_to_surviving_leader_counts":matrix,
            "unobserved_target_survivor_pairs":missing_pairs,
            "co_located_stream_consumer_leaders_by_phase":{
                phase:self.co_located[phase] for phase in PHASES},
            "consumer_leader_also_restart_target_counts":dense(self.consumer_target),
            "recorded_leader_change_counts":{
                key:{label:counts[label] for label in
                     ("before_to_during","during_to_after","after_equals_before")}
                for key,counts in self.changed.items()},
        }


def review_runs(runs):
    require(2 <= len(runs) <= MAX_RUNS,"invalid selected run count")
    selected_run_ids = set()
    topology = None
    coverage = Coverage()
    identities = IdentityObservations()
    rows = []
    for i,(selection,records) in enumerate(runs,1):
        manifest,preflight,event = records
        result = external.review(*records)
        require(selection["ordinal"] == i,"selected run ordinal mismatch")
        identifier = manifest["run"]
        require(identifier not in selected_run_ids,"repeated run identifier")
        selected_run_ids.add(identifier)
        if topology is None:
            topology = manifest["nodes"]
        require(manifest["nodes"] == topology,"selected named topology changed")
        coverage.add(event)
        identities.add(preflight["broker_ids"],event["broker_ids_after"],event["restarted_node"])
        rows.append({
            "ordinal":i,
            "selected_sha256":dict(selection["sha256"]),
            "restarted_node":result["restarted_node"],
            "recorded_replayed_sequences":result["recorded_replayed_sequences"],
            "recorded_leaders":{phase:{key:event[phase][key] for key in LEADERS}
                                for phase in PHASES},
            "recorded_consumer_leader_was_restart_target":
                event["before_outage"]["consumer_leader"] == event["restarted_node"],
        })
    require(len(rows)==coverage.runs==identities.run_count==len(selected_run_ids),
            "campaign count mismatch")
    return {
        "schema_version":1,"kind":"offline_selected_external_jetstream_campaign_review",
        "selected_run_count":len(rows),"runs":rows,
        "same_recorded_named_address_topology":True,
        "all_selected_run_contracts_verified":True,
        "recorded_failover_coverage":coverage.report(),
        "recorded_identity_observations":identities.report(),
        "selection_order_is_verified_execution_order":False,
        "raw_server_ids_emitted":False,"raw_broker_addresses_emitted":False,
        "operator_host_independence_attestation_required":True,
        **{claim:False for claim in CLAIMS},
    }


def pin_selection(directory, expected):
    """Pin all campaign leaves before any record is parsed."""
    digest(expected)
    entries = parse_manifest(directory.read(MANIFEST, MAX_MANIFEST, expected))
    require(all(expected not in entry["sha256"].values() for entry in entries),
            "campaign digest reused as receipt")
    children = [directory.child(f"batch-{(entry['ordinal']-1)//3+1:02d}")
                .child(f"run-{entry['ordinal']:02d}") for entry in entries]
    leaves = [[child.pin(name) for name in external.RECORDS] for child in children]
    identities = [leaf.before[:2] for group in leaves for leaf in group]
    require(len(set(identities)) == len(identities), "duplicate selected file identity")
    return entries, leaves


def review_selection(expected, entries, leaves):
    runs = []
    for entry, group in zip(entries, leaves):
        records = [external.decode(leaf.read(external.MAX_BYTES, entry["sha256"][name]))
                   for name, leaf in zip(external.RECORDS, group)]
        runs.append((entry, records))
    result = review_runs(runs)
    return {**result, "campaign_sha256": expected, "selected_record_bytes_verified": True}


def selected(root, expected):
    with pinned_directory(root) as directory:
        entries, leaves = pin_selection(directory, expected)
        result = review_selection(expected, entries, leaves)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root",type=Path,required=True)
    parser.add_argument("--sha256",required=True)
    args = parser.parse_args(argv)
    try:
        result = selected(args.root,args.sha256)
    except (OSError,ValueError,TypeError,KeyError,AttributeError,RecursionError,OverflowError):
        print("Selected external JetStream campaign review refused",file=sys.stderr)
        return 1
    print(json.dumps(result,sort_keys=True,indent=2))
    return 0


if __name__=="__main__":
    sys.exit(main())
