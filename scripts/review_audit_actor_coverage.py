#!/usr/bin/env python3
"""Principal-specific observed coverage in a selected engine/gateway audit set.

Ordinal labels are local to this report. File-order observations do not
establish request identity, authenticated identity, or command application.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys

import review_audit_evidence_set as evidence
import review_engine_audit as engine
import review_gateway_audit as common

require = common.require
COMMANDS = engine.COMMANDS
CONNECTIONS = engine.ROLES
HEALTH = ("ready","managed_not_ready","unmanaged")
PREFIX = ("matching_role_seen","other_role_only_seen","no_connection_seen")
ACTIONS = ("ws_connect","command","command_denied","canary_health_read")


def dense(counter, labels):
    return {key:counter[key] for key in labels}


def add_counts(target, source):
    target.update(source)


class Principal:
    def __init__(self, label, role):
        self.label = label
        self.role = role
        self.actions = Counter()
        self.connections = Counter()
        self.commands = Counter()
        self.denials = Counter()
        self.health = Counter()
        self.managed_denials = 0
        self.prefix = {key:Counter() for key in ("pre_effect","role_denied","managed_refused")}

    def connection_prefix(self):
        if self.role in CONNECTIONS and self.connections[self.role]:
            return "matching_role_seen"
        if any(self.connections.values()):
            return "other_role_only_seen"
        return "no_connection_seen"

    def add(self, record):
        action,detail = record["action"],record["detail"]
        require(action in ACTIONS,"unexpected principal action")
        self.actions[action] += 1
        if action == "ws_connect":
            self.connections[detail["role"]] += 1
        elif action == "canary_health_read":
            key = "ready" if detail["ready"] else "managed_not_ready" if detail["managed"] else "unmanaged"
            self.health[key] += 1
        else:
            before = self.connection_prefix()
            if action == "command_denied" and type(detail) is dict and set(detail)=={"command","reason"}:
                self.managed_denials += 1
                self.prefix["managed_refused"][before] += 1
            else:
                kind = engine.command_kind(detail)
                if action == "command":
                    self.commands[kind] += 1
                    self.prefix["pre_effect"][before] += 1
                else:
                    self.denials[kind] += 1
                    self.prefix["role_denied"][before] += 1

    def expected_commands(self):
        return self.commands if self.role=="operator" else self.denials

    def report(self):
        require(sum(self.connections.values())==self.actions["ws_connect"]
                and sum(self.commands.values())==self.actions["command"]
                and sum(self.denials.values())+self.managed_denials==self.actions["command_denied"]
                and sum(self.health.values())==self.actions["canary_health_read"],
                "principal action accounting mismatch")
        require(sum(self.prefix["pre_effect"].values())==sum(self.commands.values())
                and sum(self.prefix["role_denied"].values())==sum(self.denials.values())
                and sum(self.prefix["managed_refused"].values())==self.managed_denials,
                "principal prefix count mismatch")
        expected = self.expected_commands()
        listed = self.role in CONNECTIONS
        return {
            "principal_label":self.label,
            "expected_role":self.role,
            "record_count":sum(self.actions.values()),
            "actions":dense(self.actions,ACTIONS),
            "connection_observations_by_recorded_role":dense(self.connections,CONNECTIONS),
            "pre_effect_commands":dense(self.commands,COMMANDS),
            "role_denied_commands":dense(self.denials,COMMANDS),
            "managed_resume_denials":self.managed_denials,
            "canary_health_reads":dense(self.health,HEALTH),
            "command_file_prefix_observations":{kind:dense(counts,PREFIX)
                                               for kind,counts in self.prefix.items()},
            "matching_connection_observed":bool(self.connections[self.role]) if listed else None,
            "command_kinds_with_expected_observation":[k for k in COMMANDS if expected[k]] if listed else None,
            "command_kinds_without_expected_observation":[k for k in COMMANDS if not expected[k]] if listed else None,
            "all_expected_command_kinds_observed":all(expected[k] for k in COMMANDS) if listed else None,
        }


def sum_field(principals, field, labels):
    result = Counter()
    for p in principals:
        add_counts(result,getattr(p,field))
    return dense(result,labels)


def role_coverage(principals, role, expected):
    require(all(p.role==role for p in principals),"principal role mismatch")
    require(sum_field(principals,"connections",CONNECTIONS)==expected["connection_observations_by_recorded_role"]
            and sum_field(principals,"commands",COMMANDS)==expected["pre_effect_commands"]
            and sum_field(principals,"denials",COMMANDS)==expected["role_denied_commands"]
            and sum_field(principals,"health",HEALTH)==expected["canary_health_reads"]
            and sum(p.managed_denials for p in principals)==expected["managed_resume_denials"],
            "principal role reconciliation mismatch")
    observed = sum(bool(p.actions) for p in principals)
    result = {
        "principal_count":len(principals),
        "observed_principal_count":observed,
        "unobserved_principal_count":len(principals)-observed,
        "record_count":sum(sum(p.actions.values()) for p in principals),
        "command_file_prefix_observations":{
            kind:{key:sum(p.prefix[kind][key] for p in principals) for key in PREFIX}
            for kind in ("pre_effect","role_denied","managed_refused")},
    }
    if role=="unlisted":
        result.update(matching_connection_principal_count=None,
                      principals_with_all_expected_command_kinds=None,
                      principals_with_matching_connection_and_all_expected_commands=None,
                      expected_command_kind_principal_counts=None,
                      role_union_command_kinds=None,
                      role_union_complete_but_no_individual_complete=None)
        return result
    matches = [p for p in principals if p.connections[role]]
    complete = [p for p in principals if all(p.expected_commands()[k] for k in COMMANDS)]
    per_kind = {kind:sum(bool(p.expected_commands()[kind]) for p in principals)
                for kind in COMMANDS}
    union = [kind for kind in COMMANDS if per_kind[kind]]
    result.update(matching_connection_principal_count=len(matches),
                  principals_with_all_expected_command_kinds=len(complete),
                  principals_with_matching_connection_and_all_expected_commands=sum(
                      p in matches for p in complete),
                  expected_command_kind_principal_counts=per_kind,
                  role_union_command_kinds=union,
                  role_union_complete_but_no_individual_complete=(
                      len(union)==len(COMMANDS) and not complete))
    return result


class ActorCoverage(engine.Accumulator):
    def __init__(self, actors, digest):
        super().__init__(actors,digest)
        # A local ordinal does not contain or hash an actor identifier.
        # Sorted policy order makes the output deterministic; unlisted
        # actors use first-observation order within the selected log.
        self.principals = {actor:Principal(f"listed-{index:04d}",actors[actor])
                           for index,actor in enumerate(sorted(actors),1)}
        self.unlisted = {}
        self.anonymous_requests = Counter()

    def add(self, record):
        super().add(record)
        if record["action"]=="unauthorized_request":
            self.anonymous_requests[record["detail"]["path"]] += 1
            return
        actor = record["actor"]
        if actor in self.principals:
            p = self.principals[actor]
        else:
            if actor not in self.unlisted:
                require(len(self.unlisted)<engine.MAX_ACTORS,"unlisted principal limit exceeded")
                self.unlisted[actor] = Principal(f"unlisted-{len(self.unlisted)+1:04d}","unlisted")
            p = self.unlisted[actor]
        p.add(record)

    def report(self, digest):
        original = super().report(digest)
        principals = [*self.principals.values(),*self.unlisted.values()]
        details = [p.report() for p in principals]
        require(sum(bool(p.actions) for p in principals)==original["observed_nonanonymous_action_actor_count"],
                "observed principal count mismatch")
        require(len(self.principals)==original["expected_actor_count"],"policy principal count mismatch")
        require(dense(self.anonymous_requests,engine.PATHS)==original["unauthorized_paths"],
                "anonymous request count mismatch")
        require(sum(p["record_count"] for p in details)+sum(self.anonymous_requests.values())
                ==original["record_count"],"principal total mismatch")
        for action in ACTIONS:
            require(sum(p["actions"][action] for p in details)==original["actions"][action],
                    "principal action total mismatch")
        roles = {role:role_coverage([p for p in principals if p.role==role],role,
                                    original["by_expected_role"][role])
                 for role in engine.BUCKETS}
        missing_prefix = sum(p.prefix[kind]["no_connection_seen"] for p in principals
                             for kind in p.prefix)
        require(missing_prefix==original["discrepancies"]["command_records_without_preceding_actor_connection"],
                "missing connection prefix mismatch")
        return {**original,"principal_coverage":{
            "label_basis":"listed_policy_sorted_ordinal_and_unlisted_first_observation_ordinal",
            "principal_labels_are_report_local":True,
            "raw_actor_identifiers_emitted":False,
            "anonymous_request_paths":dense(self.anonymous_requests,engine.PATHS),
            "by_principal":details,"by_expected_role":roles,
            "file_prefix_is_session_correlation":False,
        }}


def engine_review(audit,policy):
    raw = bytearray()
    policy.read(raw.extend)
    actors = engine.parse_policy(bytes(raw),policy.expected)
    stream = common.Stream(ActorCoverage(actors,policy.expected),engine.parse_record)
    audit.read(stream.consume)
    return stream.finish(audit.expected)


def verify(root,selected):
    result = evidence.verify(root,selected,engine_review=engine_review)
    return {**result,"kind":"selected_engine_gateway_audit_actor_coverage_review",
            "recorded_principal_coverage_reviewed":True,
            "principal_identity_attested":False,
            "individual_permission_matrix_qualified":False,
            "connection_command_session_link_verified":False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--sha256",required=True)
    args = parser.parse_args(argv)
    try:
        result = verify(args.root,args.sha256)
    except (OSError,ValueError,TypeError,KeyError,AttributeError,RecursionError,OverflowError):
        print("Selected audit principal coverage review refused",file=sys.stderr)
        return 1
    print(json.dumps(result,sort_keys=True,indent=2))
    return 0


if __name__=="__main__":
    sys.exit(main())
