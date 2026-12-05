"""Principal coverage: role aggregation, selected evidence and file order."""
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

import review_audit_actor_coverage as coverage
import review_audit_evidence_set as evidence
import review_engine_audit as engine
import review_gateway_audit_policy as gateway
import test_review_audit_evidence_set as fixtures
from test_review_engine_audit import record, encode
from test_review_gateway_audit_policy import serialize

ADMIN = fixtures.ADMIN
VIEWER = fixtures.VIEWER
DIGEST = "a"*64


def commands(actor, action):
    details = {"SetParam":{"SetParam":{"name":"size","value":"2.0"}},
               "Halt":{"Halt":{"reason":"private test reason","flatten":False}}}
    return [record(actor,action,details.get(kind,kind)) for kind in engine.COMMANDS]


def accumulator(actors, rows):
    result = coverage.ActorCoverage(actors,DIGEST)
    for row in rows:
        result.add(row)
    return result.report(DIGEST)


class PrincipalTests(unittest.TestCase):
    def test_each_listed_principal_has_distinct_coverage_including_missing(self):
        actors = {ADMIN:"operator",VIEWER:"viewer","unused":"operator"}
        result = accumulator(actors,fixtures.engine_rows())["principal_coverage"]
        self.assertEqual([p["principal_label"] for p in result["by_principal"]],
                         ["listed-0001","listed-0002","listed-0003"])
        op = result["by_expected_role"]["operator"]
        self.assertEqual(op["principal_count"],2)
        self.assertEqual(op["observed_principal_count"],1)
        self.assertEqual(op["unobserved_principal_count"],1)
        self.assertEqual(op["matching_connection_principal_count"],1)
        self.assertEqual(op["expected_command_kind_principal_counts"]["Pause"],1)
        self.assertEqual(op["expected_command_kind_principal_counts"]["Stop"],0)
        self.assertEqual(op["principals_with_all_expected_command_kinds"],0)
        unused = result["by_principal"][2]
        self.assertEqual(unused["record_count"],0)
        self.assertEqual(unused["command_kinds_without_expected_observation"],list(engine.COMMANDS))

    def test_role_union_complete_but_no_individual_complete(self):
        actors = {"a":"operator","b":"operator"}
        rows = [record("a","ws_connect",{"role":"operator"}),
                record("b","ws_connect",{"role":"operator"})]
        rows += commands("a","command")[:3]+commands("b","command")[3:]
        result = accumulator(actors,rows)["principal_coverage"]["by_expected_role"]["operator"]
        self.assertEqual(result["role_union_command_kinds"],list(engine.COMMANDS))
        self.assertTrue(result["role_union_complete_but_no_individual_complete"])
        self.assertEqual(result["principals_with_all_expected_command_kinds"],0)

    def test_all_commands_and_matching_connection_are_separate_observations(self):
        rows = commands("a","command")
        rows += [record("b","ws_connect",{"role":"operator"})]
        result = accumulator({"a":"operator","b":"operator"},rows)
        op = result["principal_coverage"]["by_expected_role"]["operator"]
        self.assertEqual(op["principals_with_all_expected_command_kinds"],1)
        self.assertEqual(op["matching_connection_principal_count"],1)
        self.assertEqual(op["principals_with_matching_connection_and_all_expected_commands"],0)
        self.assertFalse(op["role_union_complete_but_no_individual_complete"])

    def test_viewer_role_denials_not_pre_effect_commands_are_expected(self):
        rows = [record(VIEWER,"ws_connect",{"role":"viewer"})]+commands(VIEWER,"command_denied")
        rows += [record(VIEWER,"command","Pause")]
        result = accumulator({VIEWER:"viewer"},rows)
        detail = result["principal_coverage"]["by_principal"][0]
        self.assertTrue(detail["all_expected_command_kinds_observed"])
        self.assertEqual(detail["pre_effect_commands"]["Pause"],1)
        self.assertEqual(detail["role_denied_commands"]["Pause"],1)
        self.assertEqual(result["discrepancies"]["pre_effect_commands_for_expected_viewers"],1)

    def test_managed_resume_refusal_is_not_role_denial(self):
        rows = [record(VIEWER,"command_denied",{"command":"ResumeTrading",
                                               "reason":engine.HEALTH_REFUSAL})]
        detail = accumulator({VIEWER:"viewer"},rows)["principal_coverage"]["by_principal"][0]
        self.assertEqual(detail["managed_resume_denials"],1)
        self.assertEqual(detail["role_denied_commands"]["ResumeTrading"],0)
        self.assertEqual(detail["command_kinds_with_expected_observation"],[])
        self.assertEqual(detail["command_file_prefix_observations"]["managed_refused"]["no_connection_seen"],1)

    def test_file_prefix_classification_does_not_retroactively_match(self):
        rows = [record(ADMIN,"command","Pause"),
                record(ADMIN,"ws_connect",{"role":"viewer"}),
                record(ADMIN,"command","Resume"),
                record(ADMIN,"ws_connect",{"role":"operator"}),
                record(ADMIN,"command","Stop"),
                record(ADMIN,"ws_connect",{"role":"viewer"}),
                record(ADMIN,"command","ResumeTrading")]
        result = accumulator({ADMIN:"operator"},rows)
        p = result["principal_coverage"]["by_principal"][0]
        self.assertEqual(p["command_file_prefix_observations"]["pre_effect"],
                         {"matching_role_seen":2,"other_role_only_seen":1,"no_connection_seen":1})
        self.assertEqual(result["discrepancies"]["command_records_without_preceding_actor_connection"],1)
        self.assertEqual(result["discrepancies"]["connection_role_mismatches"],2)

    def test_unlisted_principals_are_not_assigned_expected_permissions(self):
        rows = [record("z","ws_connect",{"role":"operator"}),
                record("z","command","Pause"),record("a","command","Stop")]
        result = accumulator({ADMIN:"operator"},rows)["principal_coverage"]
        first,second = result["by_principal"][1:]
        self.assertEqual(first["principal_label"],"unlisted-0001")
        self.assertEqual(second["principal_label"],"unlisted-0002")
        self.assertEqual(first["pre_effect_commands"]["Pause"],1)
        self.assertIsNone(first["matching_connection_observed"])
        self.assertIsNone(first["command_kinds_without_expected_observation"])
        self.assertEqual(first["command_file_prefix_observations"]["pre_effect"]["other_role_only_seen"],1)
        self.assertIsNone(result["by_expected_role"]["unlisted"]["role_union_command_kinds"])

    def test_anonymous_request_is_not_principal_even_if_named_in_manifest(self):
        rows = [record("anonymous","unauthorized_request",{"path":"/metrics"})]
        result = accumulator({"anonymous":"viewer"},rows)["principal_coverage"]
        self.assertEqual(result["anonymous_request_paths"]["/metrics"],1)
        self.assertEqual(result["by_principal"][0]["record_count"],0)
        self.assertEqual(result["by_expected_role"]["viewer"]["unobserved_principal_count"],1)

    def test_health_categories_reconcile(self):
        rows = [record(ADMIN,"canary_health_read",{"ready":ready,"managed":managed})
                for ready,managed in ((True,True),(False,True),(False,False))]
        p = accumulator({ADMIN:"operator"},rows)["principal_coverage"]["by_principal"][0]
        self.assertEqual(p["canary_health_reads"],{k:1 for k in coverage.HEALTH})
        self.assertFalse(p["matching_connection_observed"])

    def test_base_role_count_mismatch_refused(self):
        p = coverage.Principal("listed-0001","operator")
        p.add(record(ADMIN,"command","Pause"))
        original = accumulator({ADMIN:"operator"},[record(ADMIN,"command","Stop")])
        with self.assertRaises(ValueError):
            coverage.role_coverage([p],"operator",original["by_expected_role"]["operator"])

    def test_principal_local_accounting_corruption_refused(self):
        p = coverage.Principal("listed-0001","operator")
        p.add(record(ADMIN,"command","Pause"))
        p.prefix["pre_effect"]["no_connection_seen"] += 1
        with self.assertRaises(ValueError):
            p.report()

    def test_observed_actor_budget_enforced(self):
        with patch.object(engine,"MAX_ACTORS",1),self.assertRaises(ValueError):
            accumulator({ADMIN:"operator"},[record("a","command","Pause"),record("b","command","Stop")])


class SelectedTests(unittest.TestCase):
    def setUp(self):
        self.builder = fixtures.EvidenceTests()
        self.builder.setUp()
        self.addCleanup(self.builder.doCleanups)

    def verify(self):
        return coverage.verify(self.builder.root,self.builder.expected)

    def test_selected_report_extends_unchanged_components(self):
        original = self.builder.selected()
        result = self.verify()
        self.assertEqual(result,self.verify())
        component = dict(result["engine"])
        component.pop("principal_coverage")
        self.assertEqual(component,original["engine"])
        self.assertEqual(result["gateway"],original["gateway"])
        self.assertEqual(result["observed_coverage"],original["observed_coverage"])
        self.assertEqual(result["manifest_sha256"],self.builder.expected)
        self.assertTrue(result["recorded_principal_coverage_reviewed"])
        for flag in ("principal_identity_attested","individual_permission_matrix_qualified",
                     "connection_command_session_link_verified","runtime_configuration_verified",
                     "audit_completeness_verified","deployment_authorized"):
            self.assertIs(result[flag],False)

    def test_actor_identifiers_and_command_payloads_not_emitted(self):
        self.builder.write("engine.jsonl",encode(commands(ADMIN,"command")+
                                                 [record("private-unlisted","command","Stop")]))
        self.builder.reselect()
        raw = json.dumps(self.verify())
        for secret in (ADMIN,VIEWER,"private-unlisted","private test reason"):
            self.assertNotIn(secret,raw)

    def test_closure_replacement_refused_during_second_review(self):
        path = self.builder.root/"engine-roles.json"
        original = gateway.review_prepared
        def swap(*args):
            result = original(*args)
            other = self.builder.parent/"other"
            other.write_bytes(path.read_bytes())
            other.replace(path)
            return result
        with patch.object(gateway,"review_prepared",side_effect=swap),self.assertRaises(ValueError):
            self.verify()

    def test_invalid_engine_and_gateway_records_refused(self):
        for filename in ("engine.jsonl","gateway.jsonl"):
            original = (self.builder.root/filename).read_bytes()
            self.builder.write(filename,b'{"unexpected":true}\n')
            self.builder.reselect()
            with self.subTest(filename=filename),self.assertRaises(ValueError):
                self.verify()
            self.builder.write(filename,original)
            self.builder.reselect()

    def test_reselected_policy_changes_labels_and_expected_role(self):
        self.builder.write("engine-roles.json",serialize({"schema_version":1,
                            "actors":{ADMIN:"viewer",VIEWER:"viewer"}}))
        self.builder.reselect()
        result = self.verify()["engine"]["principal_coverage"]
        self.assertEqual(result["by_expected_role"]["operator"]["principal_count"],0)
        self.assertEqual(result["by_expected_role"]["viewer"]["principal_count"],2)
        self.assertEqual(result["by_principal"][0]["expected_role"],"viewer")

    def test_cli_output_and_redacted_refusal(self):
        command = [sys.executable,"-B",str(Path(coverage.__file__).resolve()),
                   str(self.builder.root),"--sha256"]
        good = subprocess.run(command+[self.builder.expected],capture_output=True,check=True)
        self.assertEqual(json.loads(good.stdout),self.verify())
        bad = subprocess.run(command+["0"*64],capture_output=True)
        self.assertEqual(bad.returncode,1)
        self.assertEqual(bad.stdout,b"")
        self.assertNotIn(str(self.builder.root).encode(),bad.stderr)


if __name__=="__main__":
    unittest.main()
