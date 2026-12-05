"""Recorded-clock chronology and selected-session regressions."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import review_audit_chronology as chronology
import review_audit_evidence_set as evidence
import review_engine_audit as engine
import review_gateway_audit as common
from test_review_audit_evidence_set import ADMIN, VIEWER, engine_rows, manifest
from test_review_engine_audit import record as engine_record, encode as encode_engine
from test_review_gateway_audit import access, opened, closed, encode, FIRST, SECOND
from test_review_gateway_audit_policy import document, serialize, sha

BASE = "2026-12-04T01:02:03"
T0 = BASE+"Z"
T1 = BASE+".000000001Z"
T2 = BASE+".000000002Z"
T3 = BASE+".000000003Z"


def stamp(row, ts):
    return {**row, "ts": ts}


class ClockTests(unittest.TestCase):
    def test_nanosecond_precision_and_equivalent_offsets(self):
        self.assertEqual(chronology.timestamp_ns(T1)-chronology.timestamp_ns(T0),1)
        self.assertEqual(chronology.timestamp_ns("2026-12-04T10:02:03.000000001+09:00"),
                         chronology.timestamp_ns(T1))
        self.assertEqual(chronology.timestamp_ns("2026-12-03T20:02:03.000000001-05:00"),
                         chronology.timestamp_ns(T1))
        self.assertEqual(chronology.timestamp_ns("1969-12-31T23:59:59.999999999Z"),-1)
        self.assertEqual(chronology.timestamp_ns("1970-01-01T00:00:00Z"),0)

    def test_invalid_calendar_clock_and_fraction(self):
        for bad in ("2026-02-30T01:00:00Z","2026-12-04T24:00:00Z",
                    "2026-12-04T01:02:60Z",BASE+".0000000001Z",
                    BASE+"+24:00",BASE,1,None):
            with self.subTest(bad=bad),self.assertRaises(ValueError):
                chronology.timestamp_ns(bad)

    def test_file_order_not_sorted(self):
        series = chronology.ClockSeries()
        for value in (10,12,12,7,11):
            series.add(value)
        result = series.report()
        self.assertEqual(result["adjacent_timestamp_order_counts"],
                         {"advanced":2,"equal":1,"regressed":1})
        self.assertEqual(result["adjacent_recorded_clock_deltas"],
                         {"count":4,"minimum_ns":-5,"maximum_ns":4,"sum_ns":1})
        self.assertEqual(result["largest_backward_step_ns"],5)
        self.assertEqual(result["recorded_timestamp_span_ns"],5)
        self.assertEqual(result["first_recorded_unix_ns"],10)
        self.assertEqual(result["last_recorded_unix_ns"],11)

    def test_empty_and_single_clock_series(self):
        series = chronology.ClockSeries()
        empty = series.report()
        self.assertEqual(empty["records"],0)
        self.assertIsNone(empty["recorded_timestamp_span_ns"])
        self.assertIsNone(empty["largest_backward_step_ns"])
        series.add(3)
        single = series.report()
        self.assertEqual(single["recorded_timestamp_span_ns"],0)
        self.assertEqual(single["adjacent_recorded_clock_deltas"]["count"],0)

    def test_clock_action_reconciliation(self):
        timeline = chronology.Timelines(("first","second"))
        timeline.add("first",10)
        timeline.add("second",9)
        timeline.add("first",11)
        result = timeline.report({"first":2,"second":1})
        self.assertEqual(result["overall"]["adjacent_timestamp_order_counts"]["regressed"],1)
        self.assertEqual(result["by_action"]["first"]["adjacent_timestamp_order_counts"]["advanced"],1)
        with self.assertRaises(ValueError):
            timeline.report({"first":1,"second":2})


class SelectedTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.engine = [stamp(row, ts) for row,ts in
                       zip(engine_rows(),(T2,T1,T3,T3,T0,T1))]
        self.gateway = [stamp(access(),T2), stamp(opened(FIRST),T2),
                        stamp(opened(SECOND,replay=True),T0),
                        stamp(closed(FIRST),T1),
                        stamp(closed(SECOND,replay=True,reason="lagged"),T3),
                        stamp(access("metrics","denied",False,401),T3)]
        self.write()

    def write(self):
        files = {"engine.jsonl":encode_engine(self.engine),
                 "engine-roles.json":serialize({"schema_version":1,
                                               "actors":{ADMIN:"operator",VIEWER:"viewer"}}),
                 "gateway.jsonl":encode(self.gateway),
                 "gateway-policy.json":serialize(document())}
        for name,raw in files.items():
            (self.root/name).write_bytes(raw)
        raw = serialize(manifest({name:sha(data) for name,data in files.items()}))
        (self.root/evidence.MANIFEST).write_bytes(raw)
        self.digest = sha(raw)

    def verify(self):
        return chronology.verify(self.root,self.digest)

    def test_existing_selected_component_results_unchanged(self):
        result = self.verify()
        original = evidence.verify(self.root,self.digest)
        for key in ("engine","gateway"):
            self.assertEqual({k:v for k,v in result[key].items() if k!="recorded_chronology"},
                             original[key])
        self.assertEqual(result["observed_coverage"],original["observed_coverage"])
        self.assertEqual(result["discrepancy_observed"],original["discrepancy_observed"])

    def test_engine_action_and_role_chronology(self):
        result = self.verify()["engine"]["recorded_chronology"]
        self.assertEqual(result["overall"]["records"],6)
        self.assertEqual(result["overall"]["adjacent_timestamp_order_counts"],
                         {"advanced":2,"equal":1,"regressed":2})
        self.assertEqual(result["overall"]["largest_backward_step_ns"],3)
        self.assertEqual(result["by_expected_role"]["operator"]["records"],4)
        self.assertEqual(result["by_expected_role"]["viewer"]["records"],2)
        self.assertEqual(result["by_action"]["command"]["adjacent_timestamp_order_counts"]["regressed"],1)
        self.assertEqual(result["by_expected_role"]["unlisted"]["records"],0)

    def test_anonymous_request_not_conflated_with_expected_role(self):
        self.engine.append(stamp(engine_record("anonymous","unauthorized_request",{"path":"/metrics"}),T3))
        self.engine.append(stamp(engine_record("unknown","command","Stop"),T3))
        self.write()
        roles = self.verify()["engine"]["recorded_chronology"]["by_expected_role"]
        self.assertEqual(roles["anonymous_request"]["records"],1)
        self.assertEqual(roles["unlisted"]["records"],1)

    def test_uuid_paired_session_differences_and_negative_clock(self):
        result = self.verify()["gateway"]["recorded_chronology"]
        sessions = result["session_recorded_wall_differences"]
        self.assertEqual(sessions["paired_close_minus_open_recorded_wall_ns"],
                         {"count":2,"minimum_ns":-1,"maximum_ns":3,"sum_ns":2})
        self.assertEqual(sessions["paired_timestamp_order_counts"],
                         {"advanced":1,"equal":0,"regressed":1})
        self.assertEqual(sessions["by_close_reason"]["peer_close"]["sum_ns"],-1)
        self.assertEqual(sessions["by_close_reason"]["lagged"]["sum_ns"],3)
        self.assertEqual(sessions["by_replay_requested"]["requested"]["sum_ns"],3)
        self.assertEqual(sessions["by_recorded_actor_category"]["market-shared"]["count"],2)
        self.assertFalse(sessions["elapsed_session_duration_verified"])
        self.assertEqual(result["by_route"]["market"]["records"],5)
        self.assertEqual(result["by_route"]["metrics"]["records"],1)

    def test_zero_and_unclosed_session_not_fabricated(self):
        self.gateway = [stamp(opened(FIRST),T1),stamp(closed(FIRST),T1),
                        stamp(opened(SECOND,actor="anonymous"),T3)]
        self.write()
        result = self.verify()["gateway"]["recorded_chronology"]["session_recorded_wall_differences"]
        self.assertEqual(result["without_recorded_close"],1)
        self.assertEqual(result["paired_timestamp_order_counts"]["equal"],1)
        self.assertEqual(result["by_recorded_actor_category"]["anonymous"]["count"],0)
        self.assertIsNone(result["by_recorded_actor_category"]["anonymous"]["minimum_ns"])

    def test_gateway_lifecycle_admission_not_weakened(self):
        for rows in ([closed(FIRST)],[opened(FIRST),opened(FIRST)],
                     [opened(FIRST),closed(FIRST,replay=True)]):
            self.gateway = rows
            self.write()
            with self.subTest(rows=rows),self.assertRaises(ValueError):
                self.verify()

    def test_invalid_engine_command_still_refused(self):
        self.engine.append(engine_record(ADMIN,"command","NotACommand"))
        self.write()
        with self.assertRaises(ValueError):
            self.verify()

    def test_no_cross_service_clock_or_causality_claim(self):
        result = self.verify()
        for key in ("wall_clock_synchronization_verified","causal_order_verified",
                    "session_elapsed_duration_verified","cross_service_request_correlation_verified",
                    "command_application_verified","audit_completeness_verified",
                    "independently_attested","deployment_authorized"):
            self.assertIs(result[key],False)
        self.assertTrue(result["recorded_chronology_diagnostics_performed"])

    def test_tampered_selected_bytes_refused(self):
        path = self.root/"gateway.jsonl"
        path.write_bytes(path.read_bytes()+b"\n")
        with self.assertRaises(ValueError):
            self.verify()

    def test_mutation_during_review_refused(self):
        original = chronology.gateway_review
        def mutate(audit,policy):
            result = original(audit,policy)
            path = self.root/"engine.jsonl"
            path.write_bytes(path.read_bytes()+b"\n")
            return result
        with patch.object(chronology,"gateway_review",side_effect=mutate),self.assertRaises(ValueError):
            self.verify()

    def test_no_actor_names_or_session_ids_in_diagnostics(self):
        result = self.verify()
        raw = json.dumps({key:result[key]["recorded_chronology"] for key in ("engine","gateway")})
        for identifier in (ADMIN,VIEWER,FIRST,SECOND):
            self.assertNotIn(identifier,raw)


if __name__ == "__main__":
    unittest.main()
