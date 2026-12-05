"""Selected multi-epoch IEX evidence: refusal, boundaries and identity accounting."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import review_alpaca_epochs as epochs
import review_alpaca_observation as observation
from test_review_alpaca_observation import fixture, empty_report, trade, T1


def encode(value):
    return (json.dumps(value,sort_keys=True)+"\n").encode()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def second():
    value = fixture()
    value["subscription_started_at"] = "2026-12-04T14:31:01Z"
    value["observation_started_at"] = "2026-12-04T14:31:02Z"
    value["ended_at"] = "2026-12-04T14:31:03Z"
    value["trades"][0]["trade"]["price"] = "172.6"
    return value


class ManifestTests(unittest.TestCase):
    def valid(self):
        return {"schema_version":1,"kind":"alpaca_iex_selected_epochs","epochs":[
            {"epoch":1,"sha256":"a"*64,"exit_status":0},
            {"epoch":2,"sha256":"b"*64,"exit_status":1}]}

    def test_order_and_status_preserved(self):
        value = self.valid()
        self.assertEqual(epochs.manifest(encode(value)),value["epochs"])

    def test_manifest_invalid_schema_or_duplicate(self):
        for key,bad in (("schema_version",True),("schema_version",2),
                        ("kind","different"),("epochs",[]),
                        ("epochs",self.valid()["epochs"]*3)):
            value = self.valid()
            value[key] = bad
            with self.subTest(key=key,bad=bad), self.assertRaises(ValueError):
                epochs.manifest(encode(value))
        for key,bad in (("epoch",True),("epoch",1),("exit_status",False),
                        ("exit_status",2),("sha256","a"*64),
                        ("sha256","B"*64),("sha256","../file")):
            value = self.valid()
            value["epochs"][1][key] = bad
            with self.subTest(key=key,bad=bad), self.assertRaises(ValueError):
                epochs.manifest(encode(value))

    def test_extra_fields_and_paths_refused(self):
        value = self.valid()
        value["epochs"][0]["path"] = "../secret"
        with self.assertRaises(ValueError):
            epochs.manifest(encode(value))

    def test_noncanonical_types_duplicate_keys_and_incomplete_json(self):
        raw = encode(self.valid())
        for invalid in (raw.rstrip(b"\n"),
                        raw.replace(b'"schema_version": 1',b'"schema_version": 1.0'),
                        raw.replace(b'"schema_version": 1',b'"schema_version": 1, "schema_version": 1'),
                        raw.replace(b'"exit_status": 0',b'"exit_status": NaN')):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                epochs.manifest(invalid)


class IdentityTests(unittest.TestCase):
    def test_scoped_repeated_ids_use_first_normalized_record(self):
        state = epochs.CrossEpochIDs()
        original = trade(1,"AAPL",T1,42,price="1.0")["trade"]
        matching = dict(original,price="1.00")
        different = dict(original,price="1.01")
        for epoch,value in ((1,original),(1,different),(2,matching),(2,different),(3,original)):
            state.add(epoch,value)
        result = state.report()
        self.assertEqual(result["recorded_rows"],5)
        self.assertEqual(result["distinct_recorded_trade_ids"],1)
        self.assertEqual(result["repeat_rows_in_first_occurrence_epoch"],1)
        self.assertEqual(result["rows_repeating_id_from_earlier_epoch"],3)
        self.assertEqual(result["distinct_ids_repeated_across_epochs"],1)
        self.assertEqual(result["cross_epoch_repeat_rows"],{
            epochs.ID_CLASSES[0]:2,epochs.ID_CLASSES[1]:1})
        self.assertEqual(result["rows_by_epoch"],{"1":2,"2":2,"3":1})
        self.assertEqual(result["first_seen_ids_by_epoch"],{"1":1})
        self.assertEqual(result["first_seen_to_later_epoch"],[
            {"first_seen_epoch":1,"later_epoch":2,"repeat_rows":2,"distinct_ids":1},
            {"first_seen_epoch":1,"later_epoch":3,"repeat_rows":1,"distinct_ids":1}])

    def test_origin_matrix_does_not_reassign_later_repeats(self):
        state = epochs.CrossEpochIDs()
        a = trade(1,"AAPL",T1,42)["trade"]
        b = trade(2,"AAPL",T1,43)["trade"]
        for epoch,value in ((1,a),(2,a),(2,b),(3,a),(3,b),(3,b)):
            state.add(epoch,value)
        result = state.report()
        self.assertEqual(result["first_seen_ids_by_epoch"],{"1":1,"2":1})
        self.assertEqual(result["first_seen_to_later_epoch"],[
            {"first_seen_epoch":1,"later_epoch":2,"repeat_rows":1,"distinct_ids":1},
            {"first_seen_epoch":1,"later_epoch":3,"repeat_rows":1,"distinct_ids":1},
            {"first_seen_epoch":2,"later_epoch":3,"repeat_rows":2,"distinct_ids":1}])
        self.assertEqual(result["distinct_ids_repeated_across_epochs"],2)

    def test_empty_accounting(self):
        result = epochs.CrossEpochIDs().report()
        self.assertEqual(result["recorded_rows"],0)
        self.assertEqual(result["rows_by_epoch"],{})

    def test_signed_boundary_classes(self):
        for before,after,expected in ((1,2,"advanced"),(1,1,"equal"),(2,1,"regressed"),
                                      (None,1,"missing"),(1,None,"missing")):
            with self.subTest(before=before,after=after):
                self.assertEqual(epochs.time_class(before,after),expected)
                self.assertEqual(epochs.difference(before,after),
                                 None if before is None or after is None else after-before)


class SelectedTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.digest = self.build([(fixture(),0),(second(),0)])

    def build(self, reports):
        entries = []
        for index,(value,status) in enumerate(reports,1):
            path = self.root/f"epoch-{index:02d}"
            path.mkdir(exist_ok=True)
            raw = encode(value)
            (path/"observation.json").write_bytes(raw)
            entries.append({"epoch":index,"sha256":sha(raw),"exit_status":status})
        raw = encode({"schema_version":1,"kind":"alpaca_iex_selected_epochs","epochs":entries})
        (self.root/epochs.MANIFEST).write_bytes(raw)
        return sha(raw)

    def select(self, reports):
        self.digest = self.build(reports)
        return self.verify()

    def verify(self):
        return epochs.selected(self.root,self.digest)

    def test_exact_selected_epoch_receipts_and_no_coverage_claim(self):
        result = self.verify()
        self.assertEqual(result,self.verify())
        self.assertEqual(result["manifest_sha256"],self.digest)
        self.assertEqual(result["recorded_rows_including_repeats"],8)
        self.assertEqual(result["normal_limit_and_all_symbols_epochs"],2)
        self.assertEqual(result["selected_scope"],{"AAPL":"Nasdaq","IBM":"Nyse"})
        self.assertEqual(result["stop_counts"],{"count_limit":2})
        for flag in ("actual_reconnect_verified","automatic_retry_performed",
                     "rate_limit_recovery_verified","source_completeness_verified",
                     "continuity_verified","deduplication_performed",
                     "independent_execution_verified","exit_status_authenticated",
                     "independent_provenance_verified","deployment_authorized"):
            self.assertIs(result[flag],False)
        for flag in ("selected_receipt_bytes_verified","selected_manifest_order_preserved",
                     "all_selected_report_contracts_verified"):
            self.assertIs(result[flag],True)
        cross = result["cross_epoch_id_accounting"]
        self.assertEqual(cross["AAPL"]["recorded_rows"],6)
        self.assertEqual(cross["AAPL"]["distinct_recorded_trade_ids"],1)
        self.assertEqual(cross["AAPL"]["rows_repeating_id_from_earlier_epoch"],3)
        self.assertEqual(cross["AAPL"]["cross_epoch_repeat_rows"],{
            epochs.ID_CLASSES[0]:1,epochs.ID_CLASSES[1]:2})
        self.assertEqual(cross["IBM"]["rows_repeating_id_from_earlier_epoch"],1)
        self.assertEqual(cross["IBM"]["distinct_recorded_trade_ids"],1)
        self.assertEqual(cross["IBM"]["cross_epoch_repeat_rows"][epochs.ID_CLASSES[0]],1)

    def test_wall_and_source_boundaries_are_separate(self):
        boundary = self.verify()["adjacent_selected_epochs"][0]
        self.assertEqual(boundary["recorded_end_to_next_subscription_wall_delta_ns"],10**9)
        self.assertEqual(boundary["recorded_wall_order"],"advanced")
        a = boundary["scopes"]["AAPL"]
        self.assertEqual(a["last_to_first_source_time_class"],"advanced")
        self.assertEqual(a["last_to_first_source_delta_ns"],1)
        self.assertEqual(a["previous_max_to_next_min_delta_ns"],-1)
        self.assertTrue(a["source_ranges_overlap_or_touch"])
        self.assertEqual(boundary["scopes"]["IBM"]["last_to_first_source_time_class"],"equal")

    def test_regressed_wall_clock_does_not_reorder_selected_epochs(self):
        a,b = fixture(),second()
        b["subscription_started_at"] = "2026-12-04T14:30:59Z"
        result = self.select([(a,0),(b,0)])
        boundary = result["adjacent_selected_epochs"][0]
        self.assertEqual(boundary["recorded_wall_order"],"regressed")
        self.assertEqual(boundary["recorded_end_to_next_subscription_wall_delta_ns"],-10**9)
        self.assertEqual([e["epoch"] for e in result["epochs"]],[1,2])

    def test_negative_evidence_before_later_admission_is_retained(self):
        refused = empty_report("admission_failure")
        refused["stop"]["failure"] = "limit"
        result = self.select([(refused,1),(second(),0)])
        self.assertEqual(result["admitted_epochs"],1)
        self.assertEqual(result["other_epochs"],1)
        self.assertEqual(result["failure_class_counts"],{"limit":1})
        boundary = result["adjacent_selected_epochs"][0]
        self.assertTrue(boundary["prior_access_or_rate_refusal"])
        self.assertTrue(boundary["next_admitted"])
        self.assertTrue(boundary["next_normal_limit_and_all_symbols"])
        self.assertFalse(result["rate_limit_recovery_verified"])
        for data in boundary["scopes"].values():
            self.assertEqual(data["last_to_first_source_time_class"],"missing")
            self.assertIsNone(data["source_ranges_overlap_or_touch"])

    def test_stream_failure_and_partial_scope_remain_negative(self):
        failed = empty_report("stream_failure")
        result = self.select([(fixture(),0),(failed,1),(second(),0)])
        self.assertEqual(result["admitted_epochs"],3)
        self.assertEqual(result["normal_limit_and_all_symbols_epochs"],2)
        self.assertEqual(result["failure_class_counts"],{"correction":1})
        boundary = result["adjacent_selected_epochs"][0]
        self.assertFalse(boundary["next_observed_all_symbols"])
        self.assertFalse(boundary["next_normal_limit_and_all_symbols"])
        self.assertFalse(result["actual_reconnect_verified"])

    def test_scope_changes_refused_even_if_report_individually_valid(self):
        b = second()
        b["scope"].pop("IBM")
        b["trades"] = [r for r in b["trades"] if r["trade"]["symbol"]!="IBM"]
        for index,r in enumerate(b["trades"],1):
            r["ordinal"] = index
        b["count"] = b["requested_max_trades"] = 3
        observation.review(b,0)
        self.digest = self.build([(fixture(),0),(b,0)])
        with self.assertRaisesRegex(ValueError,"scope or listing venue"):
            self.verify()

    def test_listing_identity_changes_refused(self):
        b = second()
        b["scope"]["AAPL"]["listing_venue"] = "Nyse"
        for row in b["trades"]:
            if row["trade"]["symbol"] == "AAPL":
                row["trade"]["venue"] = "Nyse"
        observation.review(b,0)
        self.digest = self.build([(fixture(),0),(b,0)])
        with self.assertRaises(ValueError):
            self.verify()

    def test_inconsistent_exit_status_or_report_counts_refused(self):
        for value,status in ((second(),1),(dict(second(),count=3),0)):
            self.digest = self.build([(fixture(),0),(value,status)])
            with self.subTest(status=status),self.assertRaises(ValueError):
                self.verify()

    def test_pinned_report_tamper_and_cross_epoch_replacement_refused(self):
        path = self.root/"epoch-01"/"observation.json"
        raw = path.read_bytes()
        path.write_bytes(raw+b" ")
        with self.assertRaises(ValueError):
            self.verify()
        path.write_bytes(raw)
        original = epochs.review_epochs
        def mutate(values):
            result = original(values)
            replacement = path.with_name("replacement")
            replacement.write_bytes(path.read_bytes())
            replacement.replace(path)
            return result
        with patch.object(epochs,"review_epochs",side_effect=mutate),self.assertRaises(ValueError):
            self.verify()

    def test_later_leaf_pinned_before_first_report_validation(self):
        path = self.root/"epoch-02"/"observation.json"
        original = observation.review
        calls = 0
        def replace_after_first(value,status):
            nonlocal calls
            result = original(value,status)
            calls += 1
            if calls == 1:
                alternate = path.with_name("replacement")
                alternate.write_bytes(path.read_bytes())
                alternate.replace(path)
            return result
        with patch.object(observation,"review",side_effect=replace_after_first), \
                self.assertRaises(ValueError):
            self.verify()
        self.assertEqual(calls,1)

    def test_symlinks_and_duplicate_selected_bytes_refused(self):
        path = self.root/"epoch-02"/"observation.json"
        path.unlink()
        path.symlink_to(self.root/"epoch-01"/"observation.json")
        with self.assertRaises((ValueError,OSError)):
            self.verify()
        path.unlink()
        self.digest = self.build([(fixture(),0),(fixture(),0)])
        with self.assertRaises(ValueError):
            self.verify()

    def test_maximum_four_epochs_and_explicit_count(self):
        reports = [(fixture(),0),(second(),0)]
        for i in (3,4):
            value = second()
            value["ended_at"] = f"2026-12-04T14:31:0{i+2}Z"
            reports.append((value,0))
        result = self.select(reports)
        self.assertEqual(result["epoch_count"],4)
        self.assertEqual(len(result["adjacent_selected_epochs"]),3)
        self.assertEqual(result["recorded_rows_including_repeats"],16)

    def test_cli_refuses_with_no_partial_report(self):
        command = [sys.executable,"-B",str(Path(epochs.__file__).resolve()),
                   "--root",str(self.root),"--sha256"]
        good = subprocess.run(command+[self.digest],capture_output=True,check=True)
        self.assertEqual(json.loads(good.stdout),self.verify())
        bad = subprocess.run(command+["0"*64],capture_output=True)
        self.assertEqual(bad.returncode,1)
        self.assertEqual(bad.stdout,b"")
        self.assertNotIn(str(self.root).encode(),bad.stderr)


if __name__ == "__main__":
    unittest.main()
