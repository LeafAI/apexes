"""Synthetic selected backup coverage regressions; no database access."""
import copy
import json
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import unittest

import backup_inventory as b
import review_recovery_coverage as c


def point(at, key=None):
    return {"id": key or f"p{at}", "captured_at": at}


class CoverageTests(unittest.TestCase):
    def reconcile(self, result):
        self.assertEqual(result["window_seconds"], result["covered_seconds"] +
                         result["missing_predecessor_seconds"] + result["overdue_seconds"])
        self.assertEqual(result["violation_segments"],
                         len(result["violation_examples"]) + result["omitted_violation_examples"])

    def test_exact_threshold_at_window_and_capture_boundaries(self):
        result = c.coverage([point(100),point(110),point(120)],100,130,10)
        self.assertTrue(result["capture_age_coverage_met"])
        self.assertEqual(result["covered_seconds"],30)
        self.assertEqual(result["maximum_observed_known_age_seconds"],10)
        self.assertEqual(result["age_at_review_seconds"],10)
        self.assertEqual(result["points_inside_window"],3)
        self.assertIsNone(result["worst_uncovered_segment"])
        self.reconcile(result)

    def test_anchor_before_window_and_overdue_start(self):
        result = c.coverage([point(90),point(115)],100,120,8)
        self.assertEqual(result["anchor_pair_id"],"p90")
        self.assertEqual(result["overdue_seconds"],15)
        self.assertEqual(result["covered_seconds"],5)
        self.assertEqual(result["maximum_observed_known_age_seconds"],25)
        self.assertFalse(result["capture_age_coverage_met"])
        row=result["worst_uncovered_segment"]
        self.assertEqual(row["age_at_start_seconds"],10)
        self.assertEqual(row["age_at_end_seconds"],25)
        self.assertEqual(row["uncovered_seconds"],15)
        self.reconcile(result)

    def test_missing_predecessor_is_not_zero_age(self):
        result=c.coverage([point(105),point(110)],100,120,10)
        self.assertEqual(result["missing_predecessor_seconds"],5)
        self.assertIsNone(result["anchor_pair_id"])
        self.assertEqual(result["age_at_review_seconds"],10)
        self.assertFalse(result["capture_age_coverage_met"])
        row=result["violation_examples"][0]
        self.assertIsNone(row["age_at_start_seconds"])
        self.assertIsNone(row["previous_pair_id"])
        self.assertEqual(row["reason"],"no_preceding_recovery_point")
        self.reconcile(result)

    def test_empty_eligible_set_reports_entire_window_unknown(self):
        result=c.coverage([],100,120,10)
        self.assertEqual(result["missing_predecessor_seconds"],20)
        self.assertEqual(result["covered_seconds"],0)
        self.assertIsNone(result["maximum_observed_known_age_seconds"])
        self.assertIsNone(result["age_at_review_seconds"])
        self.assertIsNone(result["latest_pair_id"])
        self.assertFalse(result["capture_age_coverage_met"])
        self.reconcile(result)

    def test_point_at_review_instant_cannot_retroactively_cover_gap(self):
        result=c.coverage([point(100),point(120)],100,120,10)
        self.assertEqual(result["age_at_review_seconds"],0)
        self.assertEqual(result["overdue_seconds"],10)
        self.assertEqual(result["maximum_observed_known_age_seconds"],20)
        self.assertFalse(result["capture_age_coverage_met"])
        self.reconcile(result)

    def test_mixed_missing_and_overdue_are_distinct(self):
        result=c.coverage([point(105),point(120)],100,140,10)
        self.assertEqual(result["missing_predecessor_seconds"],5)
        self.assertEqual(result["overdue_seconds"],15)
        self.assertEqual(result["covered_seconds"],20)
        self.assertEqual(result["violation_segments"],3)
        self.assertEqual(result["worst_uncovered_segment"]["start"],120)
        self.reconcile(result)

    def test_equal_gap_tie_earliest_and_order_independent(self):
        points=[point(100),point(120),point(140)]
        result=c.coverage(points,100,160,10)
        self.assertEqual(result["worst_uncovered_segment"]["start"],100)
        self.assertEqual(result,c.coverage(list(reversed(points)),100,160,10))

    def test_bounded_examples_do_not_truncate_counts_or_worst(self):
        points=[point(100+i*10) for i in range(1000)]
        result=c.coverage(points,100,10100,2)
        self.assertEqual(result["violation_segments"],1000)
        self.assertEqual(result["omitted_violation_examples"],936)
        self.assertEqual(result["overdue_seconds"],8000)
        self.assertEqual(len(result["violation_examples"]),64)
        self.assertEqual(result["worst_uncovered_segment"]["start"],100)
        self.reconcile(result)

    def test_discrete_second_oracle(self):
        rng=random.Random(273)
        for _ in range(100):
            points=[point(t) for t in rng.sample(range(1,151),rng.randrange(0,30))]
            start,end,maximum=50,150,rng.randrange(1,30)
            counts=[0,0,0]
            for second in range(start,end):
                prior=[p["captured_at"] for p in points if p["captured_at"]<=second]
                if not prior:
                    counts[1]+=1
                elif second-max(prior)>=maximum:
                    # Age at the start of a second equal to the threshold
                    # is permitted at that instant, but exceeds it for the
                    # remainder of the second.
                    counts[2]+=1
                else:
                    counts[0]+=1
            result=c.coverage(points,start,end,maximum)
            self.assertEqual(counts,[result["covered_seconds"],result["missing_predecessor_seconds"],
                                     result["overdue_seconds"]])
            self.reconcile(result)

    def test_window_and_threshold_bounds(self):
        c.review_window(100,1,1)
        c.review_window(100,99,c.MAX_HORIZON_SECONDS)
        for args in [(100,100,1),(100,0,1),(100,50,0),(100,50,True),
                     (100,50,c.MAX_HORIZON_SECONDS+1),
                     (c.MAX_HORIZON_SECONDS+2,1,1),(True,1,1)]:
            with self.subTest(args=args),self.assertRaises(ValueError):
                c.review_window(*args)


class SelectedInventoryTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        self.now=200*b.DAY
        self.policy={
            "schema_version":1,"policy_id":"fixture-policy","deployment":"fixture",
            "reviewer":"fixture-reviewer","min_pairs":2,"min_age_days":7,
            "max_latest_age_hours":48,"max_restore_age_days":30,
            "max_pair_skew_seconds":10,"holds":[],
        }
        self.inventory={"schema_version":1,"deployment":"fixture","pairs":[
            self.pair("old",40,31),self.pair("middle",20,0),
            self.pair("new",1,0),
        ]}
        self.policy_path=self.root/"policy.json"
        self.inventory_path=self.root/"inventory.json"

    def file(self,name,data):
        (self.root/name).write_bytes(data)
        return {"file":name,"bytes":len(data),"sha256":b.digest(data)}

    def pair(self,key,age,restore_age):
        result={"id":key}
        capture=self.now-age*b.DAY
        for i,engine in enumerate(b.ENGINES):
            result[engine]={"kind":"full","captured_at":capture+i*10,
                            **self.file(key+"-"+engine,(key+engine).encode())}
        receipt={"schema_version":1,"deployment":"fixture","pair_id":key,
                 "artifacts":{engine:result[engine]["sha256"] for engine in b.ENGINES},
                 "restored_at":self.now-restore_age*b.DAY,"reviewer":"fixture",
                 "result":"passed"}
        result["restore_evidence"]=self.file(key+"-receipt.json",b.canonical(receipt))
        return result

    def select(self):
        p,i=b.canonical(self.policy),b.canonical(self.inventory)
        self.policy_path.write_bytes(p)
        self.inventory_path.write_bytes(i)
        return b.digest(p),b.digest(i)

    def review(self, start_age=40, maximum_age=20):
        p,i=self.select()
        return c.review(self.policy_path,p,self.inventory_path,i,self.root,
                        self.now,self.now-start_age*b.DAY,maximum_age*b.DAY)

    def test_stale_restore_removes_point_only_from_fresh_coverage(self):
        result=self.review()
        self.assertTrue(result["retention_inventory_ready"])
        self.assertTrue(result["all_validated_pairs"]["capture_age_coverage_met"])
        self.assertFalse(result["fresh_restore_pairs"]["capture_age_coverage_met"])
        self.assertEqual(result["fresh_restore_pairs"]["missing_predecessor_seconds"],20*b.DAY)
        self.assertEqual(result["stale_restore_pair_count"],1)
        self.assertFalse(result["review_thresholds_met"])
        self.assertEqual(result["all_validated_pairs"]["anchor_capture_at"],self.now-40*b.DAY)
        for key in ("atomic_database_consistency_verified","point_in_time_recovery_verified",
                    "historical_restore_availability_verified","actual_rpo_verified",
                    "actual_rto_verified","production_qualified","deletion_authorized"):
            self.assertIs(result[key],False)
        self.assertIs(result["artifact_bytes_verified"],True)

    def test_fresh_window_and_retention_thresholds_are_separate(self):
        result=self.review(start_age=20)
        self.assertTrue(result["review_thresholds_met"])
        self.policy["min_pairs"]=3
        result=self.review(start_age=20)
        self.assertTrue(result["fresh_restore_pairs"]["capture_age_coverage_met"])
        self.assertFalse(result["retention_inventory_ready"])
        self.assertFalse(result["review_thresholds_met"])

    def test_review_instant_restore_freshness_boundary(self):
        pair=self.inventory["pairs"][0]
        receipt=json.loads((self.root/pair["restore_evidence"]["file"]).read_bytes())
        receipt["restored_at"]=self.now-30*b.DAY
        pair["restore_evidence"]=self.file("old-receipt.json",b.canonical(receipt))
        result=self.review()
        self.assertEqual(result["stale_restore_pair_count"],0)
        self.assertTrue(result["review_thresholds_met"])

    def test_tampered_artifact_wrong_receipt_and_skew_refused(self):
        pair=self.inventory["pairs"][0]
        path=self.root/pair["postgres"]["file"]
        raw=path.read_bytes()
        path.write_bytes(b"x"*len(raw))
        with self.assertRaises(ValueError):
            self.review()
        path.write_bytes(raw)
        pair["clickhouse"]["captured_at"]+=1
        with self.assertRaises(ValueError):
            self.review()
        pair["clickhouse"]["captured_at"]-=1
        receipt=json.loads((self.root/pair["restore_evidence"]["file"]).read_bytes())
        receipt["artifacts"]["postgres"]="a"*64
        pair["restore_evidence"]=self.file("old-receipt.json",b.canonical(receipt))
        with self.assertRaises(ValueError):
            self.review()

    def test_digest_substitution_and_unknown_hold_refused(self):
        p,i=self.select()
        with self.assertRaises(ValueError):
            c.review(self.policy_path,p,self.inventory_path,p,self.root,
                     self.now,self.now-b.DAY,b.DAY)
        self.policy["holds"]=["absent"]
        with self.assertRaises(ValueError):
            self.review()

    def test_cli_distinguishes_threshold_failure_from_refusal(self):
        p,i=self.select()
        args=[sys.executable,"-B",str(Path(c.__file__)),"--policy",str(self.policy_path),
              "--policy-sha256",p,"--inventory",str(self.inventory_path),
              "--inventory-sha256",i,"--artifact-root",str(self.root),
              "--as-of",str(self.now),"--window-start",str(self.now-20*b.DAY),
              "--maximum-capture-age-seconds",str(20*b.DAY)]
        before={f.name:f.read_bytes() for f in self.root.iterdir()}
        run=subprocess.run(args,capture_output=True,timeout=10)
        self.assertEqual(run.returncode,0,run.stderr)
        result=json.loads(run.stdout)
        self.assertTrue(result["review_thresholds_met"])
        self.assertEqual(run.stdout,subprocess.run(args,capture_output=True,timeout=10).stdout)
        args[-1]=str(b.DAY)
        run=subprocess.run(args,capture_output=True,timeout=10)
        self.assertEqual(run.returncode,1)
        self.assertFalse(json.loads(run.stdout)["review_thresholds_met"])
        self.assertEqual(before,{f.name:f.read_bytes() for f in self.root.iterdir()})
        args[args.index("--inventory-sha256")+1]="f"*64
        run=subprocess.run(args,capture_output=True,timeout=10)
        self.assertEqual(run.returncode,2)
        self.assertEqual(run.stdout,b"")


if __name__=="__main__":
    unittest.main()
