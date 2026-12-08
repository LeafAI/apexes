"""Offline selected CI evidence verification, with synthetic API fixtures."""
import argparse
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import canary_audit as audit
import review_hosted_ci as ci

HEAD = "a" * 40
START = "2026-12-08T16:00:00Z"
MID = "2026-12-08T16:01:00Z"
END = "2026-12-08T16:02:00Z"
AGGREGATE = "2026-12-08T16:03:00Z"
DONE = "2026-12-08T16:04:00Z"
ROOT = Path(__file__).resolve().parent


def step(number, name, conclusion="success"):
    return {"number": number, "name": name, "status": "completed", "conclusion": conclusion}


class SelectedAttemptTests(unittest.TestCase):
    def setUp(self):
        self.args = argparse.Namespace(repository="LeafAI/apexes", repository_id=10,
            workflow_id=20, head=HEAD, run_id=30, attempt=1, event="pull_request",
            native="not-required")
        repo = {"id": 10, "full_name": "LeafAI/apexes"}
        self.run = {"id": 30, "run_attempt": 1, "workflow_id": 20, "check_suite_id": 40,
                    "repository": repo.copy(), "head_repository": repo.copy(),
                    "head_sha": HEAD, "path": ci.WORKFLOW, "event": "pull_request",
                    "status": "completed", "conclusion": "success",
                    "created_at": START, "updated_at": DONE}
        self.jobs = [self.job(i + 100, name) for i, name in enumerate(ci.REQUIRED)]
        self.jobs.append(self.job(200, ci.SKIPPED, "skipped"))

    def job(self, job_id, name, conclusion="success"):
        steps = [step(1, "Set up job"), step(2, "Perform qualification")]
        if name == "native-selection":
            steps.append(step(3, "Select native Futures demo qualification"))
        if name == "CI Checks":
            steps.append(step(3, "Require all CI jobs to succeed"))
        return {"id": job_id, "name": name, "run_id": 30, "run_attempt": 1,
                "head_sha": HEAD, "status": "completed", "conclusion": conclusion,
                "started_at": AGGREGATE if name == "CI Checks" else MID,
                "completed_at": DONE if name == "CI Checks" else END,
                "steps": [] if conclusion == "skipped" else steps}

    def inputs(self, count=None):
        raw = audit.canonical(self.run)
        jobs = audit.canonical({"total_count": len(self.jobs) if count is None else count,
                                "jobs": self.jobs})
        self.args.run_sha256, self.args.jobs_sha256 = ci.sha(raw), ci.sha(jobs)
        return raw, jobs

    def inspect(self, count=None):
        return ci.inspect(self.args, *self.inputs(count))

    def package(self):
        raw = ci.package(self.args, *self.inputs())
        self.args.receipt_sha256 = ci.sha(raw)
        return raw

    def test_optional_native_complete_receipt_and_no_authority(self):
        raw = self.package()
        report = ci.replay(self.args, raw)
        self.assertEqual(report, self.inspect())
        self.assertEqual(set(report["jobs"]), set(ci.REQUIRED) | {ci.SKIPPED})
        self.assertTrue(report["all_expected_jobs_verified"])
        for flag in ("github_origin_attested", "latest_attempt_attested",
                     "tested_checkout_commit_attested", "workflow_definition_attested",
                     "production_qualified", "deployment_authorized", "trading_authorized"):
            self.assertIs(report[flag], False)

    def test_required_native_requires_both_architectures(self):
        self.args.native = "required"
        with self.assertRaises(ValueError):
            self.inspect()
        self.jobs.pop()
        for i, name in enumerate(ci.NATIVE):
            self.jobs.append(self.job(300+i, name))
        report = self.inspect()
        self.assertEqual(len(report["jobs"]), 7)
        self.assertNotIn(ci.SKIPPED, report["jobs"])
        self.jobs[-1]["conclusion"] = "cancelled"
        with self.assertRaises(ValueError):
            self.inspect()

    def test_reject_native_success_when_selected_policy_expects_skip(self):
        self.jobs.pop()
        for i, name in enumerate(ci.NATIVE):
            self.jobs.append(self.job(300+i, name))
        with self.assertRaises(ValueError):
            self.inspect()

    def test_run_selection_exact_repository_workflow_attempt_and_head(self):
        original = copy.deepcopy(self.run)
        cases = (("id", 31), ("run_attempt", 2), ("workflow_id", 21),
                 ("head_sha", "b"*40), ("path", ".github/workflows/release.yml"),
                 ("event", "push"), ("status", "in_progress"), ("conclusion", "failure"),
                 ("check_suite_id", True), ("repository", {"id": 11, "full_name": "LeafAI/apexes"}),
                 ("head_repository", {"id": 10, "full_name": "other/apexes"}))
        for field, replacement in cases:
            self.run = copy.deepcopy(original)
            self.run[field] = replacement
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.inspect()

    def test_mixed_attempt_head_and_job_run_refused_even_if_repinned(self):
        original = copy.deepcopy(self.jobs)
        for field, value in (("run_attempt", 2), ("head_sha", "c"*40),
                             ("run_id", 31), ("id", True), ("status", "queued"),
                             ("conclusion", "neutral")):
            self.jobs = copy.deepcopy(original)
            self.jobs[1][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.inspect()

    def test_missing_duplicate_unexpected_or_paginated_jobs(self):
        original = copy.deepcopy(self.jobs)
        with self.assertRaises(ValueError):
            self.inspect(count=len(self.jobs)+1)
        for replacement in (original[:-1], original + [self.job(300, "unselected")],
                            original[:-1] + [original[0]], original[:-1] + [self.job(100, ci.SKIPPED, "skipped")],
                            original[:-1] + [self.job(300, "unknown")]):
            self.jobs = copy.deepcopy(replacement)
            with self.assertRaises(ValueError):
                self.inspect()

    def test_skipped_job_with_steps_refuses(self):
        self.jobs[-1]["steps"] = [step(1, "unexpected")]
        with self.assertRaises(ValueError):
            self.inspect()

    def test_step_inventory_and_required_aggregate_are_verified(self):
        original = copy.deepcopy(self.jobs)
        for change in ("failure", "duplicate_number", "missing_gate", "skipped_gate", "missing_selector",
                       "no_success", "not_completed"):
            self.jobs = copy.deepcopy(original)
            gate = next(j for j in self.jobs if j["name"] == "CI Checks")
            selector = next(j for j in self.jobs if j["name"] == "native-selection")
            if change == "failure":
                gate["steps"][0]["conclusion"] = "failure"
            elif change == "duplicate_number":
                gate["steps"].append(step(1, "duplicate"))
            elif change == "missing_gate":
                gate["steps"].pop()
            elif change == "skipped_gate":
                gate["steps"][-1]["conclusion"] = "skipped"
            elif change == "missing_selector":
                selector["steps"].pop()
            elif change == "no_success":
                self.jobs[1]["steps"] = [step(1, "none", "skipped")]
            else:
                gate["steps"][0]["status"] = "queued"
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.inspect()

    def test_time_bounds_and_aggregate_causal_order(self):
        original = copy.deepcopy(self.jobs)
        for changed in ("bad_stamp", "before_run", "after_run", "regressed", "aggregate_early"):
            self.jobs = copy.deepcopy(original)
            if changed == "bad_stamp":
                self.jobs[0]["started_at"] = "2026-12-08T16:01:00+00:00"
            elif changed == "before_run":
                self.jobs[0]["started_at"] = "2026-12-08T15:59:59Z"
            elif changed == "after_run":
                self.jobs[0]["completed_at"] = "2026-12-08T16:04:01Z"
            elif changed == "regressed":
                self.jobs[0]["completed_at"] = START
            else:
                next(j for j in self.jobs if j["name"] == "CI Checks")["started_at"] = MID
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                self.inspect()

    def test_receipt_and_preimages_have_independent_pins(self):
        raw = self.package()
        for field in ("receipt_sha256", "run_sha256", "jobs_sha256", "head"):
            original = getattr(self.args, field)
            setattr(self.args, field, "f"*len(original))
            with self.subTest(field=field), self.assertRaises(ValueError):
                ci.replay(self.args, raw)
            setattr(self.args, field, original)

    def test_report_mutations_and_noncanonical_bytes_rejected_even_if_repinned(self):
        raw = self.package()
        value = audit.parse(raw, ci.MAX_RECEIPT)
        for change in ("authority", "job", "extra", "bool", "preimage"):
            altered = copy.deepcopy(value)
            if change == "authority":
                altered["report"]["deployment_authorized"] = True
            elif change == "job":
                altered["report"]["jobs"]["lint"]["id"] += 1
            elif change == "extra":
                altered["report"]["unexpected"] = "value"
            elif change == "bool":
                altered["schema_version"] = True
            else:
                altered["run_response_base64"] += "\n"
            changed = audit.canonical(altered)
            self.args.receipt_sha256 = ci.sha(changed)
            with self.subTest(change=change), self.assertRaises(ValueError):
                ci.replay(self.args, changed)
        changed = raw + b"\n"
        self.args.receipt_sha256 = ci.sha(changed)
        with self.assertRaises(ValueError):
            ci.replay(self.args, changed)

    def test_duplicate_json_and_size_limits_refuse(self):
        run, jobs = self.inputs()
        duplicate = run.replace(b'"id":30', b'"id":30,"id":30')
        self.assertNotEqual(duplicate, run)
        self.args.run_sha256 = ci.sha(duplicate)
        with self.assertRaises(ValueError):
            ci.inspect(self.args, duplicate, jobs)
        self.args.run_sha256 = ci.sha(run)
        with patch.object(ci, "MAX_JOBS", len(jobs)-1), self.assertRaises(ValueError):
            ci.inspect(self.args, run, jobs)
        with patch.object(ci, "MAX_RECEIPT", 50), self.assertRaises(ValueError):
            ci.package(self.args, run, jobs)

    def test_partial_rerun_cannot_borrow_prior_attempt_jobs(self):
        self.args.attempt = 2
        self.run["run_attempt"] = 2
        self.jobs[1]["run_attempt"] = 2
        with self.assertRaises(ValueError):
            self.inspect()
        for job in self.jobs:
            job["run_attempt"] = 2
        self.assertTrue(self.inspect()["all_expected_jobs_verified"])

    def test_cli_review_requires_no_sources_or_network_credentials(self):
        run, jobs = self.inputs()
        common = [sys.executable, str(ROOT / "review_hosted_ci.py")]
        for field in ("repository", "repository_id", "workflow_id", "head",
                      "run_id", "attempt", "event", "native", "run_sha256", "jobs_sha256"):
            common.extend(["--"+field.replace("_", "-"), str(getattr(self.args, field))])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            run_path, jobs_path = root/"run.json", root/"jobs.json"
            run_path.write_bytes(run)
            jobs_path.write_bytes(jobs)
            receipt = root/"receipt.json"
            command = common + ["retain", "--run-response", str(run_path),
                                "--jobs-response", str(jobs_path), "--output", str(receipt)]
            result = subprocess.run(command, capture_output=True, timeout=10, env={})
            self.assertEqual(result.returncode, 0, result.stderr)
            pin = result.stdout.decode().strip()
            self.assertEqual(pin, ci.sha(receipt.read_bytes()))
            self.assertEqual(receipt.stat().st_mode & 0o777, 0o600)
            run_path.unlink()
            jobs_path.unlink()
            output = root/"review.json"
            command = common + ["review", "--receipt", str(receipt), "--receipt-sha256", pin,
                                "--output", str(output)]
            result = subprocess.run(command, capture_output=True, timeout=10, env={})
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(audit.parse(output.read_bytes()), self.inspect())
            self.assertEqual(output.stat().st_mode & 0o777, 0o600)
            self.assertNotEqual(subprocess.run(command, capture_output=True, timeout=10).returncode, 0)
            symlink = root/"linked-receipt"
            symlink.symlink_to(receipt)
            command[command.index(str(receipt))] = str(symlink)
            command[-1] = str(root/"unsafe.json")
            self.assertNotEqual(subprocess.run(command, capture_output=True, timeout=10).returncode, 0)
            self.assertFalse((root/"unsafe.json").exists())


if __name__ == "__main__":
    unittest.main()
