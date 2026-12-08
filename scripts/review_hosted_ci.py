#!/usr/bin/env python3
"""Retain and independently replay a selected GitHub CI attempt.

API bytes are local evidence, not signed attestations or authority to
deploy. The selected PR head is not necessarily the tested merge tree.
"""
import argparse
import base64
from contextlib import ExitStack
from datetime import datetime
import hashlib
from pathlib import Path
import re
import sys

import canary_audit as audit
import production_release_gate as gate

MAX_RUN = 512 * 1024
MAX_JOBS = 4 * 1024 * 1024
MAX_RECEIPT = 7 * 1024 * 1024
WORKFLOW = ".github/workflows/ci.yml"
REQUIRED = ("native-selection", "lint", "test", "docker", "CI Checks")
NATIVE = ("Native macOS (arm64)", "Native macOS (x86_64)")
SKIPPED = "Native macOS ($" + "{" * 2 + " matrix.arch " + "}" * 2 + ")"
require = audit.require


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def integer(value, message):
    require(type(value) is int and 0 < value < 2**63, message)
    return value


def stamp(value):
    require(type(value) is str and re.fullmatch(
        r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", value), "invalid GitHub UTC timestamp")
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def text(value, limit=256):
    require(type(value) is str and 0 < len(value) <= limit and value.strip() == value
            and value.isprintable(), "invalid GitHub text field")
    return value


def selection(args):
    require(type(args.repository) is str and re.fullmatch(
        r"[A-Za-z0-9_.-]{1,100}/[A-Za-z0-9_.-]{1,100}", args.repository),
        "invalid selected repository")
    require(type(args.head) is str and gate.COMMIT.fullmatch(args.head),
            "invalid selected Git head")
    require(args.event in ("pull_request", "push"), "unsupported selected event")
    require(args.native in ("required", "not-required"), "explicit native policy required")
    return {"repository": args.repository, "repository_id": integer(args.repository_id, "repository ID"),
            "workflow_id": integer(args.workflow_id, "workflow ID"), "workflow_path": WORKFLOW,
            "head_sha": args.head, "run_id": integer(args.run_id, "run ID"),
            "run_attempt": integer(args.attempt, "run attempt"), "event": args.event,
            "native_policy": args.native}


def repository(value, selected):
    require(type(value) is dict and value.get("full_name") == selected["repository"]
            and integer(value.get("id"), "repository ID") == selected["repository_id"],
            "repository identity differs")


def required_step(steps, name):
    found = [step for step in steps if step["name"] == name]
    require(len(found) == 1 and found[0]["conclusion"] == "success",
            "required CI step did not succeed")


def verified_job(job, selected, run_start, run_end, expected):
    require(type(job) is dict, "invalid job object")
    job_id = integer(job.get("id"), "invalid job ID")
    name = text(job.get("name"))
    require(name in expected, "unknown CI job")
    require(integer(job.get("run_id"), "job run ID") == selected["run_id"]
            and integer(job.get("run_attempt"), "job attempt") == selected["run_attempt"]
            and job.get("head_sha") == selected["head_sha"], "job selection differs")
    require(job.get("status") == "completed" and job.get("conclusion") == expected[name],
            "CI job did not complete with expected result")
    start, end = stamp(job.get("started_at")), stamp(job.get("completed_at"))
    require(run_start <= start <= end <= run_end, "job time outside selected run")
    steps = job.get("steps")
    require(type(steps) is list and len(steps) <= 512, "invalid CI step inventory")
    numbers, normalized = set(), []
    for step in steps:
        require(type(step) is dict, "invalid CI step")
        number = integer(step.get("number"), "step number")
        step_name = text(step.get("name"), 1024)
        require(number not in numbers, "duplicate CI step number")
        numbers.add(number)
        require(step.get("status") == "completed" and step.get("conclusion") in ("success", "skipped"),
                "CI step did not complete successfully")
        normalized.append({"number": number, "name": step_name, "conclusion": step["conclusion"]})
    if expected[name] == "skipped":
        require(not normalized, "skipped matrix has executed steps")
    else:
        require(any(s["conclusion"] == "success" for s in normalized),
                "successful job has no successful steps")
        if name == "native-selection":
            required_step(normalized, "Select native Futures demo qualification")
        if name == "CI Checks":
            required_step(normalized, "Require all CI jobs to succeed")
    return {"id": job_id, "name": name, "conclusion": expected[name],
            "started_at": job["started_at"], "completed_at": job["completed_at"],
            "steps": sorted(normalized, key=lambda s: s["number"])}


def inspect(args, run_raw, jobs_raw):
    selected = selection(args)
    require(sha(run_raw) == audit.sha(args.run_sha256), "selected run bytes differ")
    require(sha(jobs_raw) == audit.sha(args.jobs_sha256), "selected jobs bytes differ")
    run = audit.parse(run_raw, MAX_RUN)
    jobs = audit.parse(jobs_raw, MAX_JOBS)
    require(type(run) is dict and type(jobs) is dict, "invalid GitHub responses")
    repository(run.get("repository"), selected)
    repository(run.get("head_repository"), selected)
    for key, field in (("id", "run_id"), ("run_attempt", "run_attempt"),
                       ("workflow_id", "workflow_id")):
        require(integer(run.get(key), key) == selected[field], "run selection differs")
    require(run.get("head_sha") == selected["head_sha"] and run.get("event") == selected["event"]
            and run.get("path") == WORKFLOW, "run workflow or head differs")
    require(run.get("status") == "completed" and run.get("conclusion") == "success",
            "selected attempt is not successful")
    suite = integer(run.get("check_suite_id"), "invalid check suite")
    start, end = stamp(run.get("created_at")), stamp(run.get("updated_at"))
    require(start <= end, "run time regressed")
    expected = dict.fromkeys(REQUIRED, "success")
    expected.update(dict.fromkeys(NATIVE, "success") if args.native == "required"
                    else {SKIPPED: "skipped"})
    rows = jobs.get("jobs")
    require(type(rows) is list and len(rows) == len(expected)
            and integer(jobs.get("total_count"), "job count") == len(rows),
            "missing, extra or paginated CI jobs")
    result = {}
    ids = set()
    for job in rows:
        checked = verified_job(job, selected, start, end, expected)
        require(checked["name"] not in result and checked["id"] not in ids,
                "duplicate CI job name or ID")
        result[checked["name"]] = checked
        ids.add(checked["id"])
    require(set(result) == set(expected), "CI inventory incomplete")
    aggregate_start = stamp(result["CI Checks"]["started_at"])
    require(all(stamp(job["completed_at"]) <= aggregate_start
                for name, job in result.items() if name != "CI Checks"),
            "aggregate job precedes prerequisite completion")
    return {"schema_version": 1, "kind": "selected_hosted_ci_attempt_review",
            "selection": selected, "run_sha256": args.run_sha256, "jobs_sha256": args.jobs_sha256,
            "check_suite_id": suite, "run_created_at": run["created_at"], "run_updated_at": run["updated_at"],
            "jobs": result, "all_expected_jobs_verified": True,
            "github_origin_attested": False, "latest_attempt_attested": False,
            "tested_checkout_commit_attested": False, "workflow_definition_attested": False,
            "production_qualified": False, "deployment_authorized": False, "trading_authorized": False}


def package(args, run_raw, jobs_raw):
    report = inspect(args, run_raw, jobs_raw)
    raw = audit.canonical({"schema_version": 1, "report": report,
        "run_response_base64": base64.b64encode(run_raw).decode("ascii"),
        "jobs_response_base64": base64.b64encode(jobs_raw).decode("ascii")})
    require(len(raw) <= MAX_RECEIPT, "receipt exceeds bounds")
    return raw


def decode(value, maximum):
    require(type(value) is str and len(value) <= 4 * ((maximum + 2) // 3),
            "invalid retained preimage")
    raw = base64.b64decode(value, validate=True)
    require(0 < len(raw) <= maximum and base64.b64encode(raw).decode("ascii") == value,
            "noncanonical retained preimage")
    return raw


def replay(args, raw):
    require(sha(raw) == audit.sha(args.receipt_sha256), "selected receipt differs")
    value = audit.parse(raw, MAX_RECEIPT)
    require(type(value) is dict and set(value) == {
        "schema_version", "report", "run_response_base64", "jobs_response_base64"}
        and type(value["schema_version"]) is int and value["schema_version"] == 1,
        "invalid receipt schema")
    run = decode(value["run_response_base64"], MAX_RUN)
    jobs = decode(value["jobs_response_base64"], MAX_JOBS)
    require(package(args, run, jobs) == raw, "receipt report differs from retained evidence")
    return value["report"]


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    for field in ("repository", "head", "event", "native", "run-sha256", "jobs-sha256"):
        p.add_argument("--" + field, required=True)
    for field in ("repository-id", "workflow-id", "run-id", "attempt"):
        p.add_argument("--" + field, required=True, type=int)
    sub = p.add_subparsers(dest="action", required=True)
    export = sub.add_parser("retain", allow_abbrev=False)
    export.add_argument("--run-response", type=Path, required=True)
    export.add_argument("--jobs-response", type=Path, required=True)
    export.add_argument("--output", type=Path, required=True)
    review = sub.add_parser("review", allow_abbrev=False)
    review.add_argument("--receipt", type=Path, required=True)
    review.add_argument("--receipt-sha256", required=True)
    review.add_argument("--output", type=Path, required=True)
    return p


def main():
    args = parser().parse_args()
    try:
        with ExitStack() as stack:
            if args.action == "retain":
                run, _ = stack.enter_context(audit.pinned_regular(args.run_response, MAX_RUN, args.run_sha256))
                jobs, _ = stack.enter_context(audit.pinned_regular(args.jobs_response, MAX_JOBS, args.jobs_sha256))
                result = package(args, run, jobs)
            else:
                raw, _ = stack.enter_context(audit.pinned_regular(args.receipt, MAX_RECEIPT, args.receipt_sha256))
                result = audit.canonical(replay(args, raw))
        audit.write_exclusive(args.output, result)
        print(sha(result))
        return 0
    except (ValueError, TypeError, KeyError, OSError, OverflowError, RecursionError):
        print("Selected hosted CI attempt review refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
