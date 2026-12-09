#!/usr/bin/env python3
"""Synthetic integration campaign driven by the Cargo-built native verifiers.

Only the paired live capture is a test double. Both historical Rust binaries,
the dataset sealer, the custody signatures, and the combined review CLI are
real. This script is intentionally a test harness, not an operator evidence
collector. It must never be used to claim actual production qualification.
"""
import argparse
from contextlib import contextmanager
import copy
import json
from pathlib import Path
import subprocess
import sys

import attest_historical_rule_source as archive
import canary_audit as audit
import review_context_evidence as evidence
import review_context_observation_evidence as observations
import review_context_qualification as review
from test_attest_historical_rule_source import Campaign, file_digest
from test_review_context_evidence import EvidenceTests


@contextmanager
def changed(path, raw):
    original = path.read_bytes()
    path.write_bytes(raw)
    try:
        yield
    finally:
        path.write_bytes(original)


def check(condition, reason):
    if not condition:
        raise AssertionError(reason)


class NativeCampaign:
    def __init__(self, root, archive_verifier, coverage_verifier):
        self.root = root
        self.archive_verifier = archive_verifier.resolve(strict=True)
        self.coverage_verifier = coverage_verifier.resolve(strict=True)
        self.archives = root / "archives"
        self.capture = root / "capture"
        # Reuse the existing explicitly synthetic paired live fixture,
        # without its fake historical verifiers or generated receipts.
        live = EvidenceTests("test_complete_replay_and_declared_partition_do_not_establish_source_truth")
        live.root = root
        live.create_capture("capital", self.capture)
        self.base = {
            "schema_version": 1, "kind": "selected_f0403_context_evidence",
            "revision": "a" * 40, "current": live.current_pins,
            "historical": {
                "from": "2026-01-01T00:00:00Z",
                "until_exclusive": "2026-01-04T00:00:00Z",
                "verifier_sha256": file_digest(self.archive_verifier),
                "slices": [],
            },
        }
        self.custody_keys = []
        for index in range(2):
            directory = self.archives / f"{index:03d}"
            keys = root / f"custody-{index}"
            keys.mkdir(mode=0o700)
            selection = directory / "selection.json"
            pin = json.loads(selection.read_bytes())["expected_sha256"]
            campaign = Campaign(keys, selection, directory / "declaration.json",
                                directory / "response.json", pin, self.archive_verifier)
            campaign.collect()
            campaign.review()
            verified = campaign.verify()
            check(verified["native_rule_comparison_verified"] is True,
                  "native archive comparison not established")
            check(verified["native_receipt"]["selected_modeled_rules_match"] is True,
                  "archive arithmetic not established")
            check(verified["native_receipt"]["independent_external_source_authenticated"] is False,
                  "synthetic archive overclaim")
            self.custody_keys.append(campaign)
            for field in ("collector_public_key", "collector_signature",
                          "reviewer_public_key", "reviewer_signature"):
                (directory / evidence.ARCHIVE_FILES[field]).write_bytes(
                    getattr(campaign.args, field).read_bytes())
            self.base["historical"]["slices"].append(
                {field: getattr(campaign.args, field) for field in evidence.SLICE_FIELDS})
        self.base_path = root / "combined-selection.json"
        self.selection_path = root / "observation-selection.json"
        self.output = root / "output.json"
        self.dataset = root / "good"
        self.spec = {
            "schema_version": 1, "kind": "selected_f0403_observation_evidence",
            "coverage_verifier_sha256": file_digest(self.coverage_verifier),
        }
        self.reset_dataset(self.dataset)
        self.pin()
        self.negative_cases = 0

    def reset_dataset(self, dataset):
        self.dataset = dataset
        self.spec["manifest_sha256"] = (dataset / "manifest.sha256").read_text()
        self.spec["events_sha256"] = (dataset / "events.sha256").read_text()

    def pin(self):
        raw = audit.canonical(self.base)
        self.base_path.write_bytes(raw)
        self.spec["evidence_selection_sha256"] = review.digest(raw)
        raw = audit.canonical(self.spec)
        self.selection_path.write_bytes(raw)
        self.pin_value = review.digest(raw)

    def cli(self, pin=None, output=False):
        command = [
            sys.executable, "-B", "-W", "error::ResourceWarning",
            str(Path(observations.__file__)),
            "--selection", str(self.selection_path),
            "--selection-sha256", pin or self.pin_value,
            "--evidence-selection", str(self.base_path),
            "--capture", str(self.capture), "--archives", str(self.archives),
            "--archive-verifier", str(self.archive_verifier),
            "--coverage-verifier", str(self.coverage_verifier),
            "--manifest", str(self.dataset / "manifest.json"),
            "--events", str(self.dataset / "events.json"),
        ]
        if output:
            command += ["--output", str(self.output)]
        return subprocess.run(command, capture_output=True, timeout=180, check=False)

    def refuse(self, case, pin=None):
        result = self.cli(pin, output=True)
        check(result.returncode != 0, f"accepted invalid fixture: {case}")
        check(not result.stdout and not self.output.exists(),
              f"partial result emitted: {case}")
        self.negative_cases += 1

    @contextmanager
    def selected_change(self, spec=None, base=None, dataset=None):
        previous = (copy.deepcopy(self.spec), copy.deepcopy(self.base), self.dataset)
        try:
            if spec:
                self.spec.update(spec)
            if base:
                base(self.base)
            if dataset is not None:
                self.reset_dataset(dataset)
            self.pin()
            yield
        finally:
            self.spec, self.base, self.dataset = previous
            self.pin()

    def positive(self):
        result = self.cli(output=True)
        check(result.returncode == 0, f"native combined review refused: {result.stderr!r}")
        report = json.loads(self.output.read_bytes())
        check(self.output.stat().st_mode & 0o777 == 0o600, "receipt not private")
        self.output.unlink()
        second = self.cli()
        check(second.returncode == 0 and json.loads(second.stdout) == report,
              "native combined review is not deterministic")
        check(report["same_signed_archive_partition_verified"] is True,
              "archive partition not bound")
        check(report["selected_observation_rule_coverage_verified"] is True,
              "coverage not verified")
        for key in (*evidence.NEGATIVE, *observations.NEGATIVE):
            check(report[key] is False, f"unsupported qualification: {key}")
        coverage = report["coverage"]
        check(coverage["event_count"] == 4 and coverage["empty_dataset_partitions"] == 1,
              "manifest counts not preserved")
        check([row["event_count"] for row in coverage["slices"]] == [2, 2],
              "wrong event partition")
        check(coverage["slices"][1]["first_observation_at"] == "2026-01-03T00:00:00Z",
              "boundary event not assigned to new rules")
        check(coverage["slices"][1]["last_observation_at"] ==
              "2026-01-03T23:59:59.999999999Z", "nanosecond boundary lost")
        check(report["coverage_verifier_sha256"] == self.spec["coverage_verifier_sha256"],
              "coverage executable not bound")
        check(report["native_coverage_receipt_sha256"] == review.digest(audit.canonical(coverage)),
              "native receipt commitment mismatch")
        check(str(self.root).encode() not in audit.canonical(report)
              and b"fixture-secret" not in audit.canonical(report), "private fixture leaked")
        return report

    def negative(self):
        self.refuse("outer pin mismatch", "f" * 64)
        with self.selected_change(spec={"manifest_sha256": "f" * 64}):
            self.refuse("manifest commitment mismatch")
        manifest = self.dataset / "manifest.json"
        # Even repinning a bytewise noncanonical native manifest cannot
        # make it the canonical manifest selected by the Rust verifier.
        altered = manifest.read_bytes() + b" "
        with changed(manifest, altered), self.selected_change(spec={
                "manifest_sha256": review.digest(observations.MANIFEST_DOMAIN + altered)}):
            self.refuse("noncanonical manifest repinned")
        events = self.dataset / "events.json"
        with changed(events, events.read_bytes() + b" "):
            self.refuse("event raw pin mismatch")
        rows = json.loads(events.read_bytes())
        forged = copy.deepcopy(rows)
        # The exact native encoding uses an externally tagged event.
        row = next(iter(forged[0].values()))
        row["price"] = "101"
        raw = audit.canonical(forged)
        with changed(events, raw), self.selected_change(spec={"events_sha256": review.digest(raw)}):
            self.refuse("repinned changed observation violates sealed manifest")
        raw = audit.canonical(list(reversed(rows)))
        with changed(events, raw), self.selected_change(spec={"events_sha256": review.digest(raw)}):
            self.refuse("repinned reordered observation violates sealed manifest")
        with self.selected_change(dataset=self.root / "empty-slice"):
            self.refuse("valid sealed dataset missing selected interval")
        response = self.archives / "001" / "response.json"
        with changed(response, (self.archives / "000" / "response.json").read_bytes()):
            self.refuse("different signed archive bytes")
        signature = self.archives / "001" / "reviewer.sig"
        raw = signature.read_bytes()
        with changed(signature, bytes([raw[0] ^ 1]) + raw[1:]):
            self.refuse("tampered reviewer signature")
        with self.selected_change(spec={"coverage_verifier_sha256": "f" * 64}):
            self.refuse("coverage executable pin mismatch")
        with self.selected_change(base=lambda base: base["historical"].update(
                verifier_sha256="f" * 64)):
            self.refuse("archive executable pin mismatch")
        with self.selected_change(base=lambda base: base["historical"].update(
                until_exclusive="2026-01-04T00:00:00.000000001Z")):
            self.refuse("changed declared interval")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("fixture", "archive-verifier", "coverage-verifier"):
        parser.add_argument("--" + name, required=True, type=Path)
    args = parser.parse_args()
    campaign = NativeCampaign(args.fixture.resolve(strict=True), args.archive_verifier,
                              args.coverage_verifier)
    report = campaign.positive()
    campaign.negative()
    check(campaign.positive() == report, "negative cases mutated original evidence")
    print(json.dumps({
        "native_signed_campaign_verified": True,
        "synthetic_fixture": True,
        "production_qualified": False,
        "negative_cases": campaign.negative_cases,
        "event_count": report["coverage"]["event_count"],
        "empty_dataset_partitions": report["coverage"]["empty_dataset_partitions"],
    }))


if __name__ == "__main__":
    main()
