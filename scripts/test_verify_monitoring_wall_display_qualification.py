"""Adversarial tests for the offline monitoring-wall evidence verifier."""
from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import struct
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import verify_monitoring_wall_display_qualification as verifier  # noqa: E402


class QualificationFixture:
    def __init__(self, root: Path):
        self.root = root
        self.evidence = root / "private-evidence"
        self.evidence.mkdir()
        self.commit = subprocess.check_output(
            ["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True
        ).strip()
        self.threshold_path = root / "approved-thresholds.json"
        self.thresholds = {
            "schema_version": 1,
            "reference": "ops-change-2026-12-09-001",
            "apexes_commit": self.commit,
            "approved_by": "operations-owner",
            "approval_record": "change-review-001",
            "approved_at_utc": "2025-12-31T20:00:00Z",
            "limits": {
                "minimum_observation_seconds": 1800,
                "minimum_engine_instances": 2,
                "minimum_gateway_instances": 1,
                "minimum_observed_samples": 120,
                "maximum_observation_gaps": 0,
                "maximum_order_submit_p99_ms": 250,
                "maximum_technical_error_percent": 2,
                "maximum_nonaccepted_percent": 5,
                "maximum_prometheus_query_p95_ms": 1000,
                "maximum_dashboard_refresh_p95_ms": 2000,
                "maximum_scrape_failures": 0,
                "maximum_scrape_gaps": 0,
                "maximum_cpu_percent": 85,
                "maximum_memory_bytes": 8_000_000_000,
            },
        }
        self._write(self.threshold_path, self.thresholds)
        self.thresholds["_file_sha256"] = verifier.QualificationVerifier.digest_file(self.threshold_path)
        compose = (ROOT / verifier.DEPLOYMENT_FILE).read_text(encoding="utf-8")
        self.images = re.findall(r"(?m)^\s+image:\s*([^\s]+)", compose)
        self.receipt = self._receipt()

    @staticmethod
    def _write(path: Path, value):
        path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    @staticmethod
    def _hash(path: Path) -> str:
        return hashlib.sha256(path.read_bytes()).hexdigest()

    def _source(self):
        return {
            "apexes_commit": self.commit,
            "dashboard_sha256": {
                name: self._hash(ROOT / path)
                for name, path in verifier.DASHBOARD_FILES.items()
            },
            "recording_rules_sha256": self._hash(ROOT / verifier.RULES_FILE),
            "deployment_config_sha256": verifier.QualificationVerifier(
                ROOT, self.evidence
            ).deployment_fingerprint(),
        }

    def _screens(self):
        entries = []
        for index, uid in enumerate(verifier.EXPECTED_DASHBOARDS):
            captures = []
            for role, resolution in (
                ("reference_1920x1080", "1920x1080"),
                ("deployment_native", "3024x1964"),
            ):
                name = f"screen-{index}-{role}.png"
                path = self.evidence / name
                # PNG signature plus distinct fixture payload; this is test-only
                # evidence, never copied into a production evidence directory.
                width, height = (1920, 1080) if role == "reference_1920x1080" else (3024, 1964)
                ihdr = (struct.pack(">I", 13) + b"IHDR" + struct.pack(">II", width, height)
                        + bytes((8, 2, 0, 0, 0)) + b"\x00\x00\x00\x00")
                path.write_bytes(b"\x89PNG\r\n\x1a\n" + ihdr + b"fixture")
                captures.append({
                    "role": role,
                    "resolution": resolution,
                    "browser_zoom_percent": 100,
                    "kiosk_mode": True,
                    "screenshot_path": name,
                    "screenshot_sha256": self._hash(path),
                    "review_status": "passed",
                })
            entries.append({
                "dashboard_uid": uid,
                "display_id": f"physical-display-{index + 1}",
                "native_resolution": "3024x1964",
                "captures": captures,
            })
        return entries

    def _receipt(self):
        return {
            "schema_version": 2,
            "status": "evidence-complete",
            "production_qualified": False,
            "source": self._source(),
            "approved_thresholds_sha256": self.thresholds["_file_sha256"],
            "deployment": {
                "grafana_version": "13.3.2",
                "prometheus_version": "3.16.0",
                "image_digests": self.images,
                "access_mode": "approved-tunnel",
                "anonymous_access_denied": True,
                "remote_access_uses_approved_tunnel": True,
            },
            "layout_exception": {
                "fewer_than_three_physical_displays": False,
                "intended_layout": "",
                "reviewed_by": "",
            },
            "displays": self._screens(),
            "real_feed_observation": {
                "source_class": "approved production market-data feed",
                "started_at_utc": "2026-01-01T00:00:00Z",
                "ended_at_utc": "2026-01-01T01:00:00Z",
                "warmup_excluded_seconds": 1800,
                "engine_instances": 2,
                "gateway_instances": 1,
                "observed_samples": 120,
                "observation_gaps": 0,
                "approved_thresholds_reference": self.thresholds["reference"],
                "measurements": {
                    "event_throughput_per_second": 50,
                    "order_attempts_per_second": 2,
                    "fills_per_second": 1.5,
                    "order_submit_p50_ms": 12,
                    "order_submit_p95_ms": 45,
                    "order_submit_p99_ms": 90,
                    "technical_error_percent": 0.1,
                    "nonaccepted_percent": 0.5,
                    "prometheus_query_p95_ms": 125,
                    "dashboard_refresh_p95_ms": 500,
                    "scrape_failures": 0,
                    "scrape_gaps": 0,
                    "cpu_percent": 35,
                    "memory_bytes": 1_000_000_000,
                },
            },
            "degraded_and_recovery": {name: "passed" for name in verifier.DEGRADED_FIELDS},
            "alert_routing": {name: "passed" for name in verifier.ALERT_FIELDS},
            "review": {
                "reviewer": "independent-reviewer",
                "operations_owner": "operations-owner",
                "reviewed_at_utc": "2026-01-01T02:00:00Z",
                "decision": "approved",
                "notes": "Evidence independently reviewed under the referenced change record.",
            },
        }

    def verify(self, receipt=None, thresholds=None):
        threshold_values = copy.deepcopy(thresholds if thresholds is not None else self.thresholds)
        receipt_values = copy.deepcopy(receipt if receipt is not None else self.receipt)
        threshold_values["_file_sha256"] = self.thresholds["_file_sha256"]
        instance = verifier.QualificationVerifier(ROOT, self.evidence)
        return instance.verify(receipt_values, threshold_values)


class MonitoringWallDisplayQualificationTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="monitoring-wall-qualification-")
        self.fixture = QualificationFixture(Path(self.temporary.name))

    def tearDown(self):
        self.temporary.cleanup()

    def test_template_is_v2_incomplete_and_never_production_qualified(self):
        receipt = json.loads(
            (ROOT / "docs/monitoring-wall-display-qualification.template.json").read_text()
        )
        self.assertEqual(receipt["schema_version"], 2)
        self.assertEqual(receipt["status"], "not-run")
        self.assertIs(receipt["production_qualified"], False)
        self.assertEqual(len(receipt["displays"]), 3)
        result = self.fixture.verify(receipt)
        self.assertFalse(result["evidence_complete_for_independent_review"])
        self.assertFalse(result["production_qualified"])
        self.assertIn("source_section_valid", result["failed_checks"])

    def test_complete_private_fixture_passes_evidence_checks_but_not_production_gate(self):
        result = self.fixture.verify()
        self.assertTrue(result["evidence_complete_for_independent_review"], result["failed_checks"])
        self.assertEqual(result["checks_failed"], 0)
        self.assertIs(result["production_qualified"], False)
        self.assertIs(result["deployment_authorized"], False)
        self.assertIs(result["trading_authorized"], False)

    def test_dashboard_or_rules_mutation_breaks_exact_source_binding(self):
        mutated = copy.deepcopy(self.fixture.receipt)
        mutated["source"]["dashboard_sha256"]["execution"] = "0" * 64
        result = self.fixture.verify(mutated)
        self.assertFalse(result["evidence_complete_for_independent_review"])
        self.assertIn("dashboard_digest_execution", result["failed_checks"])

        mutated = copy.deepcopy(self.fixture.receipt)
        mutated["source"]["recording_rules_sha256"] = "0" * 64
        result = self.fixture.verify(mutated)
        self.assertIn("recording_rules_digest", result["failed_checks"])

    def test_deployment_configuration_and_image_pins_are_bound(self):
        mutated = copy.deepcopy(self.fixture.receipt)
        mutated["source"]["deployment_config_sha256"] = "0" * 64
        result = self.fixture.verify(mutated)
        self.assertIn("deployment_config_digest", result["failed_checks"])

        mutated = copy.deepcopy(self.fixture.receipt)
        mutated["deployment"]["image_digests"][0] = "prom/prometheus:latest"
        result = self.fixture.verify(mutated)
        self.assertIn("pinned_monitoring_images", result["failed_checks"])

    def test_threshold_manifest_digest_and_approval_before_observation_are_required(self):
        mutated = copy.deepcopy(self.fixture.receipt)
        mutated["approved_thresholds_sha256"] = "0" * 64
        result = self.fixture.verify(mutated)
        self.assertIn("approved_threshold_manifest_digest", result["failed_checks"])

        thresholds = copy.deepcopy(self.fixture.thresholds)
        thresholds["approved_at_utc"] = "2026-01-01T00:30:00Z"
        result = self.fixture.verify(thresholds=thresholds)
        self.assertIn("approved_threshold_manifest", result["failed_checks"])

    def test_screenshot_hash_resolution_zoom_kiosk_and_relative_path_are_enforced(self):
        cases = (
            (lambda r: r["displays"][0]["captures"][0].update(screenshot_sha256="0" * 64), "display_apexes-wall-execution_baseline_capture"),
            (lambda r: r["displays"][0]["captures"][0].update(resolution="1280x720"), "display_apexes-wall-execution_baseline_capture"),
            (lambda r: r["displays"][0]["captures"][0].update(browser_zoom_percent=90), "display_apexes-wall-execution_baseline_capture"),
            (lambda r: r["displays"][0]["captures"][0].update(kiosk_mode=False), "display_apexes-wall-execution_baseline_capture"),
            (lambda r: r["displays"][0]["captures"][0].update(screenshot_path="../outside.png"), "display_apexes-wall-execution_baseline_capture"),
        )
        for mutate, expected in cases:
            with self.subTest(expected=expected, mutate=mutate):
                receipt = copy.deepcopy(self.fixture.receipt)
                mutate(receipt)
                result = self.fixture.verify(receipt)
                self.assertIn(expected, result["failed_checks"])

    def test_jpeg_screenshot_pixel_dimensions_are_verified(self):
        receipt = copy.deepcopy(self.fixture.receipt)
        capture = receipt["displays"][0]["captures"][0]
        path = self.fixture.evidence / "baseline.jpg"
        # Minimal JPEG SOF segment carrying an exact 1920x1080 frame header.
        frame = bytes((8,)) + struct.pack(">HH", 1080, 1920) + bytes((3, 1, 0x11, 0, 2, 0x11, 0, 3, 0x11, 0))
        path.write_bytes(b"\xff\xd8\xff\xc0" + struct.pack(">H", len(frame) + 2) + frame + b"\xff\xd9")
        capture["screenshot_path"] = path.name
        capture["screenshot_sha256"] = QualificationFixture._hash(path)
        result = self.fixture.verify(receipt)
        self.assertTrue(result["evidence_complete_for_independent_review"], result["failed_checks"])

    def test_screenshot_pixel_dimensions_must_match_declared_resolution(self):
        receipt = copy.deepcopy(self.fixture.receipt)
        capture = receipt["displays"][0]["captures"][1]
        path = self.fixture.evidence / capture["screenshot_path"]
        ihdr = (struct.pack(">I", 13) + b"IHDR" + struct.pack(">II", 1920, 1080)
                + bytes((8, 2, 0, 0, 0)) + b"\x00\x00\x00\x00")
        path.write_bytes(b"\x89PNG\r\n\x1a\n" + ihdr + b"wrong-dimensions")
        capture["screenshot_sha256"] = QualificationFixture._hash(path)
        result = self.fixture.verify(receipt)
        self.assertIn("display_apexes-wall-execution_native_capture", result["failed_checks"])

    def test_screenshot_symlinks_are_refused(self):
        outside = Path(self.temporary.name) / "outside.png"
        outside.write_bytes(b"\x89PNG\r\n\x1a\nprivate")
        link = self.fixture.evidence / "linked.png"
        link.symlink_to(outside)
        receipt = copy.deepcopy(self.fixture.receipt)
        target = receipt["displays"][0]["captures"][0]
        target["screenshot_path"] = "linked.png"
        target["screenshot_sha256"] = QualificationFixture._hash(outside)
        result = self.fixture.verify(receipt)
        self.assertIn("display_apexes-wall-execution_baseline_capture", result["failed_checks"])

    def test_missing_dashboard_and_reused_display_are_refused(self):
        receipt = copy.deepcopy(self.fixture.receipt)
        receipt["displays"].pop()
        result = self.fixture.verify(receipt)
        self.assertIn("three_dashboard_screens_present", result["failed_checks"])

        receipt = copy.deepcopy(self.fixture.receipt)
        receipt["displays"][2]["display_id"] = receipt["displays"][1]["display_id"]
        result = self.fixture.verify(receipt)
        self.assertIn("reduced_display_layout_review", result["failed_checks"])

    def test_reduced_display_layout_requires_documented_and_reviewed_exception(self):
        receipt = copy.deepcopy(self.fixture.receipt)
        receipt["displays"][2]["display_id"] = receipt["displays"][1]["display_id"]
        receipt["layout_exception"] = {
            "fewer_than_three_physical_displays": True,
            "intended_layout": "Review dashboards sequentially at the intended kiosk size.",
            "reviewed_by": "independent-reviewer",
        }
        result = self.fixture.verify(receipt)
        self.assertNotIn("reduced_display_layout_review", result["failed_checks"])

    def test_real_feed_observation_requires_thirty_minutes_after_warmup(self):
        receipt = copy.deepcopy(self.fixture.receipt)
        receipt["real_feed_observation"]["warmup_excluded_seconds"] = 2000
        result = self.fixture.verify(receipt)
        self.assertIn("real_feed_observation_duration", result["failed_checks"])

    def test_instance_sample_gap_and_performance_thresholds_are_enforced(self):
        cases = (
            ("engine_instances", 1, "observation_engine_instances"),
            ("gateway_instances", 0, "observation_gateway_instances"),
            ("observed_samples", 10, "observation_observed_samples"),
            ("observation_gaps", 2, "observation_gap_threshold"),
        )
        for field, value, expected in cases:
            with self.subTest(field=field):
                receipt = copy.deepcopy(self.fixture.receipt)
                receipt["real_feed_observation"][field] = value
                result = self.fixture.verify(receipt)
                self.assertIn(expected, result["failed_checks"])

        receipt = copy.deepcopy(self.fixture.receipt)
        receipt["real_feed_observation"]["measurements"]["order_submit_p99_ms"] = 999
        result = self.fixture.verify(receipt)
        self.assertIn("measurement_order_submit_p99_ms_threshold", result["failed_checks"])

    def test_fractional_instance_counts_and_fractional_failure_counters_are_refused(self):
        receipt = copy.deepcopy(self.fixture.receipt)
        receipt["real_feed_observation"]["engine_instances"] = 2.5
        result = self.fixture.verify(receipt)
        self.assertIn("real_feed_observation_counts", result["failed_checks"])

        receipt = copy.deepcopy(self.fixture.receipt)
        receipt["real_feed_observation"]["measurements"]["scrape_failures"] = 0.5
        result = self.fixture.verify(receipt)
        self.assertIn("real_feed_measurements", result["failed_checks"])

    def test_latency_quantiles_must_be_monotonic(self):
        receipt = copy.deepcopy(self.fixture.receipt)
        receipt["real_feed_observation"]["measurements"]["order_submit_p50_ms"] = 200
        receipt["real_feed_observation"]["measurements"]["order_submit_p95_ms"] = 100
        result = self.fixture.verify(receipt)
        self.assertIn("real_feed_measurements", result["failed_checks"])

    def test_null_nonfinite_or_out_of_range_measurements_fail_closed(self):
        for field, value in (("fills_per_second", None), ("cpu_percent", 101), ("scrape_gaps", float("nan"))):
            with self.subTest(field=field):
                receipt = copy.deepcopy(self.fixture.receipt)
                receipt["real_feed_observation"]["measurements"][field] = value
                result = self.fixture.verify(receipt)
                self.assertIn("real_feed_measurements", result["failed_checks"])

    def test_degraded_recovery_alert_and_remote_access_checks_are_required(self):
        receipt = copy.deepcopy(self.fixture.receipt)
        receipt["degraded_and_recovery"]["stale_feed_metric"] = "not-run"
        receipt["alert_routing"]["page_route"] = "failed"
        receipt["deployment"]["anonymous_access_denied"] = False
        receipt["deployment"]["remote_access_uses_approved_tunnel"] = False
        result = self.fixture.verify(receipt)
        self.assertIn("degraded_stale_feed_metric", result["failed_checks"])
        self.assertIn("alert_page_route", result["failed_checks"])
        self.assertIn("anonymous_access_disabled", result["failed_checks"])
        self.assertIn("access_mode_matches_tunnel_declaration", result["failed_checks"])

    def test_independent_reviewer_and_operations_owner_must_sign_after_observation(self):
        receipt = copy.deepcopy(self.fixture.receipt)
        receipt["review"]["operations_owner"] = receipt["review"]["reviewer"]
        receipt["review"]["reviewed_at_utc"] = "2025-12-31T23:00:00Z"
        result = self.fixture.verify(receipt)
        self.assertIn("independent_review_roles", result["failed_checks"])
        self.assertIn("review_after_observation", result["failed_checks"])

    def test_verifier_rejects_a_receipt_that_claims_production_qualification(self):
        receipt = copy.deepcopy(self.fixture.receipt)
        receipt["production_qualified"] = True
        result = self.fixture.verify(receipt)
        self.assertIn("production_qualification_flag_remains_false", result["failed_checks"])
        self.assertIs(result["production_qualified"], False)

    def test_access_mode_must_be_loopback_only_or_an_approved_tunnel(self):
        receipt = copy.deepcopy(self.fixture.receipt)
        receipt["deployment"]["access_mode"] = "public-anonymous"
        result = self.fixture.verify(receipt)
        self.assertIn("access_mode_matches_tunnel_declaration", result["failed_checks"])

    def test_cli_returns_nonzero_for_incomplete_template_and_redacts_receipt_fields(self):
        receipt_path = Path(self.temporary.name) / "incomplete-receipt.json"
        template = json.loads(
            (ROOT / "docs/monitoring-wall-display-qualification.template.json").read_text()
        )
        QualificationFixture._write(receipt_path, template)
        completed = subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts/verify_monitoring_wall_display_qualification.py"),
                "--receipt", str(receipt_path),
                "--thresholds", str(self.fixture.threshold_path),
                "--evidence-root", str(self.fixture.evidence),
                "--repo-root", str(ROOT),
            ],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(completed.returncode, 2)
        result = json.loads(completed.stdout)
        self.assertFalse(result["evidence_complete_for_independent_review"])
        self.assertFalse(result["production_qualified"])
        self.assertNotIn(str(self.fixture.evidence), completed.stdout)

    def test_cli_returns_zero_only_for_complete_verified_evidence(self):
        receipt_path = Path(self.temporary.name) / "complete-receipt.json"
        QualificationFixture._write(receipt_path, self.fixture.receipt)
        completed = subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts/verify_monitoring_wall_display_qualification.py"),
                "--receipt", str(receipt_path),
                "--thresholds", str(self.fixture.threshold_path),
                "--evidence-root", str(self.fixture.evidence),
                "--repo-root", str(ROOT),
            ],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(completed.returncode, 0, completed.stdout)
        result = json.loads(completed.stdout)
        self.assertTrue(result["evidence_complete_for_independent_review"])
        self.assertFalse(result["production_qualified"])
        self.assertFalse(result["deployment_authorized"])
        self.assertFalse(result["trading_authorized"])

    def test_receipt_and_threshold_inputs_must_be_regular_bounded_files(self):
        link = Path(self.temporary.name) / "threshold-link.json"
        link.symlink_to(self.fixture.threshold_path)
        completed = subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts/verify_monitoring_wall_display_qualification.py"),
                "--receipt", str(self.fixture.threshold_path),
                "--thresholds", str(link),
                "--evidence-root", str(self.fixture.evidence),
                "--repo-root", str(ROOT),
            ],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(completed.returncode, 2)
        self.assertIn("non-symlink", completed.stdout)

    def test_verification_summary_does_not_echo_private_paths_or_reviewer_names(self):
        result = self.fixture.verify()
        rendered = json.dumps(result)
        self.assertNotIn("private-evidence", rendered)
        self.assertNotIn("independent-reviewer", rendered)
        self.assertNotIn("operations-owner", rendered)
        self.assertRegex(result["receipt_sha256"], r"^[0-9a-f]{64}$")


if __name__ == "__main__":
    unittest.main()
