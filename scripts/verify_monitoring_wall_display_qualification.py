#!/usr/bin/env python3
"""Verify a privately retained monitoring-wall qualification evidence bundle.

This verifier checks evidence structure, hashes and recorded observations. It
cannot establish that screenshots depict a real deployed Grafana service, that
threshold approval is authentic, or that the observations are truthful. It
never sets production_qualified=true; an independent operations decision is
still required outside this repository.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
import re
from pathlib import Path
import subprocess
import sys
from typing import Any

SCHEMA_VERSION = 2
MAX_EVIDENCE_JSON_BYTES = 4 * 1024 * 1024
EXPECTED_DASHBOARDS = {
    "apexes-wall-execution": "execution",
    "apexes-wall-gateway": "gateway",
    "apexes-wall-risk": "risk",
}
DASHBOARD_FILES = {
    "execution": Path("deploy/monitoring/wall/execution.json"),
    "gateway": Path("deploy/monitoring/wall/gateway.json"),
    "risk": Path("deploy/monitoring/wall/risk.json"),
    "snapshot_work": Path("deploy/monitoring/wall/snapshot-work.json"),
}
RULES_FILE = Path("deploy/monitoring/wall/rules.yml")
DEPLOYMENT_FILE = Path("docker-compose.monitoring.yml")
DEPLOYMENT_FILES = (
    Path("docker-compose.yml"),
    Path("docker-compose.monitoring.yml"),
    Path("docker-compose.gateway-metrics.yml"),
    Path("deploy/monitoring/grafana/provisioning/dashboards/apexes.yml"),
    Path("deploy/monitoring/grafana/provisioning/datasources/apexes.yml"),
    Path("deploy/monitoring/prometheus/prometheus.yml"),
    Path("deploy/monitoring/prometheus/scrape.d/gateway.yml"),
    Path("deploy/prometheus/alerts.yml"),
)
IMAGE_RE = re.compile(r"^(?P<name>[^@\s]+):(?P<version>[^@\s]+)@sha256:(?P<digest>[0-9a-f]{64})$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")
RESOLUTION_RE = re.compile(r"^(?P<width>[1-9][0-9]{2,4})x(?P<height>[1-9][0-9]{2,4})$")
METRICS = (
    "event_throughput_per_second",
    "order_attempts_per_second",
    "fills_per_second",
    "order_submit_p50_ms",
    "order_submit_p95_ms",
    "order_submit_p99_ms",
    "technical_error_percent",
    "nonaccepted_percent",
    "prometheus_query_p95_ms",
    "dashboard_refresh_p95_ms",
    "scrape_failures",
    "scrape_gaps",
    "cpu_percent",
    "memory_bytes",
)
THRESHOLD_LIMITS = {
    "minimum_observation_seconds": ("min", 1800),
    "minimum_engine_instances": ("min", 2),
    "minimum_gateway_instances": ("min", 1),
    "minimum_observed_samples": ("min", 1),
    "maximum_observation_gaps": ("max", 0),
    "maximum_order_submit_p99_ms": ("max", 0),
    "maximum_technical_error_percent": ("max", 0),
    "maximum_nonaccepted_percent": ("max", 0),
    "maximum_prometheus_query_p95_ms": ("max", 0),
    "maximum_dashboard_refresh_p95_ms": ("max", 0),
    "maximum_scrape_failures": ("max", 0),
    "maximum_scrape_gaps": ("max", 0),
    "maximum_cpu_percent": ("max", 0),
    "maximum_memory_bytes": ("max", 0),
}
DEGRADED_FIELDS = (
    "unauthorized_engine_scrape",
    "missing_feed_metric",
    "stale_feed_metric",
    "failed_gateway_scrape",
    "process_restart_and_recovery",
    "prometheus_or_grafana_reconnect",
)
ALERT_FIELDS = (
    "page_route",
    "warning_route",
    "firing_and_resolved_observed",
    "operator_acknowledgement",
    "viewer_role_is_read_only",
)


class QualificationVerifier:
    """Accumulate independent checks without leaking private evidence values."""

    def __init__(self, repo_root: Path, evidence_root: Path):
        self.repo_root = repo_root.resolve()
        self.evidence_root = evidence_root.resolve()
        self.checks: list[dict[str, str]] = []

    def check(self, name: str, passed: bool, failure: str) -> None:
        self.checks.append({
            "name": name,
            "status": "passed" if passed else "failed",
            "detail": "" if passed else failure,
        })

    @staticmethod
    def object_at(value: Any, path: str) -> dict[str, Any]:
        if not isinstance(value, dict):
            raise ValueError(f"{path} must be an object")
        return value

    @staticmethod
    def nonblank(value: Any, path: str) -> str:
        if not isinstance(value, str) or not value.strip() or any(ord(c) < 32 for c in value):
            raise ValueError(f"{path} must be nonblank text")
        return value.strip()

    @staticmethod
    def boolean(value: Any, path: str) -> bool:
        if type(value) is not bool:
            raise ValueError(f"{path} must be a boolean")
        return value

    @staticmethod
    def number(value: Any, path: str, *, minimum: float = 0, maximum: float | None = None) -> float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{path} must be a number")
        result = float(value)
        if not math.isfinite(result) or result < minimum or (maximum is not None and result > maximum):
            raise ValueError(f"{path} is outside its permitted numeric range")
        return result

    @staticmethod
    def integer(value: Any, path: str, *, minimum: int = 0) -> int:
        if type(value) is not int or value < minimum:
            raise ValueError(f"{path} must be an integer at least {minimum}")
        return value

    @staticmethod
    def timestamp(value: Any, path: str) -> datetime:
        text = QualificationVerifier.nonblank(value, path)
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"{path} must be an ISO-8601 timestamp") from exc
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError(f"{path} must include an explicit timezone")
        return parsed.astimezone(timezone.utc)

    @staticmethod
    def digest_file(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    def record_guarded(self, name: str, failure: str, operation) -> Any:
        try:
            value = operation()
        except (OSError, ValueError, TypeError, KeyError, IndexError, AttributeError, RuntimeError, subprocess.SubprocessError) as exc:
            self.check(name, False, f"{failure}: {exc}")
            return None
        self.check(name, True, "")
        return value

    def deployment_fingerprint(self) -> str:
        entries = [
            {"path": relative.as_posix(), "sha256": self.digest_file(self.repo_root / relative)}
            for relative in DEPLOYMENT_FILES
        ]
        payload = json.dumps(entries, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(payload).hexdigest()

    def _repo_commit(self) -> str:
        value = subprocess.check_output(
            ["git", "-C", str(self.repo_root), "rev-parse", "--verify", "HEAD"],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        if not COMMIT_RE.fullmatch(value):
            raise ValueError("repository HEAD is not a full commit ID")
        return value

    def verify_source(self, receipt: dict[str, Any], thresholds: dict[str, Any]) -> None:
        source = self.object_at(receipt.get("source"), "source")
        declared_commit = self.nonblank(source.get("apexes_commit"), "source.apexes_commit")
        current_commit = self._repo_commit()
        self.check("source_commit_matches_checkout", declared_commit == current_commit,
                   "receipt commit does not match the checked-out source")
        threshold_commit = self.nonblank(thresholds.get("apexes_commit"), "thresholds.apexes_commit")
        self.check("thresholds_bind_to_source_commit", threshold_commit == declared_commit,
                   "approved threshold manifest is bound to another source commit")

        declared_hashes = self.object_at(source.get("dashboard_sha256"), "source.dashboard_sha256")
        expected_keys = set(DASHBOARD_FILES)
        self.check("dashboard_hash_set_complete", set(declared_hashes) == expected_keys,
                   "dashboard hash set must contain exactly the four provisioned dashboards")
        for key, relative_path in DASHBOARD_FILES.items():
            def verify_dashboard(key=key, relative_path=relative_path):
                expected = declared_hashes.get(key)
                if not isinstance(expected, str) or not SHA256_RE.fullmatch(expected):
                    raise ValueError(f"source.dashboard_sha256.{key} is not a SHA-256 digest")
                actual = self.digest_file(self.repo_root / relative_path)
                if actual != expected:
                    raise ValueError(f"dashboard digest mismatch for {key}")
            self.record_guarded(f"dashboard_digest_{key}", "dashboard source verification failed", verify_dashboard)

        def verify_rules():
            expected = self.nonblank(source.get("recording_rules_sha256"), "source.recording_rules_sha256")
            if not SHA256_RE.fullmatch(expected):
                raise ValueError("recording rules digest is malformed")
            if self.digest_file(self.repo_root / RULES_FILE) != expected:
                raise ValueError("recording rules digest mismatch")
        self.record_guarded("recording_rules_digest", "recording rules verification failed", verify_rules)

        def verify_deployment():
            expected = self.nonblank(source.get("deployment_config_sha256"), "source.deployment_config_sha256")
            if not SHA256_RE.fullmatch(expected):
                raise ValueError("deployment config digest is malformed")
            if self.deployment_fingerprint() != expected:
                raise ValueError("deployment config fingerprint mismatch")
        self.record_guarded("deployment_config_digest", "deployment config verification failed", verify_deployment)

        def verify_threshold_digest():
            expected = self.nonblank(receipt.get("approved_thresholds_sha256"), "approved_thresholds_sha256")
            if not SHA256_RE.fullmatch(expected):
                raise ValueError("approved threshold digest is malformed")
            actual = thresholds.get("_file_sha256")
            if actual != expected:
                raise ValueError("approved threshold manifest digest mismatch")
            reference = self.nonblank(receipt.get("real_feed_observation", {}).get("approved_thresholds_reference"),
                                      "real_feed_observation.approved_thresholds_reference")
            if reference != self.nonblank(thresholds.get("reference"), "thresholds.reference"):
                raise ValueError("approved threshold reference mismatch")
        self.record_guarded("approved_threshold_manifest_digest", "threshold manifest verification failed", verify_threshold_digest)

    def verify_deployment(self, receipt: dict[str, Any]) -> None:
        deployment = self.object_at(receipt.get("deployment"), "deployment")
        def bool_check(field: str):
            return self.boolean(deployment.get(field), f"deployment.{field}")
        anonymous = self.record_guarded("anonymous_access_denied_value", "Grafana anonymous access declaration is invalid",
                                        lambda: bool_check("anonymous_access_denied"))
        self.check("anonymous_access_disabled", anonymous is True,
                   "anonymous access is not recorded as denied")
        access_mode = self.record_guarded(
            "authenticated_access_mode", "access mode is invalid",
            lambda: self.nonblank(deployment.get("access_mode"), "deployment.access_mode"),
        )
        remote_tunnel = self.record_guarded(
            "remote_access_tunnel", "remote access declaration is invalid",
            lambda: bool_check("remote_access_uses_approved_tunnel"),
        )
        if access_mode is not None and remote_tunnel is not None:
            valid = (access_mode == "loopback-only" and remote_tunnel is False) or (
                access_mode == "approved-tunnel" and remote_tunnel is True
            )
            self.check("access_mode_matches_tunnel_declaration", valid,
                       "access mode must be loopback-only or use an approved tunnel consistently")
        else:
            self.check("access_mode_matches_tunnel_declaration", False,
                       "access mode or tunnel declaration is missing")

        def verify_images():
            images = deployment.get("image_digests")
            if not isinstance(images, list) or len(images) != 2:
                raise ValueError("exactly two pinned image digests are required")
            parsed = {}
            for image in images:
                if not isinstance(image, str):
                    raise ValueError("image digest entries must be text")
                match = IMAGE_RE.fullmatch(image)
                if not match:
                    raise ValueError("image digest must be pinned by a full SHA-256 digest")
                parsed[match.group("name").split("/")[-1]] = (match.group("version"), image)
            if set(parsed) != {"prometheus", "grafana"}:
                raise ValueError("pinned images must identify Prometheus and Grafana")
            compose = (self.repo_root / DEPLOYMENT_FILE).read_text(encoding="utf-8")
            compose_images = set(re.findall(r"(?m)^\s+image:\s*([^\s]+)", compose))
            if not set(images).issubset(compose_images):
                raise ValueError("image digests differ from the monitoring Compose overlay")
            if deployment.get("grafana_version") != parsed["grafana"][0].removeprefix("v"):
                raise ValueError("Grafana version does not match its pinned image")
            if deployment.get("prometheus_version") != parsed["prometheus"][0].removeprefix("v"):
                raise ValueError("Prometheus version does not match its pinned image")
        self.record_guarded("pinned_monitoring_images", "monitoring image verification failed", verify_images)

    @staticmethod
    def _image_dimensions(path: Path) -> tuple[int, int]:
        with path.open("rb") as stream:
            header = stream.read(24)
            if header.startswith(b"\x89PNG\r\n\x1a\n"):
                if len(header) < 24 or header[8:12] != b"\x00\x00\x00\r" or header[12:16] != b"IHDR":
                    raise ValueError("PNG screenshot has no canonical IHDR header")
                width = int.from_bytes(header[16:20], "big")
                height = int.from_bytes(header[20:24], "big")
                if width < 1 or height < 1:
                    raise ValueError("PNG screenshot dimensions must be positive")
                return width, height
            stream.seek(0)
            if stream.read(2) != b"\xff\xd8":
                raise ValueError("screenshot is not a supported PNG/JPEG image")
            while True:
                marker_prefix = stream.read(1)
                if not marker_prefix:
                    break
                if marker_prefix != b"\xff":
                    continue
                marker = stream.read(1)
                while marker == b"\xff":
                    marker = stream.read(1)
                if not marker:
                    break
                code = marker[0]
                if code in (0xD8, 0xD9) or 0xD0 <= code <= 0xD7 or code == 0x01:
                    continue
                length_bytes = stream.read(2)
                if len(length_bytes) != 2:
                    break
                length = int.from_bytes(length_bytes, "big")
                if length < 2:
                    raise ValueError("JPEG screenshot contains an invalid segment length")
                if code in {0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF}:
                    frame = stream.read(length - 2)
                    if len(frame) < 5:
                        raise ValueError("JPEG screenshot frame header is truncated")
                    height = int.from_bytes(frame[1:3], "big")
                    width = int.from_bytes(frame[3:5], "big")
                    if width < 1 or height < 1:
                        raise ValueError("JPEG screenshot dimensions must be positive")
                    return width, height
                stream.seek(length - 2, 1)
        raise ValueError("JPEG screenshot contains no supported frame header")

    def _screenshot_path(self, relative: Any, expected_digest: Any) -> Path:
        text = self.nonblank(relative, "screenshot_path")
        raw = Path(text)
        if raw.is_absolute() or any(part in ("", ".", "..") for part in raw.parts):
            raise ValueError("screenshot path must be a clean relative path")
        candidate = self.evidence_root / raw
        cursor = self.evidence_root
        for part in raw.parts:
            cursor = cursor / part
            if cursor.is_symlink():
                raise ValueError("screenshot path must not traverse symlinks")
        resolved = candidate.resolve(strict=True)
        if self.evidence_root not in resolved.parents:
            raise ValueError("screenshot resolves outside the evidence directory")
        if not resolved.is_file():
            raise ValueError("screenshot path is not a regular file")
        if resolved.suffix.lower() not in (".png", ".jpg", ".jpeg"):
            raise ValueError("screenshot must be PNG or JPEG")
        digest = self.nonblank(expected_digest, "screenshot_sha256")
        if not SHA256_RE.fullmatch(digest) or self.digest_file(resolved) != digest:
            raise ValueError("screenshot SHA-256 does not match the retained file")
        with resolved.open("rb") as stream:
            header = stream.read(12)
        png = header.startswith(b"\x89PNG\r\n\x1a\n")
        jpeg = header.startswith(b"\xff\xd8\xff")
        if not (png if resolved.suffix.lower() == ".png" else jpeg):
            raise ValueError("screenshot extension and file signature do not match")
        return resolved

    def verify_displays(self, receipt: dict[str, Any]) -> None:
        displays = receipt.get("displays")
        if not isinstance(displays, list) or len(displays) != 3:
            self.check("three_dashboard_screens_present", False,
                       "exactly the execution, gateway and risk dashboard reviews are required")
            return
        found = {item.get("dashboard_uid") for item in displays if isinstance(item, dict)}
        self.check("three_dashboard_screens_present", found == set(EXPECTED_DASHBOARDS),
                   "dashboard review set does not match execution, gateway and risk")
        ids: list[str] = []
        for item in displays:
            if not isinstance(item, dict):
                self.check("display_entry_shape", False, "display entry must be an object")
                continue
            uid = item.get("dashboard_uid")
            prefix = f"display_{uid}" if uid in EXPECTED_DASHBOARDS else "display_unknown"
            display_id = self.record_guarded(
                prefix + "_identity", "physical display identity is missing",
                lambda item=item: self.nonblank(item.get("display_id"), "display_id"),
            )
            if display_id:
                ids.append(display_id)
            native_resolution = self.record_guarded(
                prefix + "_native_resolution", "native resolution is invalid",
                lambda item=item: self._valid_resolution(item.get("native_resolution"), "native_resolution"),
            )
            captures = item.get("captures")
            roles = {capture.get("role") for capture in captures if isinstance(capture, dict)} if isinstance(captures, list) else set()
            self.check(prefix + "_required_resolution_captures",
                       isinstance(captures, list) and len(captures) == 2
                       and roles == {"reference_1920x1080", "deployment_native"},
                       "each dashboard requires exactly one 1920x1080 and one deployment-native screenshot")
            if not isinstance(captures, list):
                continue
            for capture in captures:
                if not isinstance(capture, dict):
                    self.check(prefix + "_capture_shape", False, "capture entry must be an object")
                    continue
                role = capture.get("role")
                capture_prefix = prefix + ("_baseline_capture" if role == "reference_1920x1080" else "_native_capture")
                def verify_capture(capture=capture, role=role, native_resolution=native_resolution):
                    resolution = self._valid_resolution(capture.get("resolution"), "capture.resolution")
                    expected_resolution = "1920x1080" if role == "reference_1920x1080" else native_resolution
                    if resolution != expected_resolution:
                        raise ValueError("capture resolution does not match its declared review role")
                    if type(capture.get("browser_zoom_percent")) is not int or capture["browser_zoom_percent"] != 100:
                        raise ValueError("browser zoom must be exactly 100 percent")
                    if capture.get("kiosk_mode") is not True:
                        raise ValueError("capture must be reviewed in kiosk/full-screen mode")
                    if capture.get("review_status") != "passed":
                        raise ValueError("capture visual review is not marked passed")
                    image_path = self._screenshot_path(capture.get("screenshot_path"), capture.get("screenshot_sha256"))
                    image_dimensions = self._image_dimensions(image_path)
                    expected_dimensions = tuple(int(part) for part in resolution.split("x"))
                    if image_dimensions != expected_dimensions:
                        raise ValueError("screenshot pixel dimensions do not match the declared resolution")
                self.record_guarded(capture_prefix, "screen capture verification failed", verify_capture)
        layout = receipt.get("layout_exception")
        if len(set(ids)) < 3:
            def verify_layout_exception():
                layout_obj = self.object_at(layout, "layout_exception")
                if self.boolean(layout_obj.get("fewer_than_three_physical_displays"),
                                "layout_exception.fewer_than_three_physical_displays") is not True:
                    raise ValueError("fewer than three displays requires an explicit layout exception")
                self.nonblank(layout_obj.get("intended_layout"), "layout_exception.intended_layout")
                self.nonblank(layout_obj.get("reviewed_by"), "layout_exception.reviewed_by")
            self.record_guarded("reduced_display_layout_review", "display layout exception is incomplete", verify_layout_exception)
        else:
            self.check("reduced_display_layout_review", True, "")

    @staticmethod
    def _valid_resolution(value: Any, path: str) -> str:
        text = QualificationVerifier.nonblank(value, path)
        match = RESOLUTION_RE.fullmatch(text)
        if not match:
            raise ValueError(f"{path} must use WIDTHxHEIGHT format")
        return text

    def verify_threshold_manifest(self, thresholds: dict[str, Any], receipt: dict[str, Any]) -> dict[str, float] | None:
        def validate():
            if thresholds.get("schema_version") != 1:
                raise ValueError("threshold manifest schema version must be 1")
            self.nonblank(thresholds.get("reference"), "thresholds.reference")
            self.nonblank(thresholds.get("approved_by"), "thresholds.approved_by")
            self.nonblank(thresholds.get("approval_record"), "thresholds.approval_record")
            approved_at = self.timestamp(thresholds.get("approved_at_utc"), "thresholds.approved_at_utc")
            source_commit = self.nonblank(thresholds.get("apexes_commit"), "thresholds.apexes_commit")
            if not COMMIT_RE.fullmatch(source_commit):
                raise ValueError("threshold manifest source commit is malformed")
            limits = self.object_at(thresholds.get("limits"), "thresholds.limits")
            if set(limits) != set(THRESHOLD_LIMITS):
                raise ValueError("threshold manifest must contain exactly the documented limit fields")
            parsed: dict[str, float] = {}
            for name, (kind, floor) in THRESHOLD_LIMITS.items():
                maximum = 100 if name.endswith("percent") else None
                integer_fields = {
                    "minimum_engine_instances", "minimum_gateway_instances",
                    "minimum_observed_samples", "maximum_observation_gaps",
                    "maximum_scrape_failures", "maximum_scrape_gaps", "maximum_memory_bytes",
                }
                value = (
                    self.integer(limits.get(name), f"thresholds.limits.{name}", minimum=int(floor))
                    if name in integer_fields
                    else self.number(limits.get(name), f"thresholds.limits.{name}", minimum=floor, maximum=maximum)
                )
                if kind == "min" and value < floor:
                    raise ValueError(f"threshold {name} is below its minimum required value")
                parsed[name] = value
            if approved_at >= self.timestamp(receipt.get("real_feed_observation", {}).get("started_at_utc"),
                                             "real_feed_observation.started_at_utc"):
                raise ValueError("thresholds must be approved before the observation begins")
            return parsed
        value = self.record_guarded("approved_threshold_manifest", "approved threshold manifest is invalid", validate)
        return value

    def verify_observation(self, receipt: dict[str, Any], limits: dict[str, float] | None) -> None:
        observation = self.object_at(receipt.get("real_feed_observation"), "real_feed_observation")
        def validate_observation():
            self.nonblank(observation.get("source_class"), "real_feed_observation.source_class")
            started = self.timestamp(observation.get("started_at_utc"), "real_feed_observation.started_at_utc")
            ended = self.timestamp(observation.get("ended_at_utc"), "real_feed_observation.ended_at_utc")
            if ended <= started:
                raise ValueError("observation end must be after its start")
            warmup = self.number(observation.get("warmup_excluded_seconds"), "warmup_excluded_seconds")
            duration = (ended - started).total_seconds() - warmup
            if duration < 1800:
                raise ValueError("real-feed observation must include at least 30 minutes after warm-up")
            return duration
        duration = self.record_guarded("real_feed_observation_duration", "real-feed observation window is incomplete", validate_observation)
        values: dict[str, float] = {}
        def validate_counts():
            for name in ("engine_instances", "gateway_instances", "observed_samples", "observation_gaps"):
                values[name] = self.integer(observation.get(name), f"real_feed_observation.{name}")
        self.record_guarded("real_feed_observation_counts", "real-feed observation counts are invalid", validate_counts)
        if limits is not None:
            required = {
                "engine_instances": "minimum_engine_instances",
                "gateway_instances": "minimum_gateway_instances",
                "observed_samples": "minimum_observed_samples",
            }
            for metric, threshold in required.items():
                actual = values.get(metric)
                passed = actual is not None and actual >= limits[threshold]
                self.check(f"observation_{metric}", passed, f"observed {metric} does not meet the approved minimum")
            passed_duration = duration is not None and duration >= limits["minimum_observation_seconds"]
            self.check("observation_duration_threshold", passed_duration,
                       "post-warm-up duration is below the approved minimum")
            gaps = values.get("observation_gaps")
            self.check("observation_gap_threshold", gaps is not None and gaps <= limits["maximum_observation_gaps"],
                       "observation gaps exceed the approved maximum")

        def validate_metrics():
            metrics = self.object_at(observation.get("measurements"), "real_feed_observation.measurements")
            if set(metrics) != set(METRICS):
                raise ValueError("measurement fields do not match the required schema")
            for name in METRICS:
                if name in {"scrape_failures", "scrape_gaps", "memory_bytes"}:
                    values[name] = self.integer(metrics[name], f"measurements.{name}")
                else:
                    max_value = 100 if name.endswith("percent") or name == "cpu_percent" else None
                    values[name] = self.number(metrics[name], f"measurements.{name}", maximum=max_value)
            if not (
                values["order_submit_p50_ms"] <= values["order_submit_p95_ms"]
                <= values["order_submit_p99_ms"]
            ):
                raise ValueError("order-submit latency quantiles are not monotonic")
        self.record_guarded("real_feed_measurements", "real-feed measurements are incomplete", validate_metrics)
        if limits is not None:
            comparisons = {
                "order_submit_p99_ms": "maximum_order_submit_p99_ms",
                "technical_error_percent": "maximum_technical_error_percent",
                "nonaccepted_percent": "maximum_nonaccepted_percent",
                "prometheus_query_p95_ms": "maximum_prometheus_query_p95_ms",
                "dashboard_refresh_p95_ms": "maximum_dashboard_refresh_p95_ms",
                "scrape_failures": "maximum_scrape_failures",
                "scrape_gaps": "maximum_scrape_gaps",
                "cpu_percent": "maximum_cpu_percent",
                "memory_bytes": "maximum_memory_bytes",
            }
            for metric, threshold in comparisons.items():
                actual = values.get(metric)
                passed = actual is not None and actual <= limits[threshold]
                self.check(f"measurement_{metric}_threshold", passed,
                           f"{metric} exceeds the approved maximum")

    def verify_degraded_and_alerts(self, receipt: dict[str, Any]) -> None:
        degraded = self.object_at(receipt.get("degraded_and_recovery"), "degraded_and_recovery")
        for field in DEGRADED_FIELDS:
            self.check(f"degraded_{field}", degraded.get(field) == "passed",
                       f"degraded/recovery check {field} is not marked passed")
        alerts = self.object_at(receipt.get("alert_routing"), "alert_routing")
        for field in ALERT_FIELDS:
            self.check(f"alert_{field}", alerts.get(field) == "passed",
                       f"alert/remote-access check {field} is not marked passed")

    def verify_review(self, receipt: dict[str, Any]) -> None:
        review = self.object_at(receipt.get("review"), "review")
        reviewer = self.record_guarded("independent_reviewer", "reviewer record is incomplete",
                                       lambda: self.nonblank(review.get("reviewer"), "review.reviewer"))
        owner = self.record_guarded("operations_owner", "operations owner record is incomplete",
                                    lambda: self.nonblank(review.get("operations_owner"), "review.operations_owner"))
        if reviewer is not None and owner is not None:
            self.check("independent_review_roles", reviewer.casefold() != owner.casefold(),
                       "reviewer and operations owner must be distinct people")
        else:
            self.check("independent_review_roles", False, "review roles are missing")
        reviewed_at = self.record_guarded("review_timestamp", "review timestamp is invalid",
                                          lambda: self.timestamp(review.get("reviewed_at_utc"), "review.reviewed_at_utc"))
        ended = self.record_guarded("review_after_observation", "observation end timestamp is invalid",
                                    lambda: self.timestamp(receipt.get("real_feed_observation", {}).get("ended_at_utc"),
                                                           "real_feed_observation.ended_at_utc"))
        self.check("review_after_observation", reviewed_at is not None and ended is not None and reviewed_at >= ended,
                   "independent review must occur after the observation ends")
        self.check("operations_decision_approved", review.get("decision") == "approved",
                   "operations owner decision is not approved")
        self.record_guarded("review_notes", "review notes are missing",
                            lambda: self.nonblank(review.get("notes"), "review.notes"))

    def verify(self, receipt: dict[str, Any], thresholds: dict[str, Any]) -> dict[str, Any]:
        if receipt.get("schema_version") != SCHEMA_VERSION:
            self.check("receipt_schema_version", False, f"receipt schema version must be {SCHEMA_VERSION}")
        else:
            self.check("receipt_schema_version", True, "")
        self.check("production_qualification_flag_remains_false",
                   receipt.get("production_qualified") is False,
                   "receipt must not claim production qualification")
        self.check("receipt_status_complete", receipt.get("status") == "evidence-complete",
                   "receipt status must be evidence-complete")
        sections = (
            ("source_section_valid", self.verify_source, (receipt, thresholds)),
            ("deployment_section_valid", self.verify_deployment, (receipt,)),
            ("display_section_valid", self.verify_displays, (receipt,)),
        )
        for name, operation, arguments in sections:
            try:
                operation(*arguments)
            except (OSError, ValueError, TypeError, KeyError, IndexError, AttributeError, RuntimeError, subprocess.SubprocessError) as exc:
                self.check(name, False, f"section is incomplete or malformed: {exc}")
        limits = self.verify_threshold_manifest(thresholds, receipt)
        for name, operation, arguments in (
            ("observation_section_valid", self.verify_observation, (receipt, limits)),
            ("degraded_alert_section_valid", self.verify_degraded_and_alerts, (receipt,)),
            ("review_section_valid", self.verify_review, (receipt,)),
        ):
            try:
                operation(*arguments)
            except (OSError, ValueError, TypeError, KeyError, IndexError, AttributeError, RuntimeError, subprocess.SubprocessError) as exc:
                self.check(name, False, f"section is incomplete or malformed: {exc}")
        failed = [check["name"] for check in self.checks if check["status"] != "passed"]
        return {
            "schema_version": 1,
            "receipt_sha256": hashlib.sha256(json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
            "checks_total": len(self.checks),
            "checks_passed": len(self.checks) - len(failed),
            "checks_failed": len(failed),
            "evidence_complete_for_independent_review": not failed,
            "production_qualified": False,
            "deployment_authorized": False,
            "trading_authorized": False,
            "failed_checks": failed,
            "checks": self.checks,
            "limitations": [
                "This verifier checks declared evidence, not screenshot visual truth or metric-source authenticity.",
                "Threshold approval and human sign-off identities are not cryptographically authenticated by this tool.",
                "production_qualified remains false until the independent operations process makes and retains its decision.",
            ],
        }


def read_json(path: Path) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        raise ValueError("evidence JSON must be a regular non-symlink file")
    if path.stat().st_size > MAX_EVIDENCE_JSON_BYTES:
        raise ValueError("evidence JSON exceeds the 4 MiB input bound")
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError("top-level JSON value must be an object")
    return value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt", type=Path, required=True, help="private completed qualification receipt JSON")
    parser.add_argument("--thresholds", type=Path, required=True, help="separately approved threshold manifest JSON")
    parser.add_argument("--evidence-root", type=Path, required=True, help="private directory containing the referenced screenshots")
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parents[1])
    args = parser.parse_args(argv)
    try:
        receipt = read_json(args.receipt)
        thresholds = read_json(args.thresholds)
        thresholds["_file_sha256"] = QualificationVerifier.digest_file(args.thresholds)
        verifier = QualificationVerifier(args.repo_root, args.evidence_root)
        result = verifier.verify(receipt, thresholds)
    except (OSError, ValueError, TypeError, AttributeError, RuntimeError, json.JSONDecodeError) as exc:
        print(json.dumps({
            "schema_version": 1,
            "evidence_complete_for_independent_review": False,
            "production_qualified": False,
            "error": str(exc),
        }, indent=2))
        return 2
    rendered = json.dumps(result, indent=2, sort_keys=True)
    print(rendered)
    return 0 if result["evidence_complete_for_independent_review"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
