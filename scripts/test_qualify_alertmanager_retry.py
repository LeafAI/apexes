"""Offline retry evidence and HTTP response qualification regressions."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import hashlib
import http.client
import json
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

import qualify_alertmanager_retry as retry
import qualify_alertmanager_routing as routing


class RetryTests(unittest.TestCase):
    def setUp(self):
        self.start = datetime.now(timezone.utc) - timedelta(seconds=10)
        self.expiry = self.start + timedelta(minutes=5)
        self.capture = retry.RetryCapture(self.start, self.expiry)

    def payload(self, target=retry.PAGE_TARGET, phase="firing", *, end=None):
        receiver, instance, name = target
        end = end if end is not None else self.expiry
        item = routing.alert(name, receiver, instance, self.start, end)
        item["status"] = phase
        return {
            "receiver": receiver, "version": "4", "status": phase,
            "truncatedAlerts": 0,
            "groupLabels": {"job": "apexes-engine", "instance": instance},
            "alerts": [item],
        }

    def observe(self, target=retry.PAGE_TARGET, phase="firing", **kwargs):
        return self.capture.observe(target[0], self.payload(target, phase, **kwargs))

    def firing(self):
        self.assertEqual([self.observe() for _ in range(3)], [503, 503, 200])
        self.assertEqual(self.observe(retry.WARN_TARGET), 200)

    def resolution(self):
        self.firing()
        boundary = datetime.now(timezone.utc)
        self.capture.begin_resolution(boundary)
        self.assertEqual([self.observe(phase="resolved", end=boundary) for _ in range(3)],
                         [503, 503, 200])
        self.assertEqual(self.observe(retry.WARN_TARGET, "resolved", end=boundary), 200)
        return boundary

    def test_rejections_not_counted_as_acceptance(self):
        for count in (1, 2):
            self.assertEqual(self.observe(), 503)
            events = self.capture.snapshot()
            self.assertEqual(len(events), count)
            self.assertFalse(retry.verify_phase(events, retry.PAGE_TARGET, "firing", self.start))
        self.assertEqual(self.observe(), 200)
        self.assertTrue(retry.verify_phase(self.capture.snapshot(), retry.PAGE_TARGET, "firing", self.start))

    def test_incomplete_history_is_checked_before_waiting_for_acceptance(self):
        self.observe()
        first = self.capture.snapshot()[0]
        for invalid in (replace(first, response=200),
                        replace(first, observed_at=self.start - timedelta(seconds=1)),
                        replace(first, end=self.start - timedelta(seconds=1))):
            with self.subTest(attempt=invalid), self.assertRaises(ValueError):
                retry.verify_phase([invalid], retry.PAGE_TARGET, "firing", self.start)
        self.observe()
        events = list(self.capture.snapshot())
        events[1] = replace(events[1], observed_at=events[0].observed_at - timedelta(microseconds=1))
        with self.assertRaises(ValueError):
            retry.verify_phase(events, retry.PAGE_TARGET, "firing", self.start)

    def test_warning_does_not_consume_page_failure_budget(self):
        self.assertEqual(self.observe(), 503)
        self.assertEqual(self.observe(retry.WARN_TARGET), 200)
        self.assertEqual(self.observe(), 503)
        self.assertEqual(self.observe(), 200)
        self.assertEqual(self.observe(retry.WARN_TARGET), 200)

    def test_firing_and_resolution_use_separate_budgets(self):
        boundary = self.resolution()
        result = retry.receipt(b"config", self.capture.snapshot(), self.start, boundary)
        self.assertEqual(result["attempts"], 8)
        self.assertEqual(result["deliberate_503_responses"], 4)
        self.assertEqual(result["accepted_200_responses"], 4)
        self.assertEqual(result["configuration_sha256"], hashlib.sha256(b"config").hexdigest())
        self.assertEqual([r["responses"] for r in result["lifecycles"]],
                         [[503, 503, 200], [503, 503, 200], [200], [200]])
        self.assertFalse(result["exactly_once_qualified"])
        self.assertFalse(result["external_pager_qualified"])
        self.assertFalse(result["deployment_authorized"])

    def test_duplicate_success_is_retained_not_claimed_exactly_once(self):
        boundary = self.resolution()
        self.assertEqual(self.observe(phase="resolved", end=boundary), 200)
        result = retry.receipt(b"config", self.capture.snapshot(), self.start, boundary)
        self.assertEqual(result["lifecycles"][1]["responses"], [503, 503, 200, 200])
        self.assertEqual(result["accepted_200_responses"], 5)

    def test_no_resolution_before_both_targets_accepted(self):
        self.observe()
        self.observe(retry.WARN_TARGET)
        with self.assertRaises(ValueError):
            self.capture.begin_resolution(datetime.now(timezone.utc))
        self.observe()
        self.observe()
        self.capture.begin_resolution(datetime.now(timezone.utc))
        with self.assertRaises(ValueError):
            self.capture.begin_resolution(datetime.now(timezone.utc))

    def test_rejects_unselected_route_and_group(self):
        for target in [("page", "engine-b", routing.PAGE), ("warn", "engine-a", routing.WARN),
                       ("page", "engine-a", routing.STALE)]:
            with self.subTest(target=target), self.assertRaises(ValueError):
                self.observe(target)
        payload = self.payload()
        payload["alerts"] *= 2
        with self.assertRaises(ValueError):
            self.capture.observe("page", payload)
        self.assertEqual(self.capture.snapshot(), ())

    def test_retry_must_preserve_start_and_end(self):
        self.observe()
        payload = self.payload()
        payload["alerts"][0]["startsAt"] = (self.start + timedelta(seconds=1)).isoformat()
        with self.assertRaises(ValueError):
            self.capture.observe("page", payload)
        with self.assertRaises(ValueError):
            self.observe(end=self.expiry + timedelta(seconds=1))
        with self.assertRaises(ValueError):
            self.observe(end=datetime.min.replace(tzinfo=timezone.utc))
        self.assertEqual(len(self.capture.snapshot()), 1)

    def test_resolution_must_follow_selected_boundary(self):
        self.firing()
        with self.assertRaises(ValueError):
            self.observe(phase="resolved", end=datetime.now(timezone.utc))
        boundary = datetime.now(timezone.utc)
        self.capture.begin_resolution(boundary)
        for end in (boundary - timedelta(microseconds=1), boundary + timedelta(minutes=1)):
            with self.subTest(end=end), self.assertRaises(ValueError):
                self.observe(phase="resolved", end=end)
        self.assertEqual(self.observe(phase="resolved", end=boundary), 503)
        with self.assertRaises(ValueError):
            self.observe(phase="resolved", end=datetime.now(timezone.utc))

    def test_capture_capacity_shared_across_targets(self):
        with patch.object(routing, "MAX_BATCHES", 2):
            self.observe()
            self.observe(retry.WARN_TARGET)
            with self.assertRaises(ValueError):
                self.observe()
        self.assertEqual(len(self.capture.snapshot()), 2)

    def test_concurrent_attempt_budget_is_atomic(self):
        with ThreadPoolExecutor(max_workers=8) as executor:
            results = list(executor.map(lambda _: self.observe(), range(24)))
        self.assertEqual(results.count(503), 2)
        self.assertEqual(results.count(200), 22)
        self.assertEqual([a.response for a in self.capture.snapshot()][:3], [503, 503, 200])

    def test_rejects_incomplete_and_tampered_receipts(self):
        boundary = self.resolution()
        attempts = list(self.capture.snapshot())
        bad = [attempts[:-1], attempts[1:], [replace(attempts[0], response=200), *attempts[1:]],
               [replace(attempts[0], instance="wrong"), *attempts[1:]],
               [replace(attempts[0], start=self.start - timedelta(seconds=1)), *attempts[1:]],
               [*attempts[:2], replace(attempts[2], observed_at=boundary + timedelta(seconds=1)), *attempts[3:]],
               [*attempts[:4], replace(attempts[4], end=boundary - timedelta(seconds=1)), *attempts[5:]]]
        for events in bad:
            with self.subTest(events=events), self.assertRaises(ValueError):
                retry.receipt(b"config", events, self.start, boundary)

    def post(self, address, payload, path="/page"):
        with_connection = http.client.HTTPConnection(address, timeout=3)
        try:
            with_connection.request("POST", path, json.dumps(payload), {"Content-Type": "application/json"})
            response = with_connection.getresponse()
            response.read()
            return response.status
        finally:
            with_connection.close()

    def test_loopback_http_returns_real_503_then_200(self):
        with routing.webhook(self.capture) as address:
            self.assertEqual([self.post(address, self.payload()) for _ in range(3)], [503, 503, 200])
            self.assertEqual(self.post(address, self.payload(retry.WARN_TARGET), "/warn"), 200)
        self.assertEqual([a.response for a in self.capture.snapshot()], [503, 503, 200, 200])

    def test_malformed_http_is_sticky_not_deliberate_failure(self):
        with routing.webhook(self.capture) as address:
            self.assertEqual(self.post(address, {"receiver": "page"}), 400)
            self.assertEqual(self.post(address, self.payload()), 400)
        with self.assertRaises(ValueError):
            self.capture.snapshot()
        self.assertEqual(self.capture.attempts, [])


class ConfigurationTests(unittest.TestCase):
    def test_fixed_loopback_routes_and_long_repeat_interval(self):
        config = retry.configuration("127.0.0.1:12345")
        self.assertEqual(config["route"]["repeat_interval"], "1h")
        self.assertEqual(config["route"]["group_interval"], "15s")
        self.assertEqual(config["inhibit_rules"], [])
        for receiver in config["receivers"]:
            self.assertEqual(receiver["webhook_configs"], [{
                "url": "http://127.0.0.1:12345/" + receiver["name"], "send_resolved": True}])
        for address in ("localhost:12345", "0.0.0.0:12345", "example.com:443"):
            with self.subTest(address=address), self.assertRaises(ValueError):
                retry.configuration(address)

    def test_wrong_binary_version_refused_before_process_start(self):
        with patch.object(Path, "resolve", return_value=Path("/synthetic")), \
                patch.object(subprocess, "run", return_value=subprocess.CompletedProcess(
                    [], 0, stdout="alertmanager, version 0.0.0 ", stderr="")), \
                patch.object(routing, "process") as process:
            with self.assertRaises(ValueError):
                retry.qualify("/synthetic")
            process.assert_not_called()


if __name__ == "__main__":
    unittest.main()
