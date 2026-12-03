"""Offline regression tests for the synthetic Alertmanager webhook drill."""
import copy
from datetime import datetime, timedelta, timezone
import http.client
import json
import unittest
from unittest.mock import patch

import qualify_alertmanager_routing as routing


class CaptureTests(unittest.TestCase):
    def setUp(self):
        self.capture = routing.Capture()
        self.start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.end = self.start + timedelta(seconds=30)

    def item(self, name=routing.PAGE, status="firing", instance="engine-a"):
        severity = "warn" if name == routing.WARN else "page"
        item = routing.alert(name, severity, instance, self.start, self.end)
        item["status"] = status
        if status == "firing":
            item["endsAt"] = "0001-01-01T00:00:00Z"
        return item

    def batch(self, *items, receiver="page", instance="engine-a"):
        return {
            "receiver": receiver,
            "version": "4",
            "status": "firing" if any(i["status"] == "firing" for i in items) else "resolved",
            "truncatedAlerts": 0,
            "groupLabels": {"job": "apexes-engine", "instance": instance},
            "alerts": list(items),
        }

    def test_grouped_page_and_independent_warning(self):
        self.capture.observe("page", self.batch(self.item(), self.item(routing.STALE)))
        self.capture.observe("warn", self.batch(
            self.item(routing.WARN, instance="engine-b"), receiver="warn", instance="engine-b"))
        batches = self.capture.snapshot()
        self.assertTrue(routing.grouped(batches, "engine-a"))
        self.assertFalse(routing.grouped(batches, "engine-b"))
        self.assertEqual(routing.matching(batches, "warn", "engine-b", routing.WARN, "firing")[2],
                         self.start)
        self.assertIsNone(routing.matching(batches, "warn", "engine-a", routing.WARN, "firing"))

    def test_resolved_pair_preserves_exact_start_and_end(self):
        self.capture.observe("page", self.batch(self.item(status="resolved"),
                                                 self.item(routing.STALE, status="resolved")))
        item = routing.matching(self.capture.snapshot(), "page", "engine-a", routing.PAGE, "resolved")
        self.assertEqual(item, (routing.PAGE, "resolved", self.start, self.end))

    def test_mixed_batch_group_status_is_firing(self):
        payload = self.batch(self.item(), self.item(routing.STALE, status="resolved"))
        self.capture.observe("page", payload)
        self.assertFalse(routing.grouped(self.capture.snapshot(), "engine-a"))
        payload["status"] = "resolved"
        with self.assertRaises(ValueError):
            self.capture.observe("page", payload)

    def test_rejects_invalid_envelope_fields(self):
        baseline = self.batch(self.item())
        changes = [
            ("receiver", "warn"), ("version", "3"), ("status", "unknown"),
            ("truncatedAlerts", 1), ("groupLabels", {}),
            ("alerts", []), ("alerts", [self.item()] * 17),
        ]
        for key, value in changes:
            with self.subTest(key=key, value=str(value)[:80]):
                payload = copy.deepcopy(baseline)
                payload[key] = value
                with self.assertRaises(ValueError):
                    self.capture.observe("page", payload)
        self.assertEqual(self.capture.snapshot(), [])

    def test_rejects_duplicate_and_cross_instance_alerts(self):
        for payload in [
            self.batch(self.item(), self.item()),
            self.batch(self.item(instance="engine-b")),
            self.batch(self.item(routing.WARN)),
            self.batch(self.item("UnknownAlert")),
        ]:
            with self.subTest(payload=payload):
                with self.assertRaises(ValueError):
                    self.capture.observe("page", payload)
        self.assertEqual(self.capture.snapshot(), [])

    def test_rejects_extra_labels(self):
        item = self.item()
        item["labels"]["credential"] = "synthetic"
        with self.assertRaises(ValueError):
            self.capture.observe("page", self.batch(item))

    def test_rejects_invalid_lifecycle(self):
        for status, end in [
            ("resolved", "0001-01-01T00:00:00Z"),
            ("firing", "2025-12-31T00:00:00Z"),
            ("firing", "2026-01-01T00:00:00"),
            ("unknown", self.end.isoformat()),
        ]:
            with self.subTest(status=status, end=end):
                item = self.item(status=status)
                item["endsAt"] = end
                with self.assertRaises(ValueError):
                    self.capture.observe("page", self.batch(item))

    def test_capture_limit_is_bounded(self):
        with patch.object(routing, "MAX_BATCHES", 1):
            payload = self.batch(self.item())
            self.capture.observe("page", payload)
            with self.assertRaises(ValueError):
                self.capture.observe("page", payload)
            self.assertEqual(len(self.capture.snapshot()), 1)

    def test_protocol_failure_is_sticky(self):
        self.capture.fail()
        with self.assertRaises(ValueError):
            self.capture.snapshot()

    def post(self, address, path, body, content_type="application/json"):
        conn = http.client.HTTPConnection(address, timeout=3)
        try:
            conn.request("POST", path, body, {"Content-Type": content_type})
            response = conn.getresponse()
            response.read()
            return response.status
        finally:
            conn.close()

    def test_loopback_handler_accepts_real_shape(self):
        with routing.webhook(self.capture) as address:
            self.assertEqual(self.post(address, "/page", json.dumps(self.batch(self.item()))), 200)
        self.assertEqual(len(self.capture.snapshot()), 1)

    def test_loopback_handler_refuses_duplicate_json_keys(self):
        with routing.webhook(self.capture) as address:
            self.assertEqual(self.post(address, "/page", '{"receiver":"page","receiver":"warn"}'), 400)
        with self.assertRaises(ValueError):
            self.capture.snapshot()

    def test_loopback_handler_refuses_wrong_route_and_media(self):
        for path, media in [("/unexpected", "application/json"), ("/page", "text/plain")]:
            capture = routing.Capture()
            with routing.webhook(capture) as address:
                self.assertEqual(self.post(address, path, json.dumps(self.batch(self.item())), media), 400)
            with self.assertRaises(ValueError):
                capture.snapshot()

    def test_loopback_handler_refuses_oversized_body(self):
        with patch.object(routing, "MAX_BODY", 32), routing.webhook(self.capture) as address:
            self.assertEqual(self.post(address, "/page", "x" * 33), 400)
        with self.assertRaises(ValueError):
            self.capture.snapshot()


class ConfigurationTests(unittest.TestCase):
    def test_config_has_only_local_destinations_and_fixed_policy(self):
        config = routing.configuration("127.0.0.1:12345")
        self.assertEqual(config["route"]["group_by"], ["job", "instance"])
        self.assertEqual(config["inhibit_rules"][0]["equal"], ["job", "instance"])
        self.assertEqual(config["inhibit_rules"][0]["target_matchers"], ['severity="warn"'])
        self.assertEqual([r["receiver"] for r in config["route"]["routes"]], ["page", "warn"])
        for receiver in config["receivers"]:
            self.assertEqual(receiver["webhook_configs"], [{
                "url": "http://127.0.0.1:12345/" + receiver["name"], "send_resolved": True,
            }])

    def test_non_loopback_or_invalid_addresses_refused(self):
        for address in ["localhost:1234", "0.0.0.0:1234", "127.0.0.1:0",
                        "127.0.0.1:65536", "127.0.0.1:abc", "127.0.0.1:1/path",
                        "127.0.0.1:1@remote.example", "example.com:80"]:
            with self.subTest(address=address):
                with self.assertRaises(ValueError):
                    routing.configuration(address)
                with self.assertRaises(ValueError):
                    routing.request(address, "/-/ready")

    def test_api_rejects_arbitrary_paths(self):
        with self.assertRaises(ValueError):
            routing.request("127.0.0.1:12345", "/unexpected")

    def test_wrong_binary_version_refused_before_process_start(self):
        from pathlib import Path
        import subprocess
        with patch.object(Path, "resolve", return_value=Path("/synthetic")), \
                patch.object(subprocess, "run", return_value=subprocess.CompletedProcess(
                    [], 0, stdout="alertmanager, version 0.0.0 ", stderr="")), \
                patch.object(routing, "process") as process:
            with self.assertRaises(ValueError):
                routing.qualify("/synthetic")
            process.assert_not_called()


if __name__ == "__main__":
    unittest.main()
