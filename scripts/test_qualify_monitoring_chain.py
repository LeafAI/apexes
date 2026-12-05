"""Deterministic monitoring-chain contract tests, without external services."""
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError

import qualify_monitoring_chain as chain
import qualify_monitoring_delivery as delivery
import qualify_alertmanager_routing as routing

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
INSTANCE = "127.0.0.1:12345"
MANAGER = "127.0.0.1:23456"


def incident(name, status, start=START, end=None):
    return (name, status, start, end if end is not None else start + timedelta(seconds=2))


def batch(*items, receiver="page", instance=INSTANCE):
    return (receiver, instance, items)


def lifecycle():
    return {
        routing.PAGE: (incident(routing.PAGE, "firing"),
                       incident(routing.PAGE, "resolved")),
        routing.STALE: (
            incident(routing.STALE, "firing", START + timedelta(seconds=4)),
            incident(routing.STALE, "resolved", START + timedelta(seconds=4)),
        ),
    }


class ExporterTests(unittest.TestCase):
    def test_initial_metrics(self):
        exporter = chain.Exporter()
        body = exporter.scrape("Bearer " + delivery.TOKEN)
        self.assertEqual(body, b"apexes_kill_switch_engaged 0\n"
                         b"apexes_market_data_idle_seconds 0\n"
                         b"apexes_unflattened_positions 0\n")
        self.assertEqual(exporter.snapshot(), (1, 0, []))

    def test_independent_states_and_recovery(self):
        exporter = chain.Exporter()
        auth = "Bearer " + delivery.TOKEN
        exporter.set_health(engaged=True)
        self.assertIn(b"engaged 1\n", exporter.scrape(auth))
        exporter.set_health(stale=True)
        body = exporter.scrape(auth)
        self.assertIn(b"engaged 0\n", body)
        self.assertIn(b"idle_seconds 16\n", body)
        exporter.set_health(deny=True)
        self.assertIsNone(exporter.scrape(auth))
        exporter.set_health()
        self.assertIn(b"idle_seconds 0\n", exporter.scrape(auth))
        self.assertEqual(exporter.snapshot()[:2], (3, 1))

    def test_exact_synthetic_authorization(self):
        exporter = chain.Exporter()
        for invalid in (None, "", "Bearer wrong", delivery.TOKEN):
            with self.subTest(invalid=invalid):
                self.assertIsNone(exporter.scrape(invalid))
        self.assertEqual(exporter.snapshot()[:2], (0, 4))

    def test_invalid_state_does_not_mutate(self):
        exporter = chain.Exporter()
        exporter.set_health(engaged=True)
        with self.assertRaises(ValueError):
            exporter.set_health(stale=1)
        self.assertIn(b"engaged 1\n", exporter.scrape("Bearer " + delivery.TOKEN))


class ConfigurationTests(unittest.TestCase):
    def test_distinct_local_scrape_and_notification_targets(self):
        config = chain.configuration(INSTANCE, Path("rules"), Path("token"), MANAGER)
        self.assertEqual(config["scrape_configs"][0]["static_configs"],
                         [{"targets": [INSTANCE]}])
        self.assertEqual(config["alerting"]["alertmanagers"][0]["static_configs"],
                         [{"targets": [MANAGER]}])
        self.assertEqual(config["scrape_configs"][0]["authorization"]["credentials_file"],
                         "token")
        self.assertEqual(config["rule_files"], ["rules"])
        self.assertEqual(config["global"]["evaluation_interval"], "1s")

    def test_refuse_invalid_or_shared_endpoint(self):
        for first, second in (
            (INSTANCE, INSTANCE), ("0.0.0.0:123", MANAGER),
            (INSTANCE, "example.org:123"), (INSTANCE, "127.0.0.1:0"),
            ("127.0.0.1:65536", MANAGER),
        ):
            with self.subTest(first=first, second=second), self.assertRaises(ValueError):
                chain.configuration(first, Path("rules"), Path("token"), second)

    def test_pinned_executable_version(self):
        with tempfile.TemporaryDirectory() as temp:
            binary = Path(temp) / "prometheus"
            binary.touch()
            with patch.object(chain.subprocess, "run") as execute:
                execute.return_value = subprocess.CompletedProcess([], 0,
                    "prometheus, version " + delivery.VERSION + " (revision fixture)\n", "")
                self.assertEqual(chain.check_version(binary, "prometheus", delivery.VERSION),
                                 binary.resolve(strict=True))
                args, kwargs = execute.call_args
                self.assertEqual(args[0], [str(binary.resolve(strict=True)), "--version"])
                self.assertEqual(kwargs["timeout"], 5)
                self.assertEqual(set(kwargs["env"]), {"PATH", "LC_ALL"})
                execute.return_value.stdout = "prometheus, version 1.0.0 (fixture)"
                with self.assertRaises(ValueError):
                    chain.check_version(binary, "prometheus", delivery.VERSION)


class NotificationTests(unittest.TestCase):
    def test_ignore_old_firing_and_select_new(self):
        old = incident(routing.PAGE, "firing", START - timedelta(seconds=2))
        current = incident(routing.PAGE, "firing")
        self.assertEqual(chain.observe_lifecycle([batch(old), batch(current)],
                         INSTANCE, routing.PAGE, "firing", START), current)

    def test_repeated_firing_needs_distinct_start(self):
        old = incident(routing.PAGE, "firing")
        current = incident(routing.PAGE, "firing", START + timedelta(seconds=1))
        self.assertEqual(chain.observe_lifecycle([batch(old), batch(current)],
                         INSTANCE, routing.PAGE, "firing", START, old), current)

    def test_resolution_requires_matching_start_and_boundary(self):
        firing = incident(routing.PAGE, "firing")
        wrong_start = incident(routing.PAGE, "resolved", START + timedelta(seconds=1))
        early = incident(routing.PAGE, "resolved", end=START)
        final = incident(routing.PAGE, "resolved")
        self.assertEqual(chain.observe_lifecycle([batch(wrong_start, early), batch(final)],
                         INSTANCE, routing.PAGE, "resolved",
                         START + timedelta(seconds=1), firing), final)

    def test_resolution_without_firing_cannot_be_selected(self):
        self.assertIsNone(chain.observe_lifecycle([batch(incident(routing.PAGE, "resolved"))],
                          INSTANCE, routing.PAGE, "resolved", START))

    def test_wrong_instance_and_receiver_refused(self):
        event = incident(routing.PAGE, "firing")
        for record in (batch(event, receiver="warn"), batch(event, instance=MANAGER)):
            with self.assertRaises(ValueError):
                chain.observe_lifecycle([record], INSTANCE, routing.PAGE, "firing", START)

    def test_unselected_alert_does_not_satisfy_transition(self):
        self.assertIsNone(chain.observe_lifecycle([batch(incident(routing.STALE, "firing"))],
                          INSTANCE, routing.PAGE, "firing", START))

    def test_invalid_selection_rejected(self):
        for name, status in (("unknown", "firing"), (routing.PAGE, "pending")):
            with self.assertRaises(ValueError):
                chain.observe_lifecycle([], INSTANCE, name, status, START)

    def test_lifecycle_rejects_missing_mismatched_and_overlapping_incidents(self):
        chain.verify_lifecycle(lifecycle())
        record = lifecycle()
        del record[routing.STALE]
        with self.assertRaises(ValueError):
            chain.verify_lifecycle(record)
        record = lifecycle()
        record[routing.STALE] = (incident(routing.STALE, "firing"),
                                 incident(routing.STALE, "resolved"))
        with self.assertRaises(ValueError):
            chain.verify_lifecycle(record)
        record = lifecycle()
        record[routing.PAGE] = (incident(routing.PAGE, "firing"),
                                incident(routing.PAGE, "resolved", START + timedelta(seconds=1)))
        with self.assertRaises(ValueError):
            chain.verify_lifecycle(record)


class WaitTests(unittest.TestCase):
    def test_both_children_must_be_alive(self):
        for index in range(2):
            children = [Mock(), Mock()]
            for child in children:
                child.poll.return_value = None
            children[index].poll.return_value = 1
            predicate = Mock()
            with self.assertRaisesRegex(ValueError, "process exited"):
                chain.wait_for(children, chain.time.monotonic() + 1, "stage", predicate)
            predicate.assert_not_called()

    def test_transient_failures_can_recover(self):
        children = [Mock(), Mock()]
        for child in children:
            child.poll.return_value = None
        predicate = Mock(side_effect=[URLError("fixture"), HTTPError("http://localhost",
                              503, "fixture", {}, None), False, "ready"])
        with patch.object(chain.time, "sleep"):
            self.assertEqual(chain.wait_for(children, chain.time.monotonic() + 2,
                                            "stage", predicate), "ready")
        self.assertEqual(predicate.call_count, 4)

    def test_deadline_and_nonretryable_http(self):
        with self.assertRaisesRegex(RuntimeError, "deadline: stage"):
            chain.wait_for([], chain.time.monotonic() - 1, "stage", Mock())
        predicate = Mock(side_effect=HTTPError("http://localhost", 401, "fixture", {}, None))
        with self.assertRaises(HTTPError):
            chain.wait_for([], chain.time.monotonic() + 1, "stage", predicate)


class EvidenceTests(unittest.TestCase):
    def test_no_production_claims_and_exact_digests(self):
        exporter = chain.Exporter()
        exporter.scrape("Bearer " + delivery.TOKEN)
        exporter.scrape(None)
        capture = routing.Capture(instances=(INSTANCE,))
        capture.batches = [batch(item) for pair in lifecycle().values() for item in pair]
        result = chain.evidence(b"rules", b"prom", b"am", INSTANCE, lifecycle(),
                                exporter, capture)
        for key, data in (("rules_sha256", b"rules"),
                          ("prometheus_config_sha256", b"prom"),
                          ("alertmanager_config_sha256", b"am")):
            self.assertEqual(result[key], hashlib.sha256(data).hexdigest())
        self.assertEqual([item["alert"] for item in result["incidents"]], list(chain.ALERTS))
        self.assertIs(result["scrape_recovered"], True)
        self.assertIs(result["synthetic_exporter"], True)
        for field in ("deployment_authorized", "external_pager_qualified",
                      "production_stack_qualified"):
            self.assertIs(result[field], False)
        self.assertNotIn(delivery.TOKEN, json.dumps(result))

    def test_missing_scrape_or_webhook_protocol_failure_refuses_receipt(self):
        exporter = chain.Exporter()
        capture = routing.Capture(instances=(INSTANCE,))
        with self.assertRaises(ValueError):
            chain.evidence(b"r", b"p", b"a", INSTANCE, lifecycle(), exporter, capture)
        exporter.scrape("Bearer " + delivery.TOKEN)
        exporter.scrape(None)
        capture.fail()
        with self.assertRaises(ValueError):
            chain.evidence(b"r", b"p", b"a", INSTANCE, lifecycle(), exporter, capture)

    def test_cli_refusal_has_no_receipt(self):
        result = subprocess.run([sys.executable, str(Path(chain.__file__)), "--prometheus",
                                 "/nonexistent-fixture", "--alertmanager", "/nonexistent-fixture"],
                                capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, "")
        self.assertIn("refused", result.stderr)
        self.assertNotIn("/nonexistent-fixture", result.stderr)


if __name__ == "__main__":
    unittest.main()
