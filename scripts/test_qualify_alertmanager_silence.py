"""Deterministic regressions for the selected silence qualification."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import http.client
import json
import unittest
from unittest.mock import patch

import qualify_alertmanager_routing as routing
import qualify_alertmanager_silence as silence

START = datetime(2026, 12, 1, tzinfo=timezone.utc)
END = START + timedelta(minutes=5)
ID = "01234567-89ab-4def-8123-456789abcdef"
CREATED = START + timedelta(seconds=1)
RELEASE = START + timedelta(seconds=10)


def silence_record():
    return {**silence.silence_payload(START, END), "id": ID,
            "status": {"state": "active"}, "startsAt": CREATED.isoformat()}


def alert_records(released=False):
    result = []
    for receiver, instance, name in silence.TARGETS:
        muted = (receiver, instance, name) == silence.SELECTED and not released
        item = routing.alert(name, receiver, instance, START, END)
        item["status"] = {"state": "suppressed" if muted else "active",
                          "silencedBy": [ID] if muted else [], "inhibitedBy": []}
        result.append(item)
    return result


class PolicyTests(unittest.TestCase):
    def test_exact_silence_and_independent_routing(self):
        config = silence.configuration("127.0.0.1:1234")
        self.assertEqual(config["inhibit_rules"], [])
        self.assertEqual(config["route"]["group_by"], ["job", "instance"])
        self.assertEqual(config["route"]["repeat_interval"], "1h")
        value = silence.silence_payload(START, END)
        self.assertEqual({m["name"]: m["value"] for m in value["matchers"]}, silence.MATCHERS)
        self.assertTrue(all(m["isRegex"] is False and m["isEqual"] is True for m in value["matchers"]))
        with self.assertRaises(ValueError):
            silence.configuration("8.8.8.8:1234")

    def test_normalized_silence_start_and_exact_expiry(self):
        value = silence_record()
        self.assertTrue(silence.validate_silence(value, ID, START, END, CREATED, "active"))
        for invalid in (START-timedelta(milliseconds=1), CREATED+timedelta(milliseconds=1)):
            with self.assertRaises(ValueError):
                silence.validate_silence(dict(value, startsAt=invalid.isoformat()),
                                         ID, START, END, CREATED, "active")
        with self.assertRaises(ValueError):
            silence.validate_silence(dict(value, endsAt=RELEASE.isoformat()),
                                     ID, START, END, CREATED, "active")

    def test_expiry_must_follow_selected_delete_boundary(self):
        value = silence_record()
        self.assertFalse(silence.validate_silence(value, ID, START, END, CREATED, "expired", RELEASE))
        value["status"]["state"] = "expired"
        value["endsAt"] = (RELEASE-timedelta(microseconds=500)).isoformat()
        self.assertTrue(silence.validate_silence(value, ID, START, END, CREATED, "expired", RELEASE))
        for wrong in (RELEASE-timedelta(milliseconds=2), END):
            with self.assertRaises(ValueError):
                silence.validate_silence(dict(value, endsAt=wrong.isoformat()),
                                         ID, START, END, CREATED, "expired", RELEASE)

    def test_refuse_changed_scope_and_identity(self):
        for mutate in (
            lambda v: v.update(id="foreign"),
            lambda v: v.update(comment="foreign"),
            lambda v: v["matchers"].pop(),
            lambda v: v["matchers"][0].update(isRegex=True),
            lambda v: v["matchers"][0].update(isEqual=False),
            lambda v: v["matchers"][0].update(isEqual=1),
            lambda v: v["matchers"][0].update(value=".*"),
            lambda v: v["matchers"].__setitem__(0, v["matchers"][1]),
        ):
            value = silence_record()
            mutate(value)
            with self.subTest(mutate=mutate), self.assertRaises(ValueError):
                silence.validate_silence(value, ID, START, END, CREATED, "active")

    def test_api_admission_refuses_nonlocal_or_unselected_paths_before_io(self):
        for method, path, address, body in (
            ("GET", "/api/v2/alerts", "8.8.8.8:1234", None),
            ("POST", "/api/v2/alerts", "127.0.0.1:1234", {}),
            ("DELETE", "/api/v2/silence/../../", "127.0.0.1:1234", None),
            ("GET", "/api/v2/silence/"+ID+"?x=y", "127.0.0.1:1234", None),
            ("DELETE", "/api/v2/silences", "127.0.0.1:1234", None),
            ("POST", "/api/v2/silences", "127.0.0.1:1234", None),
            ("GET", "/api/v2/alerts", "127.0.0.1:1234", {}),
        ):
            with self.subTest(method=method, path=path), patch.object(silence, "build_opener") as opener:
                with self.assertRaises(ValueError):
                    silence.api(address, method, path, body)
                opener.assert_not_called()

    def test_strict_uuid_and_bounded_json(self):
        self.assertEqual(silence.silence_id(ID), ID)
        for value in (ID.upper(), ID.replace("-", ""), None, "../anything"):
            with self.assertRaises(ValueError):
                silence.silence_id(value)
        for raw in (b'{"x":1,"x":2}', b'{"x":NaN}', b"", b"\xff",
                    b" "* (routing.MAX_BODY+1)):
            with self.assertRaises(ValueError):
                silence.decode(raw)

    def test_suppression_and_release_require_exact_three_alerts(self):
        self.assertTrue(silence.alert_states(alert_records(), ID))
        self.assertTrue(silence.alert_states(alert_records(True), ID, released=True))
        self.assertFalse(silence.alert_states(alert_records(), ID, released=True))
        self.assertFalse(silence.alert_states(alert_records(True), ID))
        self.assertFalse(silence.alert_states(alert_records()[:2], ID))
        records = alert_records()
        records[1]["status"]["state"] = "unprocessed"
        self.assertFalse(silence.alert_states(records, ID))

    def test_control_suppression_duplicate_or_foreign_source_refused(self):
        for mutate in (
            lambda v: v[1]["status"].update(state="suppressed"),
            lambda v: v[2]["status"].update(silencedBy=[ID]),
            lambda v: v[0]["status"].update(silencedBy=["foreign"]),
            lambda v: v[0]["status"].update(inhibitedBy=["foreign"]),
            lambda v: v[0]["labels"].update(instance="other"),
            lambda v: v.__setitem__(2, deepcopy(v[1])),
        ):
            records = alert_records()
            mutate(records)
            with self.subTest(mutate=mutate), self.assertRaises(ValueError):
                silence.alert_states(records, ID)


class Clock:
    def __init__(self):
        self.elapsed = 0

    def monotonic(self):
        return self.elapsed

    def wall(self):
        return START+timedelta(seconds=self.elapsed)

    def sleep(self, seconds):
        self.elapsed += seconds


class Child:
    def poll(self):
        return None


class CaptureTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.capture = silence.Capture(START, END, now=self.clock.wall)

    def payload(self, target, phase="firing", end=END):
        receiver, instance, name = target
        alert = routing.alert(name, receiver, instance, START, end)
        alert["status"] = phase
        return {"receiver": receiver, "version": "4", "status": phase, "truncatedAlerts": 0,
                "groupLabels": {"job": "apexes-engine", "instance": instance}, "alerts": [alert]}

    def observe(self, target, phase="firing", end=END):
        return self.capture.observe(target[0], self.payload(target, phase, end))

    def controls(self):
        for target in silence.CONTROLS:
            self.assertEqual(self.observe(target), 200)

    def firing(self):
        self.controls()
        self.clock.sleep(4)
        self.capture.begin_release()
        self.clock.sleep(1)
        self.assertEqual(self.observe(silence.SELECTED), 200)

    def complete(self):
        self.firing()
        boundary = self.capture.begin_resolution()
        self.clock.sleep(1)
        for target in silence.TARGETS:
            self.observe(target, "resolved", boundary)

    def test_warning_before_release_is_refused_even_with_controls(self):
        self.controls()
        with self.assertRaises(ValueError):
            self.observe(silence.SELECTED)
        self.assertEqual(len(self.capture.snapshot()), 2)

    def test_release_and_resolution_require_prior_observations(self):
        with self.assertRaises(ValueError):
            self.capture.begin_release()
        self.controls()
        self.capture.begin_release()
        with self.assertRaises(ValueError):
            self.capture.begin_release()
        with self.assertRaises(ValueError):
            self.capture.begin_resolution()

    def test_resolution_requires_correct_boundary_and_firing(self):
        self.firing()
        target = silence.SELECTED
        with self.assertRaises(ValueError):
            self.observe(target, "resolved", self.clock.wall())
        boundary = self.capture.begin_resolution()
        with self.assertRaises(ValueError):
            self.observe(target, "resolved", boundary-timedelta(seconds=1))
        with self.assertRaises(ValueError):
            self.observe(target, "resolved", boundary+timedelta(seconds=1))
        self.assertEqual(self.observe(target, "resolved", boundary), 200)

    def test_firing_identity_and_clock_cannot_change(self):
        self.controls()
        target = silence.CONTROLS[0]
        with self.assertRaises(ValueError):
            self.observe(target, end=END+timedelta(seconds=1))
        self.clock.elapsed = -1
        with self.assertRaises(ValueError):
            self.observe(target)

    def test_full_suppression_interval_and_continuous_checks(self):
        self.controls()
        calls = []
        def predicate():
            calls.append(self.clock.monotonic())
            return True
        polls = silence.observe_suppression(Child(), 10, self.capture, predicate,
                                           clock=self.clock.monotonic, sleep=self.clock.sleep)
        self.assertEqual(polls, len(calls))
        self.assertGreaterEqual(calls[-1]-calls[0], silence.SUPPRESSION_SECONDS)
        self.assertGreaterEqual(polls, 2)

    def test_suppression_loss_or_deadline_is_fatal(self):
        self.controls()
        with self.assertRaises(ValueError):
            silence.observe_suppression(Child(), 10, self.capture, lambda: self.clock.elapsed < 1,
                                        clock=self.clock.monotonic, sleep=self.clock.sleep)
        with self.assertRaises(ValueError):
            silence.observe_suppression(Child(), 2, self.capture, lambda: True,
                                        clock=self.clock.monotonic, sleep=self.clock.sleep)

    def test_webhook_refusal_is_sticky(self):
        with routing.webhook(self.capture) as address:
            connection = http.client.HTTPConnection(address, timeout=2)
            try:
                connection.request("POST", "/warn", json.dumps(self.payload(silence.SELECTED)),
                                   {"Content-Type": "application/json"})
                self.assertEqual(connection.getresponse().status, 400)
            finally:
                connection.close()
        with self.assertRaises(ValueError):
            self.capture.snapshot()

    def test_receipt_requires_complete_lifecycles_and_has_no_production_claims(self):
        with self.assertRaises(ValueError):
            silence.receipt(b"config", self.capture, 10)
        self.complete()
        result = silence.receipt(b"config", self.capture, 10)
        self.assertEqual(result["notification_count"], 6)
        self.assertEqual(result["configuration_sha256"], hashlib.sha256(b"config").hexdigest())
        self.assertEqual(len(result["lifecycles"]), 3)
        for key in ("external_pager_qualified", "operator_acknowledgement_qualified",
                    "deployment_authorized"):
            self.assertIs(result[key], False)
        with self.assertRaises(ValueError):
            silence.receipt(b"config", self.capture, 1)

    def test_duplicates_are_not_exactly_once_claims(self):
        self.complete()
        self.observe(silence.SELECTED, "resolved", self.capture.resolved_at)
        self.assertEqual(silence.receipt(b"config", self.capture, 10)["notification_count"], 7)


if __name__ == "__main__":
    unittest.main()
