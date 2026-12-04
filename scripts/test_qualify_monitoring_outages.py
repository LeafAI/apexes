"""Synthetic contracts and deterministic state-machine tests."""
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import qualify_monitoring_outages as outage
import qualify_monitoring_delivery as delivery
import qualify_monitoring_chain as chain

INSTANCE = "127.0.0.1:12345"
ADDRESS = "127.0.0.1:23456"
START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def at(seconds):
    return START + timedelta(seconds=seconds)


def incident(name, offset=0):
    return outage.Incident(name, at(offset), at(offset+63), 1.0, 62.0,
                           (name, "firing", at(offset+61), at(offset+120)),
                           (name, "resolved", at(offset+61), at(offset+64)))


def batch(item, receiver="page", instance=INSTANCE):
    return (receiver, instance, (item,))


def vector(labels, value="1", timestamp=123.0):
    return {"status": "success", "data": {"resultType": "vector", "result":
            [{"metric": labels, "value": [timestamp, value]}]}}


def labels(metric, **extra):
    return {"__name__": metric, "job": "apexes-engine", "instance": INSTANCE, **extra}


class ExporterTests(unittest.TestCase):
    def test_modes_and_authentication(self):
        exporter = outage.Exporter()
        auth = "Bearer " + delivery.TOKEN
        self.assertIn(outage.IDLE.encode(), exporter.scrape(auth))
        exporter.mode("denied")
        self.assertIsNone(exporter.scrape(auth))
        exporter.mode("missing")
        body = exporter.scrape(auth)
        self.assertNotIn(outage.IDLE.encode(), body)
        self.assertIn(b"apexes_kill_switch_engaged 0", body)
        self.assertIsNone(exporter.scrape(None))
        exporter.mode("healthy")
        self.assertIn(outage.IDLE.encode(), exporter.scrape(auth))
        self.assertEqual(exporter.snapshot()[:2], (3, 2))

    def test_invalid_mode_refused_without_mutation(self):
        exporter = outage.Exporter()
        exporter.mode("denied")
        with self.assertRaises(ValueError):
            exporter.mode("wrong")
        self.assertIsNone(exporter.scrape("Bearer " + delivery.TOKEN))

    def test_capture_selected_alerts_only(self):
        capture = outage.capture_factory(instances=(INSTANCE,))
        self.assertEqual(capture.expected, {outage.DOWN: "page", outage.MISSING: "page"})
        self.assertEqual(capture.instances, {INSTANCE})


class QueryTests(unittest.TestCase):
    def test_exact_vector_and_absent_metric(self):
        wanted = labels("up")
        self.assertEqual(outage.selected_vector(vector(wanted), wanted, ("0", "1")), 1)
        self.assertEqual(outage.selected_vector(vector(wanted, "0"), wanted, ("0", "1")), 0)
        response = vector(wanted)
        response["data"]["result"] = []
        self.assertIsNone(outage.selected_vector(response, wanted, ("0", "1")))

    def test_invalid_or_ambiguous_vector(self):
        wanted = labels("up")
        for response in (vector(labels("up", extra="bad")), vector(wanted, "NaN"),
                         vector(wanted, 1), vector(wanted, timestamp=True),
                         vector(wanted, timestamp=float("inf"))):
            with self.subTest(response=response), self.assertRaises(ValueError):
                outage.selected_vector(response, wanted, ("0", "1"))
        response = vector(wanted)
        response["data"]["result"] *= 2
        with self.assertRaises(ValueError):
            outage.selected_vector(response, wanted, ("0", "1"))

    def test_alert_query_bound_to_name_state_and_instance(self):
        for name in outage.ALERTS:
            for state in ("pending", "firing"):
                expected = labels("ALERTS", alertname=name, alertstate=state, severity="page")
                with patch.object(delivery, "request_json", return_value=vector(expected)) as query:
                    self.assertEqual(outage.alert_sample(ADDRESS, INSTANCE, name, state), 1)
                    args = query.call_args.args
                    self.assertEqual(args[0], ADDRESS)
                    expression = parse_qs(urlsplit(args[1]).query)["query"][0]
                    self.assertIn('alertname="' + name + '"', expression)
                    self.assertIn('alertstate="' + state + '"', expression)

    def test_invalid_query_never_contacts_endpoint(self):
        with patch.object(delivery, "request_json") as request:
            for address, instance, name, state in (
                ("example.com:80", INSTANCE, outage.DOWN, "pending"),
                (ADDRESS, "0.0.0.0:80", outage.DOWN, "pending"),
                (ADDRESS, INSTANCE, "unknown", "pending"),
                (ADDRESS, INSTANCE, outage.DOWN, "resolved"),
            ):
                with self.assertRaises(ValueError):
                    outage.alert_sample(address, instance, name, state)
            request.assert_not_called()


class LifecycleTests(unittest.TestCase):
    def test_ignore_old_firing_and_wrong_resolution(self):
        current = incident(outage.DOWN)
        older = (outage.DOWN, "firing", at(-1), at(100))
        wrong = (outage.DOWN, "resolved", at(60), at(64))
        premature = (outage.DOWN, "resolved", at(61), at(62))
        batches = [batch(i) for i in (older, current.first, wrong, premature, current.last)]
        self.assertEqual(outage.selected_event(batches, INSTANCE, outage.DOWN, "firing", START),
                         current.first)
        self.assertEqual(outage.selected_event(batches, INSTANCE, outage.DOWN, "resolved",
                                               current.cleared, current.first), current.last)
        self.assertIsNone(outage.selected_event(batches, INSTANCE, outage.DOWN, "resolved",
                                                current.cleared))

    def test_wrong_receiver_or_instance(self):
        item = incident(outage.DOWN)
        for record in (batch(item.first, "warn"), batch(item.first, instance=ADDRESS)):
            with self.assertRaises(ValueError):
                outage.selected_event([record], INSTANCE, outage.DOWN, "firing", START)

    def test_incident_requires_pending_and_full_hold(self):
        item = incident(outage.DOWN)
        batches = [batch(item.first), batch(item.last)]
        outage.verify_incident(item, INSTANCE, batches)
        for altered in (replace(item, pending_elapsed=62.0),
                        replace(item, pending_elapsed=-1), replace(item, firing_elapsed=59.9),
                        replace(item, firing_elapsed=float("nan")),
                        replace(item, first=(outage.DOWN, "firing", at(-1), at(120))),
                        replace(item, cleared=at(65))):
            with self.assertRaises(ValueError):
                outage.verify_incident(altered, INSTANCE, batches)
        with self.assertRaises(ValueError):
            outage.verify_incident(item, INSTANCE, [batch(item.first)])

    def test_receipt_two_nonoverlapping_incidents_and_no_production_claim(self):
        items = [incident(outage.DOWN), incident(outage.MISSING, 70)]
        capture = outage.capture_factory(instances=(INSTANCE,))
        capture.batches = [batch(event) for item in items for event in (item.first, item.last)]
        exporter = outage.Exporter()
        exporter.scrape("Bearer " + delivery.TOKEN)
        exporter.scrape(None)
        result = outage.receipt(b"rules", b"prom", b"manager", INSTANCE, items, exporter, capture)
        self.assertEqual([item["alert"] for item in result["incidents"]], list(outage.ALERTS))
        self.assertEqual(result["required_hold_seconds"], 60)
        self.assertEqual(result["webhook_batches"], 4)
        for key in ("production_stack_qualified", "external_pager_qualified",
                    "deployment_authorized"):
            self.assertIs(result[key], False)
        self.assertNotIn(delivery.TOKEN, json.dumps(result))
        for changed in (items[:1], items[::-1], [items[0], incident(outage.MISSING, 2)]):
            with self.assertRaises(ValueError):
                outage.receipt(b"r", b"p", b"m", INSTANCE, changed, exporter, capture)
        capture.fail()
        with self.assertRaises(ValueError):
            outage.receipt(b"r", b"p", b"m", INSTANCE, items, exporter, capture)


class ExerciseTests(unittest.TestCase):
    """Drive the actual drill with a deterministic monotonic clock and API fixture."""

    def test_sequential_pending_firing_recovery_and_discrimination(self):
        exporter = outage.Exporter()
        capture = outage.capture_factory(instances=(INSTANCE,))
        now = [0.0]
        start = [0.0]
        mode = ["healthy"]
        selected = [None]

        def set_mode(value):
            mode[0] = value
            start[0] = now[0]
            exporter.deny = value == "denied"
            exporter.missing = value == "missing"
            if value != "healthy":
                selected[0] = outage.DOWN if value == "denied" else outage.MISSING
            else:
                name = selected[0]
                if name is not None:
                    first = next(group[0] for _, _, group in capture.batches
                                 if group[0][:2] == (name, "firing"))
                    capture.batches.append(batch((name, "resolved", first[2], at(now[0]))))

        def sample(_address, _instance, metric):
            body = exporter.scrape("Bearer " + delivery.TOKEN)
            if metric == "up":
                return int(body is not None)
            return 0 if body and not exporter.missing else None

        def alert_sample(_address, _instance, name, state):
            if mode[0] == "healthy" or name != selected[0]:
                return None
            elapsed = now[0]-start[0]
            if elapsed >= 60:
                if state == "firing":
                    return 1
                return None
            return 1 if state == "pending" else None

        def wait(_children, _deadline, label, predicate):
            for _ in range(150):
                now[0] += 1
                exporter.scrape("Bearer " + delivery.TOKEN)
                if mode[0] != "healthy" and now[0]-start[0] == 60:
                    name = selected[0]
                    capture.batches.append(batch((name, "firing", at(now[0]), at(now[0]+30))))
                result = predicate()
                if result:
                    return result
            raise AssertionError(label)

        # Initial accepted scrape counter is checked before querying up.
        exporter.scrape("Bearer " + delivery.TOKEN)
        with patch.object(exporter, "mode", side_effect=set_mode), \
             patch.object(outage, "sample", side_effect=sample), \
             patch.object(outage, "alert_sample", side_effect=alert_sample), \
             patch.object(outage.time, "monotonic", side_effect=lambda: now[0]), \
             patch.object(outage, "datetime") as date, \
             patch.object(chain, "wait_for", side_effect=wait), \
             patch.object(outage.routing, "request", return_value=b"ready"):
            date.now.side_effect = lambda _: at(now[0])
            result = outage.exercise(Mock(), Mock(), ADDRESS, ADDRESS, INSTANCE, exporter, capture)
        self.assertEqual([item.name for item in result], list(outage.ALERTS))
        self.assertEqual([item.firing_elapsed for item in result], [60, 60])
        self.assertEqual(mode[0], "healthy")


if __name__ == "__main__":
    unittest.main()
