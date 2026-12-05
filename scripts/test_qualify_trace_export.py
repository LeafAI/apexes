"""Deterministic strict OTLP fixture and reconciliation tests."""
import copy
import http.client
import json
from pathlib import Path
import subprocess
import sys
import unittest

import qualify_trace_export as qualification


def span(name, trace, ident, parent=None, completed=True):
    value = {
        "traceId": trace, "spanId": ident, "name": name, "kind": 1,
        "startTimeUnixNano": "1000", "endTimeUnixNano": "2000",
        "attributes": [{"key": "apexes.completed", "value": {"boolValue": completed}}],
    }
    if parent is not None:
        value["parentSpanId"] = parent
    return value


def fixture():
    return [
        span("exchange.submit", "a"*32, "3"*16, "2"*16),
        span("oms.submit", "a"*32, "2"*16, "1"*16),
        span("ems.dispatch", "a"*32, "1"*16),
        span("engine.command", "b"*32, "4"*16, completed=False),
    ]


def payload(items):
    return json.dumps({"resourceSpans": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "apexes-engine"}}]},
        "scopeSpans": [{"scope": {"name": "apexes.telemetry"}, "spans": items}],
    }]}).encode()


def metrics(confirmed, rejected, unconfirmed, batches):
    values = {
        "dropped_spans_total": 0, "failed_export_spans_total": rejected+unconfirmed,
        "queue_admitted_spans_total": confirmed+rejected+unconfirmed,
        "queue_full_spans_total": 0, "queue_closed_spans_total": 0, "queue_abandoned_spans_total": 0,
        "export_worker_active": 1, "export_queued_spans": 0, "export_inflight_spans": 0,
        "export_confirmed_spans_total": confirmed, "export_rejected_spans_total": rejected,
        "export_unconfirmed_spans_total": unconfirmed, "export_batches_total": batches,
    }
    return "".join(f"# TYPE apexes_trace_{key} "
                   f"{'counter' if key.endswith('_total') else 'gauge'}\n"
                   f"apexes_trace_{key} {value}\n" for key, value in values.items()).encode()


class PayloadTests(unittest.TestCase):
    def test_awaited_parent_chain_and_independent_cancelled_root(self):
        items = qualification.spans(payload(fixture()))
        qualification.verify_graph(items)
        self.assertEqual(len(items), 4)
        self.assertFalse(items[-1]["completed"])

    def test_extra_fields_or_data_refused(self):
        for key, value in (("status", {}), ("events", []), ("kind", True),
                           ("traceId", "0"*32), ("spanId", "A"*16),
                           ("startTimeUnixNano", "0"), ("endTimeUnixNano", "999"),
                           ("attributes", [{"key": "apexes.completed", "value": {"boolValue": 1}}])):
            items = fixture()
            items[0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                qualification.spans(payload(items))

    def test_wrong_parent_same_trace_and_duplicate_operations(self):
        for field, value in (("parentSpanId", "1"*16), ("traceId", "b"*32), ("spanId", "1"*16)):
            items = fixture()
            items[0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                qualification.verify_graph(qualification.spans(payload(items)))
        items = fixture()
        items[3]["traceId"] = items[0]["traceId"]
        with self.assertRaises(ValueError):
            qualification.verify_graph(qualification.spans(payload(items)))
        with self.assertRaises(ValueError):
            qualification.verify_graph(qualification.spans(payload(fixture()[:3])))

    def test_duplicate_json_and_boundaries(self):
        raw = payload(fixture())
        for bad in (b'{"resourceSpans":[],"resourceSpans":[]}', raw+b"{}", b"\xff",
                    b"x"*(qualification.MAX_BODY+1), payload([]), payload(fixture()+fixture())):
            with self.subTest(length=len(bad)), self.assertRaises(ValueError):
                qualification.spans(bad)

    def test_wrong_resource_or_scope_refused(self):
        value = json.loads(payload(fixture()))
        for key, item in (("resource", {}), ("scopeSpans", [])):
            modified = copy.deepcopy(value)
            modified["resourceSpans"][0][key] = item
            with self.assertRaises(ValueError):
                qualification.spans(json.dumps(modified).encode())


class ReconciliationTests(unittest.TestCase):
    def test_selected_responses_and_counts(self):
        for case, expected in (
            ("accepted", (4, 0, 0)), ("partial", (2, 2, 0)),
            ("malformed", (0, 0, 4)), ("unavailable", (0, 0, 4)),
        ):
            with self.subTest(case=case):
                capture = qualification.Capture(case)
                for chunk in (fixture()[:3], fixture()[3:]):
                    raw = payload(chunk)
                    response = capture.accept(raw)
                    status, body, _ = qualification.reply(case, len(chunk))
                    self.assertEqual(response, (status, body))
                result = qualification.reconcile(capture, metrics(*expected, 2))
                self.assertEqual((result["confirmed"], result["rejected"], result["unconfirmed"]), expected)
                self.assertTrue(result["awaited_parent_links_verified"])

    def test_batch_grouping_is_not_assumed(self):
        capture = qualification.Capture("partial")
        for item in fixture():
            capture.accept(payload([item]))
        result = qualification.reconcile(capture, metrics(0, 4, 0, 4))
        self.assertEqual(result["rejected"], 4)

    def test_metrics_mismatch_and_duplicate_request(self):
        capture = qualification.Capture("accepted")
        capture.accept(payload(fixture()))
        with self.assertRaises(ValueError):
            qualification.reconcile(capture, metrics(3, 1, 0, 1))
        with self.assertRaises(ValueError):
            capture.accept(payload(fixture()[:1]))
        capture.fail()
        with self.assertRaises(ValueError):
            qualification.reconcile(capture, metrics(4, 0, 0, 1))

    def test_metrics_strict_schema(self):
        raw = metrics(4, 0, 0, 1)
        for altered in (raw+b"unexpected 1\n", raw+raw,
                        raw.replace(b"counter", b"gauge", 1),
                        raw.replace(b"export_worker_active 1", b"export_worker_active -1"),
                        b"", raw.replace(b" 4\n", b" NaN\n")):
            with self.assertRaises(ValueError):
                qualification.metrics(altered)


class HttpTests(unittest.TestCase):
    def request(self, address, raw, path="/v1/traces", headers=None):
        conn = http.client.HTTPConnection(*address, timeout=2)
        try:
            conn.request("POST", path, raw, headers=headers or {"Content-Type": "application/json"})
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def test_actual_loopback_http_delivery(self):
        capture = qualification.Capture("partial")
        with qualification.serve(capture, port=0) as address:
            self.assertEqual(self.request(address, payload(fixture())),
                             (200, b'{"partialSuccess":{"rejectedSpans":"1"}}'))
        self.assertEqual(qualification.reconcile(capture, metrics(3, 1, 0, 1))["rejected"], 1)

    def test_protocol_refusal_and_wrong_route(self):
        for path, headers in (("/wrong", {"Content-Type": "application/json"}),
                              ("/v1/traces", {"Content-Type": "text/plain"}),
                              ("/v1/traces", {"Content-Type": "application/json", "Authorization": "fixture"})):
            capture = qualification.Capture("accepted")
            with qualification.serve(capture, port=0) as address:
                self.assertEqual(self.request(address, payload(fixture()), path, headers)[0], 400)
            with self.assertRaises(ValueError):
                capture.snapshot()

    def test_occupied_port_is_not_reused(self):
        first = qualification.Capture("accepted")
        with qualification.serve(first, port=0) as address:
            with self.assertRaises(OSError):
                with qualification.serve(qualification.Capture("accepted"), port=address[1]):
                    self.fail("unexpected second server")

    def test_cli_invalid_binary_fails_without_receipt(self):
        result = subprocess.run([sys.executable, str(Path(qualification.__file__)),
                                 "--binary", "/nonexistent-synthetic-caller"],
                                capture_output=True, text=True, timeout=3)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, "")
        self.assertIn("refused", result.stderr)


if __name__ == "__main__":
    unittest.main()
