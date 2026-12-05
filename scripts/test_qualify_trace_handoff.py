"""Closed synthetic trace handoff fixture regressions."""
import copy
import json
from pathlib import Path
import unittest
from unittest.mock import patch
import urllib.request

import qualify_trace_export as fixture
import qualify_trace_handoff as handoff

TRACE = "1"*32
ROOT = "2"*16
LOCAL = "3"*16
NESTED = "4"*16
CANCELLED = "5"*16


def parent(span=ROOT, trace=TRACE):
    return f"00-{trace}-{span}-01".encode()


def span(role, identifier, ancestor=None, completed=True):
    result = {"traceId": TRACE, "spanId": identifier,
              "name": "engine.command" if role == "producer" else "gateway.stream",
              "kind": 1, "startTimeUnixNano": "100", "endTimeUnixNano": "200",
              "attributes": [{"key": "apexes.completed", "value": {"boolValue": completed}}]}
    if ancestor is not None:
        result["parentSpanId"] = ancestor
    return result


def wire(role, spans):
    return json.dumps({"resourceSpans": [{
        "resource": {"attributes": [{"key": "service.name",
                                     "value": {"stringValue": handoff.SERVICES[role]}}]},
        "scopeSpans": [{"scope": {"name": "apexes.telemetry"}, "spans": spans}],
    }]}).encode()


def producer():
    return [span("producer", ROOT)]


def consumer():
    return [span("consumer", NESTED, LOCAL), span("consumer", LOCAL, ROOT),
            span("consumer", CANCELLED, ROOT, False)]


def output(capture, role):
    batches = capture.batches[role]
    confirmed, rejected, uncertain = (sum(item["counts"][i] for item in batches) for i in range(3))
    values = {
        "dropped_spans_total": 0, "failed_export_spans_total": rejected+uncertain,
        "queue_admitted_spans_total": confirmed+rejected+uncertain,
        "queue_full_spans_total": 0, "queue_closed_spans_total": 0, "queue_abandoned_spans_total": 0,
        "export_worker_active": 1, "export_queued_spans": 0, "export_inflight_spans": 0,
        "export_confirmed_spans_total": confirmed, "export_rejected_spans_total": rejected,
        "export_unconfirmed_spans_total": uncertain, "export_batches_total": len(batches),
    }
    lines = []
    for name, number in values.items():
        kind = "counter" if name.endswith("_total") else "gauge"
        lines.extend([f"# TYPE apexes_trace_{name} {kind}", f"apexes_trace_{name} {number}"])
    return parent(ROOT if role == "producer" else LOCAL)+b"\n"+("\n".join(lines)+"\n").encode()


def capture_case(case="accepted", children=None, split=False):
    capture = handoff.Capture(case)
    capture.accept(wire("producer", producer()))
    children = consumer() if children is None else children
    for batch in ([children[:1], children[1:]] if split else [children]):
        capture.accept(wire("consumer", batch))
    return capture


def reconcile(capture):
    return handoff.reconcile(capture, {role: output(capture, role) for role in handoff.SERVICES})


class HandoffTests(unittest.TestCase):
    def test_all_response_cases_and_split_batches(self):
        for case in fixture.CASES:
            for split in (False, True):
                with self.subTest(case=case, split=split):
                    capture = capture_case(case, split=split)
                    result = reconcile(capture)
                    self.assertEqual(result["handoff_sha256"], handoff.sha(parent()))
                    self.assertIs(result["explicit_cross_process_parent_verified"], True)
                    self.assertIs(result["nested_and_cancelled_children_verified"], True)
                    for role, count in handoff.EXPECTED.items():
                        row = result["processes"][role]
                        self.assertEqual(row["confirmed"]+row["rejected"]+row["unconfirmed"], count)
                        self.assertEqual(row["confirmed"], count if case == "accepted" else
                                         count-len(capture.batches[role]) if case == "partial" else 0)
                    text = json.dumps(result)
                    self.assertNotIn(TRACE, text)
                    self.assertNotIn(parent().decode(), text)

    def test_strict_parent_grammar(self):
        self.assertEqual(handoff.parse_parent(parent()), (TRACE, ROOT))
        for raw in (b"", parent()+b"\n", parent(trace="a"*32).upper(), parent(trace="0"*32),
                    parent(span="0"*16), parent().replace(b"-01", b"-00"),
                    parent().replace(b"00-", b"01-", 1)):
            with self.assertRaises(ValueError):
                handoff.parse_parent(raw)

    def test_cross_process_graph_refuses_wrong_parent_trace_or_completion(self):
        for index, key, value in [(0, "parentSpanId", ROOT), (1, "parentSpanId", NESTED),
                                  (2, "parentSpanId", LOCAL), (1, "traceId", "a"*32),
                                  (0, "spanId", ROOT), (2, "spanId", LOCAL),
                                  (0, "attributes", [{"key":"apexes.completed","value":{"boolValue":False}}]),
                                  (2, "attributes", [{"key":"apexes.completed","value":{"boolValue":True}}])]:
            rows = consumer()
            rows[index][key] = value
            with self.subTest(index=index, key=key, value=value), self.assertRaises(ValueError):
                reconcile(capture_case(children=rows))

    def test_selected_process_output_must_match_exported_id(self):
        capture = capture_case()
        outputs = {role: output(capture, role) for role in handoff.SERVICES}
        for role, wrong in [("producer", parent(NESTED)), ("consumer", parent(CANCELLED))]:
            altered = dict(outputs)
            altered[role] = wrong+b"\n"+outputs[role].split(b"\n", 1)[1]
            with self.assertRaises(ValueError):
                handoff.reconcile(capture, altered)

    def test_schema_is_closed_at_every_level(self):
        original = json.loads(wire("consumer", consumer()))
        for mutate in (
            lambda x: x.update(extra=True),
            lambda x: x["resourceSpans"][0]["resource"]["attributes"][0]["value"].update(stringValue="other"),
            lambda x: x["resourceSpans"][0]["scopeSpans"][0]["scope"].update(name="other"),
            lambda x: x["resourceSpans"][0]["scopeSpans"][0]["spans"][0].update(secret="private"),
            lambda x: x["resourceSpans"][0]["scopeSpans"][0]["spans"][0].update(kind=True),
            lambda x: x["resourceSpans"][0]["scopeSpans"][0]["spans"][0].update(endTimeUnixNano="99"),
        ):
            altered = copy.deepcopy(original)
            mutate(altered)
            with self.assertRaises(ValueError):
                handoff.parse_spans(json.dumps(altered).encode())

    def test_incomplete_duplicate_and_additional_requests_refused(self):
        capture = capture_case(children=consumer()[:2])
        with self.assertRaises(ValueError):
            reconcile(capture)
        capture = capture_case()
        with self.assertRaises(ValueError):
            capture.accept(wire("producer", producer()))
        capture.fail()
        with self.assertRaises(ValueError):
            reconcile(capture)

    def test_metrics_are_reconciled_per_process_not_only_in_aggregate(self):
        capture = capture_case()
        outputs = {role: output(capture, role) for role in handoff.SERVICES}
        altered = dict(outputs)
        altered["producer"] = outputs["producer"].replace(b"confirmed_spans_total 1", b"confirmed_spans_total 3")
        altered["consumer"] = outputs["consumer"].replace(b"confirmed_spans_total 3", b"confirmed_spans_total 1")
        with self.assertRaises(ValueError):
            handoff.reconcile(capture, altered)

    def test_loopback_http_handler_accepts_both_actual_resource_shapes(self):
        capture = handoff.Capture("accepted")
        with fixture.serve(capture, port=0) as (host, port):
            for role, rows in [("producer", producer()), ("consumer", consumer())]:
                request = urllib.request.Request(f"http://{host}:{port}/v1/traces",
                    data=wire(role, rows), headers={"Content-Type":"application/json"})
                with urllib.request.urlopen(request, timeout=2) as response:
                    self.assertEqual(response.status, 200)
                    self.assertEqual(response.read(), b"{}")
        self.assertTrue(reconcile(capture)["explicit_cross_process_parent_verified"])

    def test_orchestrator_passes_exact_parent_and_separate_outputs(self):
        capture = capture_case()
        calls = []
        def fake(binary, role, root, selected=None):
            calls.append((role, selected))
            self.assertTrue(root.is_dir())
            return output(capture, role)
        from contextlib import nullcontext
        with patch.object(handoff, "Capture", return_value=capture), \
                patch.object(fixture, "serve", return_value=nullcontext()), \
                patch.object(handoff, "run_process", side_effect=fake):
            result = handoff.run_case(Path("/fixture"), "accepted")
        self.assertEqual(calls, [("producer", None), ("consumer", parent())])
        self.assertTrue(result["explicit_cross_process_parent_verified"])

    def test_output_framing_bounds_and_missing_metrics(self):
        capture = capture_case()
        raw = output(capture, "producer")
        for bad in (raw.split(b"\n",1)[0], b"\n"+raw, raw+b"x",
                    b"x"*(handoff.MAX_OUTPUT+1), raw.replace(b"export_worker_active 1", b"export_worker_active 2")):
            with self.assertRaises(ValueError):
                handoff.reconcile(capture, {"producer": bad, "consumer": output(capture, "consumer")})


if __name__ == "__main__":
    unittest.main()
