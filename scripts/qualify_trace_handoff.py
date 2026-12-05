#!/usr/bin/env python3
"""Qualify explicit synthetic W3C handoff between two actual exporter processes."""
import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import json

import qualify_trace_export as fixture

require = fixture.require
SERVICES = {"producer": "apexes-engine", "consumer": "apexes-market-data-gateway"}
EXPECTED = {"producer": 1, "consumer": 3}
MAX_OUTPUT = fixture.MAX_OUTPUT
MAX_BATCHES = 4


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def parse_parent(raw):
    require(type(raw) is bytes and len(raw) == 55, "invalid handoff length")
    fields = raw.decode("ascii").split("-")
    require(len(fields) == 4 and fields[0] == "00" and fields[3] == "01",
            "invalid sampled handoff")
    return fixture.identifier(fields[1], 32), fixture.identifier(fields[2], 16)


def parse_spans(raw):
    envelope = fixture.exact(fixture.parse(raw), {"resourceSpans"})
    group = fixture.exact(fixture.singleton(envelope["resourceSpans"]), {"resource", "scopeSpans"})
    attr = fixture.exact(fixture.singleton(fixture.exact(group["resource"], {"attributes"})["attributes"]),
                         {"key", "value"})
    require(attr["key"] == "service.name", "unexpected resource key")
    service = fixture.exact(attr["value"], {"stringValue"})["stringValue"]
    role = next((role for role, expected in SERVICES.items() if service == expected), None)
    require(role is not None, "unexpected resource")
    scope = fixture.exact(fixture.singleton(group["scopeSpans"]), {"scope", "spans"})
    require(scope["scope"] == {"name": "apexes.telemetry"}, "unexpected scope")
    values = scope["spans"]
    require(type(values) is list and 1 <= len(values) <= EXPECTED[role], "unexpected batch size")
    records = []
    for span in values:
        fields = {"traceId", "spanId", "name", "kind", "startTimeUnixNano",
                  "endTimeUnixNano", "attributes"}
        fixture.exact(span, fields | ({"parentSpanId"} if role == "consumer" else set()))
        require(span["name"] == ("engine.command" if role == "producer" else "gateway.stream")
                and type(span["kind"]) is int and span["kind"] == 1, "unexpected operation")
        trace = fixture.identifier(span["traceId"], 32)
        span_id = fixture.identifier(span["spanId"], 16)
        parent = fixture.identifier(span["parentSpanId"], 16) if role == "consumer" else None
        start = fixture.integer_text(span["startTimeUnixNano"])
        end = fixture.integer_text(span["endTimeUnixNano"])
        require(start <= end, "reversed span interval")
        attribute = fixture.exact(fixture.singleton(span["attributes"]), {"key", "value"})
        completed = fixture.exact(attribute["value"], {"boolValue"})["boolValue"]
        require(attribute["key"] == "apexes.completed" and type(completed) is bool,
                "unexpected completion attribute")
        records.append({"trace": trace, "span": span_id, "parent": parent, "completed": completed})
    return role, records


class Capture:
    def __init__(self, case):
        require(case in fixture.CASES, "invalid collector response")
        self.case = case
        self.records = {role: [] for role in SERVICES}
        self.batches = {role: [] for role in SERVICES}
        self.failed = False
        self.lock = threading.Lock()

    def accept(self, raw):
        role, records = parse_spans(raw)
        status, response, counts = fixture.reply(self.case, len(records))
        with self.lock:
            require(sum(map(len, self.batches.values())) < MAX_BATCHES
                    and len(self.records[role]) + len(records) <= EXPECTED[role],
                    "unexpected additional collector request")
            self.records[role].extend(records)
            self.batches[role].append({"body_sha256": sha(raw), "span_count": len(records),
                                       "response_status": status, "counts": list(counts)})
        return status, response

    def fail(self):
        with self.lock:
            self.failed = True

    def snapshot(self):
        with self.lock:
            require(not self.failed, "collector refused request")
            return ({role: list(rows) for role, rows in self.records.items()},
                    {role: list(rows) for role, rows in self.batches.items()})


def parse_output(raw):
    require(type(raw) is bytes and 0 < len(raw) <= MAX_OUTPUT, "invalid process output size")
    parent, separator, metrics = raw.partition(b"\n")
    require(separator == b"\n", "missing handoff delimiter")
    parse_parent(parent)
    fixture.metrics(metrics)
    return parent, metrics


def verify_graph(records, producer_handoff, consumer_handoff):
    require(set(records) == set(SERVICES), "unexpected roles")
    root = fixture.singleton(records["producer"])
    children = records["consumer"]
    require(len(children) == 3 and root["completed"] is True and root["parent"] is None,
            "unexpected root or child count")
    require((root["trace"], root["span"]) == parse_parent(producer_handoff),
            "producer handoff does not identify exported root")
    trace, local_id = parse_parent(consumer_handoff)
    require(trace == root["trace"], "consumer handoff has wrong trace")
    all_records = [root, *children]
    require(all(row["trace"] == trace for row in all_records)
            and len({row["span"] for row in all_records}) == 4,
            "different trace or repeated span identity")
    local = fixture.singleton([row for row in children if row["span"] == local_id])
    require(local["completed"] is True and local["parent"] == root["span"],
            "incorrect explicit parent")
    nested = fixture.singleton([row for row in children if row["parent"] == local_id])
    require(nested["completed"] is True, "nested span did not complete")
    cancelled = fixture.singleton([row for row in children if row["completed"] is False])
    require(cancelled["parent"] == root["span"] and cancelled["span"] != local_id,
            "cancelled span has wrong parent")


def reconcile(capture, outputs):
    require(set(outputs) == set(SERVICES), "missing process output")
    parsed = {role: parse_output(raw) for role, raw in outputs.items()}
    records, batches = capture.snapshot()
    verify_graph(records, parsed["producer"][0], parsed["consumer"][0])
    result = {}
    for role in SERVICES:
        confirmed, rejected, unconfirmed = (
            sum(batch["counts"][i] for batch in batches[role]) for i in range(3))
        raw_metrics = parsed[role][1]
        expected = {
            "dropped_spans_total": 0, "failed_export_spans_total": rejected+unconfirmed,
            "queue_admitted_spans_total": confirmed+rejected+unconfirmed,
            "queue_full_spans_total": 0, "queue_closed_spans_total": 0, "queue_abandoned_spans_total": 0,
            "export_worker_active": 1, "export_queued_spans": 0, "export_inflight_spans": 0,
            "export_confirmed_spans_total": confirmed, "export_rejected_spans_total": rejected,
            "export_unconfirmed_spans_total": unconfirmed, "export_batches_total": len(batches[role]),
        }
        require(fixture.metrics(raw_metrics) == expected
                and confirmed+rejected+unconfirmed == EXPECTED[role],
                "process delivery counters disagree with collector")
        result[role] = {"service": SERVICES[role], "batches": batches[role],
                        "confirmed": confirmed, "rejected": rejected, "unconfirmed": unconfirmed,
                        "metrics_sha256": sha(raw_metrics)}
    return {"case": capture.case, "processes": result,
            "handoff_sha256": sha(parsed["producer"][0]),
            "explicit_cross_process_parent_verified": True,
            "nested_and_cancelled_children_verified": True}


def run_process(binary, role, root, parent=None):
    output = root / (role + ".txt")
    with output.open("xb") as stream:
        result = subprocess.run([str(binary), role],
                                input=parent, stdin=subprocess.DEVNULL if parent is None else None,
                                stdout=stream, stderr=subprocess.DEVNULL, cwd=root, timeout=18,
                                check=False, preexec_fn=fixture.limit_output,
                                env={"PATH": os.defpath, "HOME": str(root),
                                     "LC_ALL": "C", "APEXES_OTLP_LOCAL": "1"})
    require(result.returncode == 0, "synthetic process failed")
    raw = output.read_bytes()
    parse_output(raw)
    return raw


def run_case(binary, case):
    capture = Capture(case)
    with tempfile.TemporaryDirectory(prefix="apexes-trace-handoff-") as directory:
        root = Path(directory)
        with fixture.serve(capture):
            producer = run_process(binary, "producer", root)
            consumer = run_process(binary, "consumer", root, parse_output(producer)[0])
        return reconcile(capture, {"producer": producer, "consumer": consumer})


def qualify(binary):
    binary = Path(binary).resolve(strict=True)
    require(binary.is_file() and os.access(binary, os.X_OK), "expected trusted local executable")
    return {"schema_version": 1, "kind": "synthetic_cross_process_trace_handoff",
            "cases": [run_case(binary, case) for case in fixture.CASES],
            "synthetic_only": True, "real_loopback_http": True,
            "production_transport_qualified": False,
            "remote_context_authentication_verified": False,
            "durable_delivery_verified": False, "deployment_authorized": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = qualify(args.binary)
    except (ValueError, OSError, KeyError, TypeError, RecursionError, subprocess.SubprocessError):
        print("Synthetic trace handoff qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
