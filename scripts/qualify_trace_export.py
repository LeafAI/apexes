#!/usr/bin/env python3
"""Qualify synthetic awaited trace export against a strict loopback fixture."""
import argparse
from contextlib import contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import re
import resource
import subprocess
import sys
import tempfile
import threading

HOST = "127.0.0.1"
PORT = 4318
MAX_BODY = 64 * 1024
MAX_OUTPUT = 16 * 1024
MAX_BATCHES = 4
CASES = ("accepted", "partial", "malformed", "unavailable")
OPERATIONS = {
    "ems.dispatch": (None, True),
    "oms.submit": ("ems.dispatch", True),
    "exchange.submit": ("oms.submit", True),
    "engine.command": (None, False),
}
METRICS = {
    "dropped_spans_total", "failed_export_spans_total", "export_worker_active",
    "export_queued_spans", "export_inflight_spans", "export_confirmed_spans_total",
    "export_rejected_spans_total", "export_unconfirmed_spans_total", "export_batches_total",
    "queue_admitted_spans_total", "queue_full_spans_total",
    "queue_closed_spans_total", "queue_abandoned_spans_total",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON field")
        result[key] = value
    return result


def invalid_constant(_):
    raise ValueError("nonfinite JSON constant")


def parse(raw):
    require(type(raw) is bytes and 0 < len(raw) <= MAX_BODY, "invalid payload length")
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique, parse_constant=invalid_constant)


def exact(value, fields):
    require(type(value) is dict and set(value) == set(fields), "unexpected object fields")
    return value


def singleton(value):
    require(type(value) is list and len(value) == 1, "expected one resource or scope")
    return value[0]


def identifier(value, width):
    require(type(value) is str and re.fullmatch(r"[0-9a-f]{" + str(width) + "}", value)
            and any(c != "0" for c in value), "invalid trace identifier")
    return value


def integer_text(value):
    require(type(value) is str and re.fullmatch(r"(?:0|[1-9][0-9]{0,19})", value),
            "invalid timestamp")
    number = int(value)
    require(0 < number <= 2**64-1, "timestamp outside bounds")
    return number


def spans(raw):
    envelope = exact(parse(raw), {"resourceSpans"})
    group = exact(singleton(envelope["resourceSpans"]), {"resource", "scopeSpans"})
    require(group["resource"] == {"attributes": [{"key": "service.name",
                "value": {"stringValue": "apexes-engine"}}]}, "unexpected resource")
    scope = exact(singleton(group["scopeSpans"]), {"scope", "spans"})
    require(scope["scope"] == {"name": "apexes.telemetry"}, "unexpected instrumentation scope")
    values = scope["spans"]
    require(type(values) is list and 1 <= len(values) <= 4, "unexpected selected batch size")
    result = []
    for span in values:
        require(type(span) is dict and span.get("name") in OPERATIONS, "unexpected operation")
        name = span["name"]
        parent, completed = OPERATIONS[name]
        fields = {"traceId", "spanId", "name", "kind", "startTimeUnixNano",
                  "endTimeUnixNano", "attributes"}
        exact(span, fields | ({"parentSpanId"} if parent else set()))
        require(type(span["kind"]) is int and span["kind"] == 1, "unexpected span kind")
        trace = identifier(span["traceId"], 32)
        span_id = identifier(span["spanId"], 16)
        parent_id = identifier(span["parentSpanId"], 16) if parent else None
        start, end = integer_text(span["startTimeUnixNano"]), integer_text(span["endTimeUnixNano"])
        require(start <= end, "reversed span interval")
        attribute = exact(singleton(span["attributes"]), {"key", "value"})
        require(attribute["key"] == "apexes.completed" and
                exact(attribute["value"], {"boolValue"})["boolValue"] is completed,
                "incorrect completion flag")
        result.append({"name": name, "trace": trace, "span": span_id, "parent": parent_id,
                       "start": start, "end": end, "completed": completed})
    return result


def verify_graph(records):
    require(len(records) == len(OPERATIONS), "incomplete selected trace")
    by_name = {item["name"]: item for item in records}
    require(set(by_name) == set(OPERATIONS) and len({item["span"] for item in records}) == 4,
            "duplicate span identity or operation")
    for name, (parent, completed) in OPERATIONS.items():
        item = by_name[name]
        require(item["completed"] is completed, "unexpected completion")
        if parent:
            ancestor = by_name[parent]
            require(item["trace"] == ancestor["trace"] and item["parent"] == ancestor["span"],
                    "broken awaited parent link")
            # Wall clock can step; the fixture is deliberately short, but
            # parent/child interval nesting is not asserted across clocks.
        else:
            require(item["parent"] is None, "unexpected root parent")
    require(by_name["engine.command"]["trace"] != by_name["ems.dispatch"]["trace"],
            "independent root reused trace identity")


def reply(case, count):
    require(case in CASES and 1 <= count <= 4, "invalid response selection")
    if case == "accepted":
        return 200, b"{}", (count, 0, 0)
    if case == "partial":
        return 200, b'{"partialSuccess":{"rejectedSpans":"1"}}', (count-1, 1, 0)
    if case == "malformed":
        return 200, b'{"partialSuccess":null}', (0, 0, count)
    return 503, b"{}", (0, 0, count)


class Capture:
    def __init__(self, case):
        require(case in CASES, "invalid collector case")
        self.case = case
        self.batches = []
        self.records = []
        self.failed = False
        self.lock = threading.Lock()

    def accept(self, raw):
        records = spans(raw)
        status, body, counts = reply(self.case, len(records))
        with self.lock:
            require(len(self.batches) < MAX_BATCHES and len(self.records)+len(records) <= 4,
                    "unexpected extra collector request")
            self.records.extend(records)
            self.batches.append({"body_sha256": hashlib.sha256(raw).hexdigest(),
                                 "span_count": len(records), "response_status": status,
                                 "counts": counts})
        return status, body

    def fail(self):
        with self.lock:
            self.failed = True

    def snapshot(self):
        with self.lock:
            require(not self.failed, "collector fixture refused request")
            return list(self.records), list(self.batches)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def setup(self):
        super().setup()
        self.connection.settimeout(2)

    def do_POST(self):
        try:
            require(self.path == "/v1/traces", "unexpected collector route")
            require(self.headers.get("Content-Type") == "application/json", "unexpected media type")
            require(self.headers.get("Transfer-Encoding") is None, "unexpected transfer encoding")
            lengths = self.headers.get_all("Content-Length") or []
            require(len(lengths) == 1 and re.fullmatch(r"[0-9]{1,6}", lengths[0]),
                    "invalid content length")
            size = int(lengths[0])
            require(0 < size <= MAX_BODY, "payload exceeds bound")
            require(self.headers.get("Authorization") is None, "unexpected authorization")
            raw = self.rfile.read(size)
            require(len(raw) == size, "truncated collector request")
            status, response = self.server.capture.accept(raw)
        except (ValueError, OSError, KeyError, TypeError, RecursionError):
            self.server.capture.fail()
            status, response = 400, b"{}"
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(response)

    def do_GET(self):
        self.server.capture.fail()
        self.send_error(405)


class Server(HTTPServer):
    allow_reuse_address = True


@contextmanager
def serve(capture, port=PORT):
    # Refuse an occupied port; never contact an existing service.
    with Server((HOST, port), Handler) as server:
        server.capture = capture
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield server.server_address
        finally:
            server.shutdown()
            thread.join(timeout=3)
            require(not thread.is_alive(), "collector fixture did not stop")


def metrics(raw):
    require(type(raw) is bytes and 0 < len(raw) <= MAX_OUTPUT, "invalid metrics size")
    result = {}
    types = {}
    for line in raw.decode("ascii").splitlines():
        match = re.fullmatch(r"# TYPE apexes_trace_([a-z_]+) (counter|gauge)", line)
        if match:
            name, kind = match.groups()
            require(name in METRICS and name not in types, "unexpected metric declaration")
            require(kind == ("counter" if name.endswith("_total") else "gauge"),
                    "incorrect metric type")
            types[name] = kind
            continue
        match = re.fullmatch(r"apexes_trace_([a-z_]+) (0|[1-9][0-9]{0,9})", line)
        require(match is not None, "unexpected metric sample")
        name, number = match.groups()
        require(name in METRICS and name not in result, "duplicate or unknown metric")
        result[name] = int(number)
    require(set(result) == set(types) == METRICS, "incomplete metrics")
    return result


def reconcile(capture, raw_metrics):
    records, batches = capture.snapshot()
    verify_graph(records)
    require(1 <= len(batches) <= MAX_BATCHES, "unexpected batch count")
    confirmed, rejected, unconfirmed = (sum(item["counts"][index] for item in batches)
                                        for index in range(3))
    observed = metrics(raw_metrics)
    expected = {
        "dropped_spans_total": 0, "failed_export_spans_total": rejected+unconfirmed,
        "queue_admitted_spans_total": confirmed+rejected+unconfirmed,
        "queue_full_spans_total": 0, "queue_closed_spans_total": 0, "queue_abandoned_spans_total": 0,
        "export_worker_active": 1, "export_queued_spans": 0, "export_inflight_spans": 0,
        "export_confirmed_spans_total": confirmed, "export_rejected_spans_total": rejected,
        "export_unconfirmed_spans_total": unconfirmed, "export_batches_total": len(batches),
    }
    require(observed == expected and confirmed+rejected+unconfirmed == 4,
            "delivery metrics disagree with observed fixture responses")
    return {"case": capture.case, "batches": batches, "confirmed": confirmed,
            "rejected": rejected, "unconfirmed": unconfirmed,
            "awaited_parent_links_verified": True, "cancelled_root_verified": True,
            "metrics_sha256": hashlib.sha256(raw_metrics).hexdigest()}


def limit_output():
    resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_OUTPUT, MAX_OUTPUT))


def run_case(binary, case):
    capture = Capture(case)
    with tempfile.TemporaryDirectory(prefix="apexes-trace-export-") as directory:
        root = Path(directory)
        output = root / "metrics.txt"
        with serve(capture):
            with output.open("xb") as stream:
                result = subprocess.run([str(binary)], stdin=subprocess.DEVNULL,
                                        stdout=stream, stderr=subprocess.DEVNULL,
                                        cwd=root, timeout=18, check=False,
                                        preexec_fn=limit_output,
                                        env={"PATH": os.defpath, "HOME": str(root),
                                             "LC_ALL": "C", "APEXES_OTLP_LOCAL": "1"})
            require(result.returncode == 0, "synthetic exporter caller failed")
        return reconcile(capture, output.read_bytes())


def qualify(binary):
    binary = Path(binary).resolve(strict=True)
    require(binary.is_file() and os.access(binary, os.X_OK), "invalid synthetic caller")
    return {"schema_version": 1, "kind": "synthetic_otlp_http_export",
            "cases": [run_case(binary, case) for case in CASES],
            "synthetic_caller": True, "production_collector_qualified": False,
            "durable_retention_verified": False, "cross_process_causality_verified": False,
            "deployment_authorized": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()
    try:
        result = qualify(args.binary)
    except (ValueError, OSError, TypeError, KeyError, RecursionError, subprocess.SubprocessError):
        print("Synthetic OTLP export qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
