#!/usr/bin/env python3
"""Qualify actual Alertmanager routing with synthetic loopback-only alerts."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import json
import os
from pathlib import Path
import socket
import ipaddress
import subprocess
import sys
import tempfile
import threading
import time
from urllib.request import Request, build_opener, ProxyHandler

from qualify_monitoring_delivery import NoRedirect, require, timestamp
from production_release_gate import unique_pairs

VERSION = "0.35.1"
MAX_BODY = 256 * 1024
MAX_BATCHES = 128
DEADLINE = 45
PAGE = "ApexesKillSwitchEngaged"
WARN = "ApexesReconcileFoundMissedState"
STALE = "ApexesMarketDataStale"


def validate_address(address):
    host, sep, port = address.rpartition(":")
    require(sep == ":" and host == "127.0.0.1" and
            ipaddress.ip_address(host).is_loopback and port.isascii() and
            port.isdigit() and 0 < int(port) <= 65535, "non-loopback endpoint")
    return address


def configuration(address):
    """Synthetic policy only; not a proposed production paging policy."""
    validate_address(address)
    return {
        "route": {
            "receiver": "default",
            "group_by": ["job", "instance"],
            "group_wait": "1s",
            "group_interval": "1s",
            "repeat_interval": "1h",
            "routes": [
                {"receiver": "page", "matchers": ['severity="page"']},
                {"receiver": "warn", "matchers": ['severity="warn"']},
            ],
        },
        "receivers": [
            {"name": name, "webhook_configs": [{
                "url": f"http://{address}/{name}", "send_resolved": True
            }]} for name in ("default", "page", "warn")
        ],
        "inhibit_rules": [{
            "source_matchers": ['alertname="' + PAGE + '"', 'severity="page"'],
            "target_matchers": ['severity="warn"'],
            "equal": ["job", "instance"],
        }],
    }


def alert(name, severity, instance, start, end):
    return {
        "labels": {"alertname": name, "severity": severity,
                   "job": "apexes-engine", "instance": instance},
        "annotations": {"summary": "synthetic qualification"},
        "startsAt": start.isoformat(), "endsAt": end.isoformat(),
    }


class Capture:
    def __init__(self, instances=("engine-a", "engine-b"), *, expected=None):
        self.lock = threading.Lock()
        self.batches = []
        self.error = False
        self.instances = frozenset(instances)
        self.expected = dict(expected if expected is not None else
                             {PAGE: "page", STALE: "page", WARN: "warn"})

    def decode_batch(self, receiver, payload):
        require(receiver in ("page", "warn", "default"), "unexpected webhook route")
        require(type(payload) is dict and payload.get("receiver") == receiver,
                "incorrect receiver")
        require(payload.get("version") == "4", "unexpected webhook version")
        require(payload.get("status") in ("firing", "resolved"), "unexpected group status")
        require(payload.get("truncatedAlerts") == 0, "truncated webhook")
        group = payload.get("groupLabels")
        require(type(group) is dict and set(group) == {"job", "instance"},
                "unexpected grouping")
        require(group["job"] == "apexes-engine", "incorrect group job")
        require(group["instance"] in self.instances, "unexpected instance")
        alerts = payload.get("alerts")
        require(type(alerts) is list and 0 < len(alerts) <= 16, "invalid webhook batch")
        observed = []
        for item in alerts:
            labels = item["labels"]
            require(type(labels) is dict and set(labels) ==
                    {"alertname", "severity", "job", "instance"}, "unexpected labels")
            require(all(labels[k] == group[k] for k in group), "group mismatch")
            require(labels["alertname"] in self.expected and
                    self.expected[labels["alertname"]] == labels["severity"] == receiver,
                    "incorrect alert route")
            require(item["status"] in ("firing", "resolved"), "invalid alert status")
            start, end = timestamp(item["startsAt"]), timestamp(item["endsAt"])
            # Alertmanager uses Go's zero time for an ongoing firing alert.
            if item["status"] == "firing":
                require(end == datetime.min.replace(tzinfo=timezone.utc) or start <= end,
                        "reversed firing lifecycle")
            else:
                require(start <= end, "reversed resolved lifecycle")
            observed.append((labels["alertname"], item["status"], start, end))
        require(len({item[0] for item in observed}) == len(observed), "duplicate alert")
        require(payload["status"] == ("firing" if any(item[1] == "firing"
                for item in observed) else "resolved"), "group status mismatch")
        return receiver, group["instance"], tuple(observed)

    def observe(self, receiver, payload):
        batch = self.decode_batch(receiver, payload)
        with self.lock:
            require(len(self.batches) < MAX_BATCHES, "webhook capacity exceeded")
            self.batches.append(batch)
        return 200

    def fail(self):
        with self.lock:
            self.error = True

    def snapshot(self):
        with self.lock:
            require(not self.error, "webhook protocol refused")
            return list(self.batches)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def setup(self):
        super().setup()
        self.connection.settimeout(3)

    def do_POST(self):
        try:
            lengths = self.headers.get_all("Content-Length", [])
            require(len(lengths) == 1 and lengths[0].isascii() and lengths[0].isdigit(),
                    "invalid request length")
            length = int(lengths[0])
            require(0 < length <= MAX_BODY and not self.headers.get("Transfer-Encoding"),
                    "invalid body size")
            require(self.headers.get_content_type() == "application/json", "invalid media type")
            body = self.rfile.read(length)
            require(len(body) == length, "incomplete body")
            status = self.server.capture.observe(self.path.removeprefix("/"),
                json.loads(body.decode("utf-8"), object_pairs_hook=unique_pairs))
            require(status in (200, 503), "invalid fixture response")
        except (ValueError, OSError, KeyError, TypeError, RecursionError, OverflowError):
            self.server.capture.fail()
            self.send_response(400)
        else:
            self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()


@contextmanager
def webhook(capture):
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.capture = capture
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            worker.join(timeout=5)


@contextmanager
def process(binary, root, config):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{sock.getsockname()[1]}"
    args = [str(binary), "--config.file=" + str(config),
            "--storage.path=" + str(root / "data"), "--web.listen-address=" + address,
            "--cluster.listen-address=", "--web.external-url=http://" + address, "--log.level=warn"]
    env = {"PATH": os.defpath, "LC_ALL": "C", "TZ": "UTC", "HOME": str(root)}
    with (root / "alertmanager.log").open("wb") as log:
        child = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT, env=env)
        try:
            yield child, address
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=5)


def request(address, path, payload=None):
    validate_address(address)
    require(path in ("/-/ready", "/api/v2/alerts"), "unexpected API path")
    opener = build_opener(ProxyHandler({}), NoRedirect())
    body = None if payload is None else json.dumps(payload).encode()
    req = Request("http://" + address + path, data=body,
                  headers={"Content-Type": "application/json"})
    with opener.open(req, timeout=2) as response:
        data = response.read(MAX_BODY + 1)
        require(len(data) <= MAX_BODY, "response too large")
        return data


def matching(batches, receiver, instance, name, status):
    return next((item for route, target, group in batches
                 if route == receiver and target == instance
                 for item in group if item[:2] == (name, status)), None)


def grouped(batches, instance):
    return any(route == "page" and target == instance and
               {(item[0], item[1]) for item in group} ==
               {(PAGE, "firing"), (STALE, "firing")}
               for route, target, group in batches)


def qualify(binary):
    from qualify_monitoring_delivery import wait_for
    binary = Path(binary).resolve(strict=True)
    version = subprocess.run([str(binary), "--version"], capture_output=True,
                             text=True, check=True, timeout=5,
                             env={"PATH": os.defpath, "LC_ALL": "C"})
    require((version.stdout + version.stderr).startswith(
        "alertmanager, version " + VERSION + " "), "unexpected Alertmanager version")
    capture = Capture()
    with tempfile.TemporaryDirectory(prefix="apexes-alertmanager-") as directory, webhook(capture) as sink:
        root = Path(directory)
        config = root / "alertmanager.yml"
        config_bytes = json.dumps(configuration(sink), sort_keys=True).encode()
        config.write_bytes(config_bytes)
        with process(binary, root, config) as (child, address):
            deadline = time.monotonic() + DEADLINE
            def wait(label, predicate):
                return wait_for(child, deadline, label, predicate)
            wait("Alertmanager ready", lambda: request(address, "/-/ready"))
            start = datetime.now(timezone.utc) - timedelta(seconds=1)
            end = start + timedelta(minutes=5)
            alerts = [alert(PAGE, "page", "engine-a", start, end),
                      alert(STALE, "page", "engine-a", start, end),
                      alert(WARN, "warn", "engine-a", start, end),
                      alert(WARN, "warn", "engine-b", start, end)]
            # Establish the inhibiting source before admitting target alerts.
            request(address, "/api/v2/alerts", alerts[:2])
            wait("grouped page", lambda: grouped(capture.snapshot(), "engine-a"))
            request(address, "/api/v2/alerts", alerts[2:])
            wait("independent warning", lambda: matching(
                capture.snapshot(), "warn", "engine-b", WARN, "firing"))
            def inhibited():
                active = json.loads(request(address, "/api/v2/alerts"), object_pairs_hook=unique_pairs)
                require(type(active) is list and len(active) <= 16, "unexpected active alerts")
                return any(item["labels"]["alertname"] == WARN and
                           item["labels"]["instance"] == "engine-a" and
                           item["status"]["state"] == "suppressed" and
                           bool(item["status"]["inhibitedBy"]) for item in active)
            wait("same-instance inhibition", inhibited)
            require(not matching(capture.snapshot(), "warn", "engine-a", WARN, "firing"),
                    "inhibited warning escaped")
            resolved_at = datetime.now(timezone.utc)
            request(address, "/api/v2/alerts", [
                alert(PAGE, "page", "engine-a", start, resolved_at),
                alert(STALE, "page", "engine-a", start, resolved_at)])
            for name in (PAGE, STALE):
                result = wait("page resolved", lambda: matching(
                    capture.snapshot(), "page", "engine-a", name, "resolved"))
                require(result[2] == start and result[3] >= resolved_at,
                        "invalid page resolution boundary")
            released = wait("warning released", lambda: matching(
                capture.snapshot(), "warn", "engine-a", WARN, "firing"))
            require(released[2] == start, "released warning changed start")
            warning_end = datetime.now(timezone.utc)
            request(address, "/api/v2/alerts", [
                alert(WARN, "warn", target, start, warning_end)
                for target in ("engine-a", "engine-b")])
            for target in ("engine-a", "engine-b"):
                result = wait("warning resolved", lambda: matching(
                    capture.snapshot(), "warn", target, WARN, "resolved"))
                require(result[2] == start and result[3] >= warning_end,
                        "invalid warning resolution boundary")
            require(child.poll() is None, "Alertmanager exited unexpectedly")
            return {"schema_version": 1, "kind": "synthetic_alertmanager_routing",
                    "alertmanager_version": VERSION,
                    "configuration_sha256": hashlib.sha256(config_bytes).hexdigest(),
                    "grouped_page": True,
                    "instance_inhibition": True, "independent_warning": True,
                    "warning_released": True, "resolved_delivery": True,
                    "webhook_count": len(capture.snapshot()),
                    "external_pager_qualified": False, "deployment_authorized": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--alertmanager", type=Path, required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(qualify(args.alertmanager), indent=2, sort_keys=True))
    except (ValueError, RuntimeError, OSError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print("Alertmanager qualification refused: " + type(error).__name__, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
