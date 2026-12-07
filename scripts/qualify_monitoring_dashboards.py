#!/usr/bin/env python3
"""Run every provisioned monitoring-wall PromQL panel against pinned Prometheus.

The fixture is synthetic and loopback-only. It validates that dashboard queries
execute against the repository's actual recording rules, preserve per-instance
isolation, and degrade to unknown when a scrape or health sample is absent.
It does not contact an Apexes engine, gateway, account or external service.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import http.client
import math
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
import re
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
import time
from urllib.parse import urlencode, urlsplit

ROOT = Path(__file__).resolve().parents[1]
WALL = ROOT / "deploy/monitoring/wall"
RULES = WALL / "rules.yml"
TOKEN = "monitoring-wall-qualification-token"
VERSION = "3.16.0"
DEADLINE = 35
REQUEST_TIMEOUT_SECONDS = 5
DASHBOARDS = ("execution", "gateway", "risk", "snapshot-work")
BUCKETS = ("0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "+Inf")
LOAD_SECONDS = 5
LOAD_WORKERS = 8
LOAD_MIN_QUERIES = 20
LOAD_MAX_P95_MS = 1500
LOAD_MAX_REQUEST_MS = 2000
SCRAPE_LOAD_REQUESTS_PER_TARGET = 32
SCRAPE_LOAD_WORKERS = 16
SCRAPE_LOAD_MAX_P95_MS = 1500
SCRAPE_LOAD_MAX_REQUEST_MS = 2000
MAX_METRICS_BYTES = 2 * 1024 * 1024
MAX_QUERY_BYTES = 4 * 1024 * 1024
# Python versions have different TCPServer defaults (including a backlog
# of five). Keep enough queue capacity for all configured load workers,
# simultaneous Prometheus scrapes and the fixture's other local probes.
FIXTURE_LISTEN_BACKLOG = max(ThreadingHTTPServer.request_queue_size, SCRAPE_LOAD_WORKERS * 4)
MAX_FIXTURE_TARGETS = 16
LOAD_QUERIES = (
    "apexes_wall:engine_feed_state",
    "apexes_wall:gateway_feed_state",
    "apexes_wall:order_attempts_per_second",
    "apexes_wall:order_nonaccepted_percent",
    "apexes_wall:order_submit_p99_seconds",
    "apexes_wall:gateway_received_per_second",
)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def dashboard_queries(root=WALL):
    result = {}
    digests = {}
    for name in DASHBOARDS:
        path = root / f"{name}.json"
        raw = path.read_bytes()
        model = json.loads(raw)
        require(model.get("uid") in (f"apexes-wall-{name}", "apexes-gateway-snapshot-work"),
                f"unexpected dashboard identity: {name}")
        expressions = []
        for panel in model.get("panels", []):
            for target in panel.get("targets", []):
                expression = target.get("expr")
                require(type(expression) is str and expression.strip(),
                        f"dashboard {name} contains an empty PromQL expression")
                require("$__" not in expression and "${" not in expression,
                        f"dashboard {name} has an unresolved template variable")
                expressions.append(expression)
        require(expressions, f"dashboard {name} has no query targets")
        result[name] = expressions
        digests[name] = hashlib.sha256(raw).hexdigest()
    return result, digests


def _counter(name, value, labels=None):
    labels = labels or {}
    label_text = "{" + ",".join(f'{key}="{value}"' for key, value in sorted(labels.items())) + "}" if labels else ""
    return f"{name}{label_text} {value}"


class FixtureHTTPServer(ThreadingHTTPServer):
    request_queue_size = FIXTURE_LISTEN_BACKLOG
    daemon_threads = True


class MetricsFixture:
    def __init__(self, role, *, idle=5, stream_active=True):
        require(role in ("engine", "gateway"), "invalid fixture role")
        self.role = role
        self.lock = threading.RLock()
        self.scrapes = 0
        self.denied = False
        self.idle = idle
        self.stream_active = stream_active
        self.missing_market_idle = False
        self.stale_market_idle = False
        self.server = FixtureHTTPServer(("127.0.0.1", 0), self._handler())
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def address(self):
        return f"127.0.0.1:{self.server.server_port}"

    def _handler(self):
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path != "/metrics":
                    self.send_response(404)
                    self.end_headers()
                    return
                with fixture.lock:
                    denied = fixture.denied or self.headers.get("Authorization") != f"Bearer {TOKEN}"
                    if not denied:
                        fixture.scrapes += 1
                        body = fixture._metrics(fixture.scrapes)
                    else:
                        body = b"unauthorized\n"
                self.send_response(401 if denied else 200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                try:
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    # A refused/timed-out client has already failed its own
                    # qualification. Do not emit an unrelated fixture traceback.
                    return

            def log_message(self, *_args):
                return

        return Handler

    def set_state(self, *, denied=None, idle=None, stream_active=None,
                  missing_market_idle=None, stale_market_idle=None):
        with self.lock:
            for name, value in (("denied", denied), ("idle", idle),
                                ("stream_active", stream_active),
                                ("missing_market_idle", missing_market_idle),
                                ("stale_market_idle", stale_market_idle)):
                if value is not None:
                    setattr(self, name, value)

    def _metrics(self, n):
        if self.role == "engine":
            return self._engine_metrics(n)
        return self._gateway_metrics(n)

    def _engine_metrics(self, n):
        lines = [
            _counter("apexes_orders_submitted_total", n * 100, {"result": "accepted"}),
            _counter("apexes_orders_submitted_total", n * 10, {"result": "rejected"}),
            _counter("apexes_orders_submitted_total", n * 2, {"result": "uncertain"}),
            _counter("apexes_orders_submitted_total", n * 3, {"result": "risk_rejected"}),
            _counter("apexes_orders_submitted_total", n, {"result": "halted"}),
            _counter("apexes_order_submit_latency_seconds_count", n * 100),
            _counter("apexes_order_submit_latency_seconds_sum", n * 12),
            _counter("apexes_rest_requests_total", n * 100, {"method": "GET", "status": "2xx"}),
            _counter("apexes_rest_requests_total", n * 5, {"method": "GET", "status": "5xx"}),
            _counter("apexes_operator_status_frames_total", n * 100),
            _counter("apexes_reconcile_runs_total", n * 2, {"result": "success"}),
            _counter("apexes_reconcile_runs_total", n, {"result": "error"}),
            _counter("apexes_reconcile_changes_total", n),
            _counter("apexes_stream_reconnects_total", n, {"family": "spot"}),
            _counter("apexes_rest_rate_limited_total", n),
            _counter("apexes_kill_switch_engaged", 0),
            _counter("apexes_stream_connected", 1, {"family": "spot"}),
            _counter("apexes_stream_connected", 1, {"family": "user"}),
            _counter("apexes_unflattened_positions", 0),
        ]
        for bucket, count in zip(BUCKETS, (1, 5, 15, 35, 60, 80, 90, 96, 99, 100, 100), strict=True):
            lines.append(_counter("apexes_order_submit_latency_seconds_bucket", n * count, {"le": bucket}))
        with self.lock:
            missing = self.missing_market_idle
            stale = self.stale_market_idle
            idle = self.idle
        if not missing:
            sample = f"apexes_market_data_idle_seconds {idle}"
            if stale:
                sample += f" {int((time.time() - 120) * 1000)}"
            lines.append(sample)
        return ("\n".join(lines) + "\n").encode("ascii")

    def _gateway_metrics(self, n):
        with self.lock:
            idle = self.idle
            active = int(self.stream_active)
        lines = [
            _counter("apexes_gateway_events_received_total", n * 1000),
            _counter("apexes_gateway_events_forwarded_total", n * 900),
            _counter("apexes_gateway_depth_rejected_total", n * 2),
            _counter("apexes_gateway_cache_invalidations_total", n),
            _counter("apexes_gateway_client_write_timeouts_total", n),
            _counter("apexes_gateway_lagged_clients_total", n * 2),
            _counter("apexes_gateway_cache_snapshot_subscriptions_total", n * 100),
            _counter("apexes_gateway_cache_snapshot_books_total", n * 100),
            _counter("apexes_gateway_cache_snapshot_levels_total", n * 1000),
            _counter("apexes_gateway_cache_snapshot_built_books_total", n * 40),
            _counter("apexes_gateway_cache_snapshot_built_levels_total", n * 800),
            _counter("apexes_gateway_cache_snapshot_reused_books_total", n * 60),
            _counter("apexes_gateway_idle_seconds", idle),
            _counter("apexes_gateway_stream_active", active),
            _counter("apexes_gateway_cached_books", 5),
            _counter("apexes_gateway_cache_book_limit", 100),
            _counter("apexes_gateway_cached_levels", 500),
            _counter("apexes_gateway_cache_total_levels_limit", 10000),
        ]
        return ("\n".join(lines) + "\n").encode("ascii")

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def prom_config(token_path, rules_path, engine_targets, gateway_target):
    def quoted(value):
        return json.dumps(str(value))

    targets = ", ".join(quoted(target) for target in engine_targets)
    return "\n".join((
        "global:", "  scrape_interval: 1s", "  scrape_timeout: 1s",
        "  evaluation_interval: 1s", "rule_files:", f"  - {quoted(rules_path)}",
        "scrape_configs:", "  - job_name: apexes-engine", "    metrics_path: /metrics",
        "    authorization:", "      type: Bearer", f"      credentials_file: {quoted(token_path)}",
        "    static_configs:", f"      - targets: [{targets}]",
        "  - job_name: apexes-gateway", "    metrics_path: /metrics",
        "    authorization:", "      type: Bearer", f"      credentials_file: {quoted(token_path)}",
        "    static_configs:", f"      - targets: [{quoted(gateway_target)}]", "",
    ))


def loopback_get(url, *, accept, limit, token=None, timeout=REQUEST_TIMEOUT_SECONDS):
    """One bounded local HTTP response. No proxies, redirects or DNS lookup.

    The existing socket timeout remains in effect; the load qualifier
    separately checks actual elapsed request time against unchanged budgets.
    This client only serves the isolated synthetic qualification, not a
    general remote monitoring transport.
    """
    parsed = urlsplit(url)
    require(parsed.scheme == "http" and parsed.hostname == "127.0.0.1"
            and parsed.port is not None and parsed.port > 0 and parsed.netloc == f"127.0.0.1:{parsed.port}"
            and not parsed.fragment and parsed.path.startswith("/")
            and not parsed.path.startswith("//"), "nonlocal qualification endpoint")
    require(type(limit) is int and 0 < limit <= MAX_QUERY_BYTES
            and 0 < timeout <= REQUEST_TIMEOUT_SECONDS, "invalid request bound")
    target = parsed.path + ("?" + parsed.query if parsed.query else "")
    require(all(33 <= ord(c) <= 126 for c in target), "invalid request target")
    headers = {"Accept": accept, "Accept-Encoding": "identity", "Connection": "close"}
    if token is not None:
        require(token == TOKEN, "invalid synthetic credential")
        headers["Authorization"] = "Bearer " + token
    connection = http.client.HTTPConnection("127.0.0.1", parsed.port, timeout=timeout)
    try:
        connection.request("GET", target, headers=headers)
        with connection.getresponse() as response:
            require(response.status == 200, f"qualification HTTP status {response.status}")
            require(response.getheader("Content-Encoding", "identity").lower() == "identity",
                    "encoded qualification response refused")
            lengths = response.headers.get_all("Content-Length", [])
            transfers = response.headers.get_all("Transfer-Encoding", [])
            require(len(lengths) <= 1 and len(transfers) <= 1
                    and not (lengths and transfers), "ambiguous HTTP response framing")
            if transfers:
                require(transfers[0].lower() == "chunked", "unsupported transfer encoding")
            length = None
            if lengths:
                require(re.fullmatch(r"[0-9]{1,10}", lengths[0]) is not None,
                        "invalid HTTP content length")
                length = int(lengths[0])
                require(length <= limit, "qualification payload exceeded bound")
            body = response.read(limit + 1)
            require(len(body) <= limit and (length is None or len(body) == length),
                    "qualification payload exceeded bound or was truncated")
            return body
    except http.client.HTTPException as error:
        raise ValueError("invalid qualification HTTP response") from error
    finally:
        connection.close()


def http_json(url, *, timeout=REQUEST_TIMEOUT_SECONDS):
    return json.loads(loopback_get(url, accept="application/json", limit=MAX_QUERY_BYTES,
                                  timeout=timeout))


def query(base, expression):
    url = base + "/api/v1/query?" + urlencode({"query": expression})
    payload = http_json(url)
    require(payload.get("status") == "success", "Prometheus query API returned an error")
    data = payload.get("data", {})
    require(data.get("resultType") == "vector", "dashboard query did not return an instant vector")
    return data.get("result", [])


def wait_for(predicate, process, log, *, timeout=DEADLINE, message="Prometheus condition timed out"):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"Prometheus exited early: {log.read_text(errors='replace')[-4000:]}")
        try:
            value = predicate()
            if value:
                return value
        except (OSError, ValueError, KeyError) as error:
            last_error = str(error)
        time.sleep(0.25)
    raise TimeoutError(message + (f": {last_error}" if last_error else ""))


def by_instance(results):
    return {item.get("metric", {}).get("instance", ""): float(item["value"][1])
            for item in results}


def percentile(values, percent):
    require(bool(values), "cannot calculate a percentile without observations")
    require(0 < percent <= 100, "percentile must be in (0, 100]")
    ordered = sorted(values)
    return ordered[math.ceil(percent / 100 * len(ordered)) - 1]


def fixture_addresses(fixtures):
    addresses = [fixture.address for fixture in fixtures]
    require(0 < len(addresses) <= MAX_FIXTURE_TARGETS and len(set(addresses)) == len(addresses),
            "invalid or duplicate qualification targets")
    return addresses


def sample_ordinal(body, role):
    """Prove each direct response came from a distinct synthetic scrape.

    Prometheus itself may scrape concurrently, so gaps are expected; duplicate
    direct responses, mismatched roles and malformed counters are not.
    """
    metrics = {
        "engine": (b'apexes_orders_submitted_total{result="accepted"} ', 100),
        "gateway": (b"apexes_gateway_events_received_total ", 1000),
    }
    require(role in metrics, "invalid synthetic target role")
    prefix, factor = metrics[role]
    matches = [line[len(prefix):] for line in body.splitlines() if line.startswith(prefix)]
    require(len(matches) == 1 and re.fullmatch(rb"[0-9]{1,20}", matches[0]) is not None,
            "synthetic exporter omitted or duplicated its role counter")
    count = int(matches[0])
    require(count > 0 and count % factor == 0, "invalid synthetic scrape counter")
    return count // factor


def qualify_exporter_scrape_load(fixtures):
    """Exercise authenticated synthetic exporter scrape paths concurrently."""
    fixtures = tuple(fixtures)
    addresses = fixture_addresses(fixtures)
    require(all(fixture.role in ("engine", "gateway") for fixture in fixtures),
            "invalid synthetic target role")
    # Interleave roles/targets to exercise all listeners concurrently, instead
    # of queuing the first 32 requests against one listener before the next.
    # A single-target fixture still exercises the full 16-worker burst.
    targets = [fixture for _ in range(SCRAPE_LOAD_REQUESTS_PER_TARGET) for fixture in fixtures]
    before = {fixture.address: fixture.scrapes for fixture in fixtures}
    samples = {address: [] for address in addresses}

    def scrape(fixture):
        started = time.monotonic()
        body = loopback_get(f"http://{fixture.address}/metrics", accept="text/plain",
                            limit=MAX_METRICS_BYTES, token=TOKEN)
        elapsed_ms = (time.monotonic() - started) * 1000
        require(0 < len(body) <= MAX_METRICS_BYTES,
                "synthetic exporter payload was empty or exceeded the scrape bound")
        ordinal = sample_ordinal(body, fixture.role)
        return fixture.address, elapsed_ms, len(body), ordinal

    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=SCRAPE_LOAD_WORKERS,
                            thread_name_prefix="metrics-scrape") as pool:
        for address, elapsed_ms, size, ordinal in pool.map(scrape, targets):
            samples[address].append((elapsed_ms, size, ordinal))
    elapsed = time.monotonic() - started
    per_target = {}
    for fixture in fixtures:
        values = samples[fixture.address]
        require(len(values) == SCRAPE_LOAD_REQUESTS_PER_TARGET,
                f"synthetic target {fixture.address} lost scrape observations")
        ordinals = [ordinal for _, _, ordinal in values]
        after = fixture.scrapes
        require(len(set(ordinals)) == len(values) and min(ordinals) > before[fixture.address]
                and max(ordinals) <= after and after - before[fixture.address] >= len(values),
                "synthetic target returned repeated or inconsistent scrape samples")
        latencies = [ms for ms, _, _ in values]
        p95 = percentile(latencies, 95)
        maximum = max(latencies)
        require(p95 < SCRAPE_LOAD_MAX_P95_MS,
                f"synthetic exporter p95 exceeded {SCRAPE_LOAD_MAX_P95_MS} ms: {p95:.1f}")
        require(maximum < SCRAPE_LOAD_MAX_REQUEST_MS,
                f"synthetic exporter request exceeded {SCRAPE_LOAD_MAX_REQUEST_MS} ms: {maximum:.1f}")
        per_target[fixture.address] = {
            "role": fixture.role,
            "requests": len(values),
            "payload_bytes_max": max(size for _, size, _ in values),
            "latency_ms_p50": round(percentile(latencies, 50), 2),
            "latency_ms_p95": round(p95, 2),
            "latency_ms_max": round(maximum, 2),
            "distinct_scrape_ordinals": len(set(ordinals)),
            "first_scrape_ordinal": min(ordinals),
            "last_scrape_ordinal": max(ordinals),
            "all_fixture_scrapes_during_load": after - before[fixture.address],
        }
    completed = sum(len(values) for values in samples.values())
    require(completed == len(targets), "not all synthetic scrape requests completed")
    return {
        "requests": completed,
        "workers": SCRAPE_LOAD_WORKERS,
        "duration_seconds": round(elapsed, 3),
        "requests_per_second": round(completed / elapsed, 2),
        "per_target": per_target,
        "authenticated": True,
        "payload_bounded": True,
        "direct_loopback_only": True,
        "distinct_target_samples_verified": True,
        "fixture_listen_backlog": FIXTURE_LISTEN_BACKLOG,
        "target_schedule": "round_robin",
        "synthetic_only": True,
    }


def qualify_query_load(
    base, fixtures, process, log, *, duration_seconds=LOAD_SECONDS,
    workers=LOAD_WORKERS, min_queries=LOAD_MIN_QUERIES,
    max_p95_ms=LOAD_MAX_P95_MS, max_request_ms=LOAD_MAX_REQUEST_MS,
    min_scrapes=2,
):
    """Measure bounded Prometheus query latency under concurrent synthetic load."""
    fixtures = tuple(fixtures)
    fixture_addresses(fixtures)
    require(type(workers) is int and 1 <= workers <= LOAD_WORKERS and duration_seconds > 0,
            "invalid query load budget")
    before = {fixture.address: fixture.scrapes for fixture in fixtures}
    deadline = time.monotonic() + duration_seconds
    latencies = []
    counts = {expression: 0 for expression in LOAD_QUERIES}
    errors = []
    lock = threading.Lock()

    def worker(worker_id):
        index = worker_id
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError("Prometheus exited during concurrent query qualification")
            expression = LOAD_QUERIES[index % len(LOAD_QUERIES)]
            started = time.monotonic()
            try:
                values = query(base, expression)
                require(bool(values), f"load query returned no data: {expression}")
            except Exception as error:  # retained in the receipt as a failed qualification
                with lock:
                    errors.append(f"{expression}: {type(error).__name__}: {error}")
                break
            elapsed_ms = (time.monotonic() - started) * 1000
            with lock:
                latencies.append(elapsed_ms)
                counts[expression] += 1
            index += 1

    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="prom-query") as pool:
        futures = [pool.submit(worker, worker_id) for worker_id in range(workers)]
        for future in futures:
            future.result()
    elapsed = time.monotonic() - started
    require(not errors, "concurrent Prometheus queries failed: " + "; ".join(errors[:4]))
    require(len(latencies) >= min_queries,
            f"concurrent query load produced only {len(latencies)} observations")
    require(all(count > 0 for count in counts.values()), "one or more load expressions were not exercised")
    p50 = percentile(latencies, 50)
    p95 = percentile(latencies, 95)
    maximum = max(latencies)
    require(p95 < max_p95_ms,
            f"Prometheus query p95 exceeded {max_p95_ms} ms: {p95:.1f}")
    require(maximum < max_request_ms,
            f"Prometheus query exceeded {max_request_ms} ms: {maximum:.1f}")
    scrape_deltas = {fixture.address: fixture.scrapes - before[fixture.address]
                     for fixture in fixtures}
    require(all(delta >= min_scrapes for delta in scrape_deltas.values()),
            "one or more synthetic feed targets did not continue scraping during query load")
    return {
        "duration_seconds": round(elapsed, 3),
        "concurrent_workers": workers,
        "query_count": len(latencies),
        "query_requests_per_second": round(len(latencies) / elapsed, 2),
        "query_latency_ms_p50": round(p50, 2),
        "query_latency_ms_p95": round(p95, 2),
        "query_latency_ms_max": round(maximum, 2),
        "query_counts_by_expression": counts,
        "synthetic_feed_scrapes_during_load": scrape_deltas,
        "query_errors": len(errors),
        "synthetic_only": True,
    }


def version_check(binary):
    result = subprocess.run([str(binary), "--version"], capture_output=True, text=True,
                            timeout=5, check=True,
                            env={"PATH": os.defpath, "LC_ALL": "C"})
    require((result.stdout + result.stderr).startswith(f"prometheus, version {VERSION} "),
            "unexpected Prometheus version")


def wait_for_dashboard_panels(base, queries, process, log):
    all_expressions = [(name, expression) for name, expressions in queries.items()
                       for expression in expressions]

    def all_panels_live():
        counts = {}
        for name, expression in all_expressions:
            values = query(base, expression)
            if not values:
                return None
            counts[(name, expression)] = len(values)
        return counts

    counts = wait_for(all_panels_live, process, log,
                      message="one or more dashboard panels returned no synthetic series")
    return counts, len(all_expressions), len(set(expression for _, expression in all_expressions))


def qualify_initial_metrics(base, engine_a, engine_b, engine_stale, gateway):
    initial_engine = by_instance(query(base, "apexes_wall:engine_feed_state"))
    initial_gateway = by_instance(query(base, "apexes_wall:gateway_feed_state"))
    require(initial_engine == {
        engine_a.address: 2.0,
        engine_b.address: 2.0,
        engine_stale.address: 0.0,
    }, "healthy and stale engine feed states were not isolated per instance")
    require(initial_gateway == {gateway.address: 2.0},
            "healthy gateway feed state was not reported")
    nonaccepted = query(base, "apexes_wall:order_nonaccepted_percent")
    p99 = query(base, "apexes_wall:order_submit_p99_seconds")
    cache_book = query(base, "apexes_wall:gateway_cache_book_percent")
    snapshot_reuse = query(base, "apexes_wall:gateway_snapshot_book_reuse_percent")
    require(nonaccepted and 0 < float(nonaccepted[0]["value"][1]) < 100,
            "nonaccepted percentage was not computed from synthetic outcomes")
    require(p99 and float(p99[0]["value"][1]) > 0,
            "complete latency histogram did not produce p99")
    require(cache_book and float(cache_book[0]["value"][1]) == 5,
            "gateway cache pressure percentage is incorrect")
    require(snapshot_reuse and abs(float(snapshot_reuse[0]["value"][1]) - 60) < 0.01,
            "gateway snapshot reuse percentage is incorrect")
    return {
        "engine": initial_engine,
        "gateway": initial_gateway,
        "nonaccepted_percent": float(nonaccepted[0]["value"][1]),
        "order_submit_p99_seconds": float(p99[0]["value"][1]),
        "gateway_cache_book_percent": float(cache_book[0]["value"][1]),
        "gateway_snapshot_book_reuse_percent": float(snapshot_reuse[0]["value"][1]),
    }


def qualify_degraded_states(base, engine_a, engine_b, engine_stale, gateway, process, log):
    engine_state_expr = "apexes_wall:engine_feed_state"
    gateway_state_expr = "apexes_wall:gateway_feed_state"
    attempts_expr = "apexes_wall:order_attempts_per_second"
    idle_expr = ('apexes_market_data_idle_seconds{job="apexes-engine"} '
                 'and (time() - timestamp(apexes_market_data_idle_seconds{job="apexes-engine"}) <= 3)')

    engine_a.set_state(idle=20)
    degraded_engine = wait_for(
        lambda: (lambda values: values if values.get(engine_a.address) == 1
                 and values.get(engine_b.address) == 2
                 and values.get(engine_stale.address) == 0 else None)(
                     by_instance(query(base, engine_state_expr))),
        process, log, message="degraded engine state was not isolated")
    gateway.set_state(idle=20)
    degraded_gateway = wait_for(
        lambda: (lambda values: values if values.get(gateway.address) == 1 else None)(
            by_instance(query(base, gateway_state_expr))),
        process, log, message="degraded gateway state was not exposed")

    engine_b.set_state(denied=True)
    unavailable_engine = wait_for(
        lambda: (lambda values: values if values.get(engine_b.address) == 0
                 and values.get(engine_a.address) == 1
                 and values.get(engine_stale.address) == 0 else None)(
                     by_instance(query(base, engine_state_expr))),
        process, log, message="unauthorized engine scrape was not marked unknown")
    remaining_attempts = wait_for(
        lambda: (lambda values: values if engine_b.address not in values else None)(
            by_instance(query(base, attempts_expr))),
        process, log, message="failed engine scrape leaked stale throughput into the wall")

    engine_a.set_state(idle=5)
    engine_b.set_state(denied=False, idle=5, missing_market_idle=True)
    missing_engine = wait_for(
        lambda: (lambda values: values if values.get(engine_b.address) == 0
                 and values.get(engine_a.address) == 2
                 and values.get(engine_stale.address) == 0 else None)(
                     by_instance(query(base, engine_state_expr))),
        process, log, message="missing feed metric was not marked unknown")
    idle_series = wait_for(
        lambda: (lambda values: values if set(values) == {engine_a.address} else None)(
            by_instance(query(base, idle_expr))),
        process, log, message="missing feed metric was imputed as a zero")

    stale_engine = wait_for(
        lambda: (lambda values: values if values.get(engine_a.address) == 2
                 and values.get(engine_b.address) == 0
                 and values.get(engine_stale.address) == 0 else None)(
                     by_instance(query(base, engine_state_expr))),
        process, log, message="stale feed sample was not marked unknown")
    stale_idle_series = wait_for(
        lambda: (lambda values: values if set(values) == {engine_a.address} else None)(
            by_instance(query(base, idle_expr))),
        process, log, message="missing or stale feed metric remained visible as current")

    gateway.set_state(denied=True)
    gateway_up = wait_for(
        lambda: (lambda values: values if values.get(gateway.address) == 0 else None)(
            by_instance(query(base, 'up{job="apexes-gateway"}'))),
        process, log, message="unauthorized gateway scrape was not observed")
    unavailable_gateway = wait_for(
        lambda: (lambda values: values if values.get(gateway.address) == 0 else None)(
            by_instance(query(base, gateway_state_expr))),
        process, log, message="unauthorized gateway scrape was not marked unknown")
    failed_gateway_throughput = wait_for(
        lambda: (lambda values: values if values.get(gateway.address) == 0 else None)(
            by_instance(query(base, "apexes_wall:gateway_received_per_second"))),
        process, log, message="failed gateway scrape leaked stale throughput into the wall")
    return {
        "degraded_engine": degraded_engine,
        "degraded_gateway": degraded_gateway,
        "unauthorized_engine": unavailable_engine,
        "missing_engine": missing_engine,
        "stale_engine": stale_engine,
        "unauthorized_gateway": unavailable_gateway,
        "failed_gateway_throughput": failed_gateway_throughput,
    }


def qualify(prometheus_binary):
    binary = Path(prometheus_binary).resolve(strict=True)
    version_check(binary)
    queries, dashboard_digests = dashboard_queries()
    engine_a = MetricsFixture("engine")
    engine_b = MetricsFixture("engine")
    engine_stale = MetricsFixture("engine", idle=5)
    engine_stale.set_state(stale_market_idle=True)
    gateway = MetricsFixture("gateway")
    process = None
    try:
        with tempfile.TemporaryDirectory(prefix="apexes-wall-query-") as temporary:
            root = Path(temporary)
            token = root / "token"
            token.write_text(TOKEN + "\n")
            token.chmod(0o600)
            config = root / "prometheus.yml"
            accelerated_rules = root / "wall-rules.yml"
            original_rules = RULES.read_bytes()
            require(original_rules.count(b"interval: 15s") == 1,
                    "wall rule evaluation interval changed; update the qualification fixture")
            accelerated_rules.write_bytes(original_rules.replace(b"interval: 15s", b"interval: 1s", 1))
            config.write_text(prom_config(token, accelerated_rules,
                                          [engine_a.address, engine_b.address, engine_stale.address],
                                          gateway.address))
            log = root / "prometheus.log"
            port = free_port()
            with log.open("wb") as output:
                process = subprocess.Popen(
                    [str(binary), f"--config.file={config}", f"--storage.tsdb.path={root / 'data'}",
                     f"--web.listen-address=127.0.0.1:{port}", "--storage.tsdb.retention.time=1h",
                     "--log.level=error"],
                    stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
                    cwd=root, env={"PATH": os.defpath, "HOME": str(root), "LC_ALL": "C"},
                )
            base = f"http://127.0.0.1:{port}"

            def ready():
                return b"Ready" in loopback_get(base + "/-/ready", accept="text/plain", limit=1024)

            wait_for(ready, process, log, message="Prometheus did not become ready")
            panel_counts, panel_count, expression_count = wait_for_dashboard_panels(
                base, queries, process, log)
            scrape_load = qualify_exporter_scrape_load(
                (engine_a, engine_b, engine_stale, gateway))
            initial = qualify_initial_metrics(base, engine_a, engine_b, engine_stale, gateway)
            query_load = qualify_query_load(
                base, (engine_a, engine_b, engine_stale, gateway), process, log)
            transitions = qualify_degraded_states(
                base, engine_a, engine_b, engine_stale, gateway, process, log)
            return {
                "schema_version": 1,
                "prometheus_version": VERSION,
                "dashboard_sha256": dashboard_digests,
                "rules_sha256": hashlib.sha256(original_rules).hexdigest(),
                "qualification_rules_sha256": hashlib.sha256(accelerated_rules.read_bytes()).hexdigest(),
                "qualification_rule_interval_seconds": 1,
                "dashboard_targets_checked": panel_count,
                "dashboard_expressions_checked": expression_count,
                "initial_panel_series": {f"{name}:{expression}": count
                                          for (name, expression), count in panel_counts.items()},
                "concurrent_exporter_scrape_load": scrape_load,
                "concurrent_query_load": query_load,
                "healthy_engine_instances": sorted((engine_a.address, engine_b.address)),
                "healthy_gateway_instances": [gateway.address],
                "initial_engine_feed_states": initial["engine"],
                "healthy_gateway_feed_state": initial["gateway"],
                "degraded_engine_feed_states": transitions["degraded_engine"],
                "degraded_gateway_feed_state": transitions["degraded_gateway"],
                "unauthorized_engine_feed_states": transitions["unauthorized_engine"],
                "missing_engine_feed_states": transitions["missing_engine"],
                "stale_engine_feed_states": transitions["stale_engine"],
                "unauthorized_gateway_feed_state": transitions["unauthorized_gateway"],
                "nonaccepted_percent": initial["nonaccepted_percent"],
                "order_submit_p99_seconds": initial["order_submit_p99_seconds"],
                "gateway_cache_book_percent": initial["gateway_cache_book_percent"],
                "gateway_snapshot_book_reuse_percent": initial["gateway_snapshot_book_reuse_percent"],
                "stale_throughput_suppressed": True,
                "missing_values_not_zero_filled": True,
                "instance_isolation_verified": True,
                "synthetic_only": True,
                "production_qualified": False,
            }
    finally:
        if process is not None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=2)
        for fixture in (engine_a, engine_b, engine_stale, gateway):
            fixture.close()

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prometheus", required=True, help="trusted pinned Prometheus 3.16.0 binary")
    args = parser.parse_args()
    try:
        receipt = qualify(args.prometheus)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"monitoring dashboard qualification refused: {error}", file=__import__("sys").stderr)
        return 1
    print(json.dumps(receipt, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
