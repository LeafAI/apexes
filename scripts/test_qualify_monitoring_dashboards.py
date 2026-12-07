"""Offline contract tests for the real-Prometheus dashboard query qualification."""
import hashlib
import os
import socket
import socketserver
from pathlib import Path
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import qualify_monitoring_dashboards as qualification


class DashboardQueryTests(unittest.TestCase):
    def test_loads_every_dashboard_expression_and_pins_exact_bytes(self):
        queries, digests = qualification.dashboard_queries()
        self.assertEqual(set(queries), set(qualification.DASHBOARDS))
        self.assertEqual(set(digests), set(qualification.DASHBOARDS))
        self.assertGreaterEqual(sum(map(len, queries.values())), 25)
        for name in qualification.DASHBOARDS:
            raw = (qualification.WALL / f"{name}.json").read_bytes()
            self.assertEqual(digests[name], hashlib.sha256(raw).hexdigest())
            self.assertTrue(all(expr.strip() for expr in queries[name]))
            self.assertFalse(any("$__" in expr or "${" in expr for expr in queries[name]))

    def test_gateway_throughput_requires_a_current_successful_scrape(self):
        rules = qualification.RULES.read_text()
        record = "- record: apexes_wall:gateway_received_per_second"
        start = rules.index(record)
        expression = rules[start:rules.index("\n      - record:", start + len(record))]
        self.assertIn('up{job="apexes-gateway"} == 1', expression)
        self.assertIn('0 * (up{job="apexes-gateway"} == 0)', expression)
        self.assertIn("apexes_wall:scrape_fresh", expression)

    def test_refuses_empty_panel_expressions_and_unresolved_variables(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name in qualification.DASHBOARDS:
                (root / f"{name}.json").write_bytes(
                    (qualification.WALL / f"{name}.json").read_bytes())
            path = root / "execution.json"
            model = __import__("json").loads(path.read_bytes())
            model["panels"][0]["targets"][0]["expr"] = "$__rate_interval"
            path.write_text(__import__("json").dumps(model))
            with self.assertRaisesRegex(ValueError, "unresolved template"):
                qualification.dashboard_queries(root)

            model["panels"][0]["targets"][0]["expr"] = " "
            path.write_text(__import__("json").dumps(model))
            with self.assertRaisesRegex(ValueError, "empty PromQL"):
                qualification.dashboard_queries(root)


class FixtureTests(unittest.TestCase):
    def setUp(self):
        self.engine = qualification.MetricsFixture("engine")
        self.gateway = qualification.MetricsFixture("gateway")
        self.addCleanup(self.engine.close)
        self.addCleanup(self.gateway.close)

    def test_engine_fixture_has_complete_monotonic_histogram_and_wall_signals(self):
        first = self.engine._metrics(1).decode()
        second = self.engine._metrics(2).decode()
        self.assertIn('apexes_orders_submitted_total{result="accepted"} 100', first)
        self.assertIn('apexes_orders_submitted_total{result="rejected"} 10', first)
        self.assertIn('apexes_market_data_idle_seconds 5', first)
        self.assertIn('apexes_stream_connected{family="spot"} 1', first)
        self.assertIn('apexes_reconcile_runs_total{result="error"} 2', second)
        buckets = [line for line in second.splitlines()
                   if line.startswith("apexes_order_submit_latency_seconds_bucket")]
        self.assertEqual(len(buckets), 11)
        values = [float(line.rsplit(" ", 1)[1]) for line in buckets]
        self.assertEqual(values, sorted(values))
        self.assertEqual(values[-1], 200)
        self.assertIn("apexes_order_submit_latency_seconds_count 200", second)

    def test_gateway_fixture_has_cache_snapshot_and_feed_metrics(self):
        metrics = self.gateway._metrics(2).decode()
        for expected in (
            "apexes_gateway_events_received_total 2000",
            "apexes_gateway_events_forwarded_total 1800",
            "apexes_gateway_idle_seconds 5",
            "apexes_gateway_stream_active 1",
            "apexes_gateway_cached_books 5",
            "apexes_gateway_cache_book_limit 100",
            "apexes_gateway_cache_snapshot_books_total 200",
            "apexes_gateway_cache_snapshot_built_books_total 80",
            "apexes_gateway_cache_snapshot_reused_books_total 120",
        ):
            self.assertIn(expected, metrics)

    def test_engine_health_can_be_missing_stale_degraded_and_unauthorized(self):
        self.engine.set_state(idle=20)
        self.assertIn(b"apexes_market_data_idle_seconds 20", self.engine._metrics(1))
        self.engine.set_state(missing_market_idle=True)
        self.assertNotIn(b"apexes_market_data_idle_seconds", self.engine._metrics(2))
        self.engine.set_state(missing_market_idle=False, stale_market_idle=True)
        stale = self.engine._metrics(3).decode()
        sample = next(line for line in stale.splitlines()
                      if line.startswith("apexes_market_data_idle_seconds "))
        timestamp_ms = int(sample.rsplit(" ", 1)[1])
        self.assertLess(timestamp_ms, int(__import__("time").time() * 1000) - 45_000)
        self.engine.set_state(denied=True)
        self.assertTrue(self.engine.denied)

    def test_http_fixture_enforces_exact_bearer_token_and_metrics_path(self):
        from urllib.request import Request, urlopen
        from urllib.error import HTTPError
        with self.assertRaises(HTTPError) as denied:
            urlopen(f"http://{self.engine.address}/metrics", timeout=2)
        self.assertEqual(denied.exception.code, 401)
        denied.exception.close()
        request = Request(f"http://{self.engine.address}/metrics",
                          headers={"Authorization": "Bearer " + qualification.TOKEN})
        with urlopen(request, timeout=2) as response:
            self.assertEqual(response.status, 200)
            self.assertIn(b"apexes_orders_submitted_total", response.read())
        wrong_path = Request(f"http://{self.engine.address}/not-metrics",
                             headers={"Authorization": "Bearer " + qualification.TOKEN})
        with self.assertRaises(HTTPError) as missing:
            urlopen(wrong_path, timeout=2)
        self.assertEqual(missing.exception.code, 404)
        missing.exception.close()

    def test_concurrent_authenticated_scrapes_preserve_unique_monotonic_samples(self):
        from urllib.request import Request, urlopen

        def scrape(_index):
            request = Request(
                f"http://{self.engine.address}/metrics",
                headers={"Authorization": "Bearer " + qualification.TOKEN},
            )
            with urlopen(request, timeout=2) as response:
                body = response.read().decode("ascii")
            line = next(line for line in body.splitlines()
                        if line.startswith('apexes_orders_submitted_total{result="accepted"}'))
            return int(line.rsplit(" ", 1)[1])

        with ThreadPoolExecutor(max_workers=16) as pool:
            values = list(pool.map(scrape, range(64)))
        self.assertEqual(self.engine.scrapes, 64)
        self.assertEqual(sorted(values), list(range(100, 6401, 100)))

    def test_concurrent_exporter_scrape_qualification_covers_each_role_and_target(self):
        second_engine = qualification.MetricsFixture("engine")
        second_gateway = qualification.MetricsFixture("gateway")
        self.addCleanup(second_engine.close)
        self.addCleanup(second_gateway.close)
        result = qualification.qualify_exporter_scrape_load(
            (self.engine, second_engine, self.gateway, second_gateway))
        self.assertEqual(result["requests"], 128)
        self.assertTrue(result["authenticated"])
        self.assertTrue(result["payload_bounded"])
        self.assertTrue(result["direct_loopback_only"])
        self.assertTrue(result["distinct_target_samples_verified"])
        self.assertEqual(result["target_schedule"],"round_robin")
        self.assertGreaterEqual(result["fixture_listen_backlog"], 4*qualification.SCRAPE_LOAD_WORKERS)
        for target in result["per_target"].values():
            self.assertEqual(target["distinct_scrape_ordinals"],32)
            self.assertEqual(target["first_scrape_ordinal"],1)
            self.assertEqual(target["last_scrape_ordinal"],32)
            self.assertEqual(target["all_fixture_scrapes_during_load"],32)
        self.assertEqual(set(result["per_target"]), {
            self.engine.address, second_engine.address,
            self.gateway.address, second_gateway.address,
        })
        self.assertTrue(all(target["requests"] == 32
                            for target in result["per_target"].values()))
        self.assertEqual(self.engine.scrapes, 32)
        self.assertEqual(second_engine.scrapes, 32)
        self.assertEqual(self.gateway.scrapes, 32)
        self.assertEqual(second_gateway.scrapes, 32)

    def test_concurrent_exporter_scrape_qualification_refuses_unauthorized_target(self):
        self.gateway.set_state(denied=True)
        with self.assertRaises(Exception):
            qualification.qualify_exporter_scrape_load((self.engine, self.gateway))

    def test_full_single_listener_burst_preserves_original_worker_and_latency_budget(self):
        self.assertGreaterEqual(self.engine.server.request_queue_size,64)
        receipt = qualification.qualify_exporter_scrape_load((self.engine,))
        self.assertEqual(receipt["workers"],16)
        self.assertEqual(receipt["requests"],32)
        target = receipt["per_target"][self.engine.address]
        self.assertEqual(target["distinct_scrape_ordinals"],32)
        self.assertLess(target["latency_ms_p95"],1500)
        self.assertLess(target["latency_ms_max"],2000)

    def test_interleaved_actual_targets_preserve_counts_under_external_scrapes(self):
        stop = threading.Event()
        errors = []
        def scrape_concurrently():
            while not stop.is_set():
                try:
                    for fixture in (self.engine,self.gateway):
                        qualification.loopback_get(f"http://{fixture.address}/metrics",
                            accept="text/plain",limit=qualification.MAX_METRICS_BYTES,
                            token=qualification.TOKEN)
                except Exception as error:
                    errors.append(error)
                    break
        thread=threading.Thread(target=scrape_concurrently)
        thread.start()
        try:
            receipt=qualification.qualify_exporter_scrape_load((self.engine,self.gateway))
        finally:
            stop.set()
            thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        self.assertFalse(errors)
        self.assertEqual(receipt["requests"],64)
        for target in receipt["per_target"].values():
            self.assertEqual(target["distinct_scrape_ordinals"],32)
            self.assertGreaterEqual(target["all_fixture_scrapes_during_load"],32)
            self.assertGreaterEqual(target["last_scrape_ordinal"]-target["first_scrape_ordinal"],31)

    def test_duplicate_or_empty_targets_refuse_before_requests(self):
        for targets in ([],[self.engine,self.engine],[self.engine]*17):
            with self.assertRaisesRegex(ValueError,"invalid or duplicate"):
                qualification.qualify_exporter_scrape_load(targets)
        self.assertEqual(self.engine.scrapes,0)

    def test_cached_duplicate_scrape_response_is_not_qualification(self):
        repeated=self.engine._metrics(1)
        with patch.object(qualification,"loopback_get",return_value=repeated):
            with self.assertRaisesRegex(ValueError,"repeated or inconsistent"):
                qualification.qualify_exporter_scrape_load((self.engine,))

    def test_wrong_role_and_invalid_ordinal_refuse(self):
        good=self.engine._metrics(3)
        self.assertEqual(qualification.sample_ordinal(good,"engine"),3)
        self.assertEqual(qualification.sample_ordinal(self.gateway._metrics(4),"gateway"),4)
        for raw in (good+b'apexes_orders_submitted_total{result="accepted"} 300\n',
                    good.replace(b'accepted"} 300',b'accepted"} 301'),
                    good.replace(b'accepted"} 300',b'accepted"} 0'),
                    good.replace(b'accepted"} 300',b'accepted"} +300'),
                    good.replace(b'accepted"} 300',b'accepted"} 3e2'),
                    self.gateway._metrics(3)):
            with self.assertRaises(ValueError):
                qualification.sample_ordinal(raw,"engine")

    def test_latency_percentile_uses_nearest_rank_and_refuses_empty_samples(self):
        self.assertEqual(qualification.percentile([9, 1, 4, 2, 8], 50), 4)
        self.assertEqual(qualification.percentile([9, 1, 4, 2, 8], 95), 9)
        with self.assertRaisesRegex(ValueError, "without observations"):
            qualification.percentile([], 95)
        with self.assertRaisesRegex(ValueError, "must be in"):
            qualification.percentile([1, 2], 0)

    def test_concurrent_query_load_records_latency_and_scrape_progress(self):
        class Fixture:
            address = "engine-load-fixture"
            scrapes = 0

        fixture = Fixture()
        initial_scrapes = fixture.scrapes
        stop = threading.Event()

        def advance_scrapes():
            while not stop.is_set():
                fixture.scrapes += 1
                stop.wait(0.02)

        process = Mock()
        process.poll.return_value = None
        scraper = threading.Thread(target=advance_scrapes)
        scraper.start()
        try:
            with patch.object(qualification, "query", return_value=[{"value": [1, "1"]}]) as query:
                result = qualification.qualify_query_load(
                    "http://prometheus.invalid", (fixture,), process, None,
                    duration_seconds=0.15, workers=2, min_queries=5,
                    max_p95_ms=500, max_request_ms=1000, min_scrapes=2,
                )
        finally:
            stop.set()
            scraper.join(timeout=1)
        self.assertGreaterEqual(result["query_count"], 5)
        self.assertEqual(result["query_errors"], 0)
        recorded_scrapes = result["synthetic_feed_scrapes_during_load"][fixture.address]
        self.assertGreaterEqual(recorded_scrapes, 2)
        self.assertLessEqual(recorded_scrapes, fixture.scrapes - initial_scrapes)
        self.assertEqual(sum(result["query_counts_by_expression"].values()), result["query_count"])

    def test_concurrent_query_load_fails_closed_on_query_errors(self):
        class Fixture:
            address = "engine-failing-fixture"
            scrapes = 10

        process = Mock()
        process.poll.return_value = None
        with patch.object(qualification, "query", return_value=[]):
            with self.assertRaisesRegex(ValueError, "concurrent Prometheus queries failed"):
                qualification.qualify_query_load(
                    "http://prometheus.invalid", (Fixture(),), process, None,
                    duration_seconds=0.05, workers=1, min_queries=1,
                    max_p95_ms=500, max_request_ms=1000, min_scrapes=0,
                )

    def test_load_qualification_uses_fixed_query_budget_and_limits(self):
        self.assertEqual(qualification.LOAD_WORKERS, 8)
        self.assertEqual(qualification.LOAD_SECONDS, 5)
        self.assertGreaterEqual(len(qualification.LOAD_QUERIES), 5)
        self.assertLessEqual(qualification.LOAD_MAX_P95_MS, qualification.LOAD_MAX_REQUEST_MS)
        self.assertLessEqual(qualification.SCRAPE_LOAD_MAX_P95_MS, qualification.SCRAPE_LOAD_MAX_REQUEST_MS)

    def test_version_check_requires_the_pinned_prometheus_release(self):
        with tempfile.TemporaryDirectory() as temporary:
            binary = Path(temporary) / "prometheus"
            binary.write_text("#!/bin/sh\necho 'prometheus, version 3.16.0 (branch: HEAD)'\n")
            binary.chmod(0o700)
            qualification.version_check(binary)
            binary.write_text("#!/bin/sh\necho 'prometheus, version 3.15.0 (branch: HEAD)'\n")
            with self.assertRaisesRegex(ValueError, "unexpected Prometheus version"):
                qualification.version_check(binary)

    def test_configuration_is_loopback_only_and_uses_protected_jobs(self):
        config = qualification.prom_config(
            Path("/tmp/token"), Path("/tmp/rules.yml"),
            ["127.0.0.1:10001", "127.0.0.1:10002"], "127.0.0.1:10003")
        self.assertIn("job_name: apexes-engine", config)
        self.assertIn("job_name: apexes-gateway", config)
        self.assertIn('targets: ["127.0.0.1:10001", "127.0.0.1:10002"]', config)
        self.assertIn('targets: ["127.0.0.1:10003"]', config)
        self.assertIn("type: Bearer", config)
        self.assertIn("credentials_file", config)
        self.assertIn("scrape_interval: 1s", config)
        self.assertIn("evaluation_interval: 1s", config)


class RawLoopbackTransportTests(unittest.TestCase):
    """Real HTTP peers; no remote URL, proxy or redirect can receive a token."""

    def server(self, response):
        requests = []
        class Handler(socketserver.BaseRequestHandler):
            def handle(self):
                self.request.settimeout(2)
                raw = b""
                while b"\r\n\r\n" not in raw and len(raw)<8192:
                    chunk=self.request.recv(4096)
                    if not chunk:
                        return
                    raw+=chunk
                requests.append(raw)
                try:
                    self.request.sendall(response)
                except (BrokenPipeError,ConnectionResetError):
                    pass
        listener=socketserver.ThreadingTCPServer(("127.0.0.1",0),Handler)
        listener.daemon_threads=True
        thread=threading.Thread(target=listener.serve_forever,kwargs={"poll_interval":.01})
        thread.start()
        def close():
            listener.shutdown()
            listener.server_close()
            thread.join(timeout=2)
        self.addCleanup(close)
        return f"http://127.0.0.1:{listener.server_address[1]}", requests

    def get(self, base, **kwargs):
        return qualification.loopback_get(base+"/metrics",accept="text/plain",
                                           limit=32,**kwargs)

    def test_ignores_proxy_environment_and_does_not_forward_redirect(self):
        target,calls=self.server(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK")
        redirect,redirects=self.server(
            f"HTTP/1.1 302 Found\r\nLocation: {target}/metrics\r\nContent-Length: 0\r\n\r\n".encode())
        with patch.dict(os.environ,{"http_proxy":target,"HTTP_PROXY":target,
                                    "https_proxy":target,"no_proxy":"","NO_PROXY":""}):
            with self.assertRaisesRegex(ValueError,"HTTP status 302"):
                self.get(redirect,token=qualification.TOKEN)
            self.assertFalse(calls)
            self.assertEqual(len(redirects),1)
            self.assertIn(("Authorization: Bearer "+qualification.TOKEN).encode(),redirects[0])
            self.assertEqual(self.get(target),b"OK")
        self.assertEqual(len(calls),1)
        self.assertNotIn(b"Authorization:",calls[0])

    def test_nonlocal_or_ambiguous_endpoints_refuse_before_connect(self):
        for url in ("http://localhost:80/metrics","https://127.0.0.1:80/metrics",
                    "http://127.0.0.1/metrics","http://127.0.0.1:80@evil.test/metrics",
                    "http://127.0.0.1:80//other","http://127.0.0.1:80/metrics#x",
                    "http://127.0.0.2:80/metrics","http://[::1]:80/metrics",
                    "http://user@127.0.0.1:80/metrics","http://127.0.0.1:0/metrics"):
            with patch.object(qualification.http.client,"HTTPConnection") as connect:
                with self.assertRaises(ValueError):
                    qualification.loopback_get(url,accept="text/plain",limit=32)
                connect.assert_not_called()

    def test_payload_bound_content_length_chunked_and_eof_framing(self):
        for frame,expected in [
            (b"Content-Length: 2\r\n\r\nOK",b"OK"),
            (b"Transfer-Encoding: chunked\r\n\r\n2\r\nOK\r\n0\r\n\r\n",b"OK"),
            (b"Connection: close\r\n\r\nOK",b"OK"),
            (b"Content-Length: 33\r\n\r\n"+b"x"*33,None),
            (b"Content-Length: 3\r\n\r\nOK",None),
            (b"Transfer-Encoding: chunked\r\n\r\n21\r\n"+b"x"*33+b"\r\n0\r\n\r\n",None),
            (b"Connection: close\r\n\r\n"+b"x"*33,None),
            (b"Content-Length: 2\r\nContent-Length: 2\r\n\r\nOK",None),
            (b"Content-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\n",None),
            (b"Content-Length: 2\r\nContent-Encoding: gzip\r\n\r\nOK",None),
            (b"Transfer-Encoding: gzip\r\n\r\nOK",None),
            (b"Content-Length: -2\r\n\r\nOK",None),
        ]:
            with self.subTest(frame=frame):
                base,_=self.server(b"HTTP/1.1 200 OK\r\n"+frame)
                if expected is None:
                    with self.assertRaises(ValueError):
                        self.get(base)
                else:
                    self.assertEqual(self.get(base),expected)

    def test_status_refusal_and_malformed_http_have_no_partial_body(self):
        for response in (b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 6\r\n\r\nsecret",
                         b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\n\r\n",
                         b"NOT HTTP\r\n\r\n"):
            base,_=self.server(response)
            with self.assertRaises(ValueError) as refused:
                self.get(base)
            self.assertNotIn("secret",str(refused.exception))

    def test_socket_timeout_is_not_a_successful_response(self):
        with socket.socket() as server:
            server.bind(("127.0.0.1",0))
            server.listen(1)
            port=server.getsockname()[1]
            stopped=threading.Event()
            def stall():
                connection,_=server.accept()
                with connection:
                    stopped.wait(1)
            worker=threading.Thread(target=stall)
            worker.start()
            try:
                with self.assertRaises(TimeoutError):
                    qualification.loopback_get(f"http://127.0.0.1:{port}/metrics",
                        accept="text/plain",limit=32,timeout=.05)
            finally:
                stopped.set()
                worker.join(timeout=2)
            self.assertFalse(worker.is_alive())


class QueryHelperTests(unittest.TestCase):
    def test_http_json_uses_bounded_ci_request_timeout(self):
        with patch.object(qualification, "loopback_get", return_value=b"{}") as get:
            self.assertEqual(qualification.http_json("http://127.0.0.1:9090/api/v1/query"), {})
        self.assertEqual(get.call_args.kwargs["timeout"], qualification.REQUEST_TIMEOUT_SECONDS)
        self.assertEqual(get.call_args.kwargs["limit"], qualification.MAX_QUERY_BYTES)
        self.assertGreater(qualification.REQUEST_TIMEOUT_SECONDS, 2)

    def test_query_requires_successful_instant_vector(self):
        with patch.object(qualification, "http_json", return_value={
            "status": "success", "data": {"resultType": "vector", "result": []}
        }):
            self.assertEqual(qualification.query("http://127.0.0.1:1", "up"), [])
        with patch.object(qualification, "http_json", return_value={"status": "error"}):
            with self.assertRaisesRegex(ValueError, "query API"):
                qualification.query("http://127.0.0.1:1", "up")
        with patch.object(qualification, "http_json", return_value={
            "status": "success", "data": {"resultType": "matrix", "result": []}
        }):
            with self.assertRaisesRegex(ValueError, "instant vector"):
                qualification.query("http://127.0.0.1:1", "up")

    def test_instance_mapping_preserves_target_identity(self):
        values = [
            {"metric": {"instance": "engine-a"}, "value": [1, "2"]},
            {"metric": {"instance": "engine-b"}, "value": [1, "1"]},
        ]
        self.assertEqual(qualification.by_instance(values), {"engine-a": 2.0, "engine-b": 1.0})

    def test_wait_for_fails_if_prometheus_exits(self):
        process = Mock()
        process.poll.return_value = 2
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "prometheus.log"
            log.write_text("synthetic early exit")
            with self.assertRaisesRegex(RuntimeError, "exited early"):
                qualification.wait_for(lambda: None, process, log, timeout=0.1)


if __name__ == "__main__":
    unittest.main()
