"""Offline contract tests for the real-Prometheus dashboard query qualification."""
import hashlib
from pathlib import Path
import tempfile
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


class QueryHelperTests(unittest.TestCase):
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
