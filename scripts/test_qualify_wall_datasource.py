"""Regression checks for the synthetic Grafana/Prometheus qualification."""
import copy
import hashlib
import http.server
import json
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.parse import parse_qs, urlsplit

import qualify_wall_datasource as query
import qualify_wall_provisioning as wall
import prepare_monitoring_dashboard as prepare
from test_qualify_wall_provisioning import Fixture

AT = 1_800_000_000


def vector(case, at=AT):
    result = []
    for instance, value in case.expected:
        labels = {"__name__": case.metric, "job": case.job, "instance": instance}
        if case.family is not None:
            labels["family"] = case.family
        result.append({"metric": labels, "value": [at, str(value)]})
    return {"status": "success", "data": {"resultType": "vector", "result": result}}


def encode(value):
    return json.dumps(value).encode()


class VectorTests(unittest.TestCase):
    def test_all_selected_series_and_exact_values(self):
        for case in query.CASES:
            with self.subTest(metric=case.metric):
                result = vector(case)
                result["data"]["result"].reverse()
                self.assertEqual(query.verify_vector(encode(result), case, AT),
                                 dict(sorted(case.expected)))

    def test_promql_derived_metric_may_omit_name(self):
        case = query.CASES[-1]
        result = vector(case)
        del result["data"]["result"][0]["metric"]["__name__"]
        self.assertEqual(query.verify_vector(encode(result), case, AT),
                         dict(case.expected))

    def test_absence_and_zero_are_not_interchangeable(self):
        case = query.CASES[2]
        result = vector(case)
        rows = result["data"]["result"]
        rows.append({"metric": {"job": case.job, "instance": "engine-down"},
                     "value": [AT, "0"]})
        with self.assertRaises(ValueError):
            query.verify_vector(encode(result), case, AT)
        del rows[-1]
        del rows[0]
        with self.assertRaises(ValueError):
            query.verify_vector(encode(result), case, AT)

    def test_feed_unknown_cannot_be_replaced_with_degraded_or_healthy(self):
        case = query.CASES[0]
        for replacement in ("1", "2"):
            result = vector(case)
            result["data"]["result"][2]["value"][1] = replacement
            with self.subTest(value=replacement), self.assertRaises(ValueError):
                query.verify_vector(encode(result), case, AT)

    def test_invalid_cache_ratio_must_not_be_clipped_or_zero_filled(self):
        case = query.CASES[-1]
        for replacement in ("0", "100"):
            result = vector(case)
            result["data"]["result"].append({
                "metric": {"job": case.job, "instance": "gateway-degraded"},
                "value": [AT, replacement],
            })
            with self.subTest(value=replacement), self.assertRaises(ValueError):
                query.verify_vector(encode(result), case, AT)

    def test_duplicate_series_and_wrong_labels_refused(self):
        case = query.CASES[3]
        for replacement in (
            {"job": "wrong"}, {"family": "wrong"},
            {"instance": "engine-down"}, {"account": "unexpected"},
            {"__name__": "other_metric"},
        ):
            result = vector(case)
            result["data"]["result"][0]["metric"].update(replacement)
            with self.subTest(labels=replacement), self.assertRaises(ValueError):
                query.verify_vector(encode(result), case, AT)
        result = vector(case)
        result["data"]["result"].append(copy.deepcopy(result["data"]["result"][0]))
        with self.assertRaises(ValueError):
            query.verify_vector(encode(result), case, AT)

    def test_sample_timestamp_must_match_explicit_query_instant(self):
        case = query.CASES[0]
        for stamp in (AT-1, AT+1, str(AT), True, float("inf")):
            result = vector(case)
            result["data"]["result"][0]["value"][0] = stamp
            with self.subTest(stamp=stamp), self.assertRaises(ValueError):
                query.verify_vector(encode(result), case, AT)

    def test_nonfinite_and_noncanonical_values_refused(self):
        case = query.CASES[0]
        for sample in ("NaN", "+Inf", "-Inf", " 2", "02", "2_", "", 2, True, "2" * 65):
            result = vector(case)
            result["data"]["result"][0]["value"][1] = sample
            with self.subTest(sample=sample), self.assertRaises(ValueError):
                query.verify_vector(encode(result), case, AT)
        result = vector(case)
        result["data"]["result"][0]["value"][1] = "2.0"
        self.assertEqual(query.verify_vector(encode(result), case, AT),
                         dict(case.expected))

    def test_nonvector_partial_and_qualified_responses_refused(self):
        case = query.CASES[0]
        for mutate in (
            lambda result: result.update(status="error"),
            lambda result: result.update(warnings=["warning"]),
            lambda result: result.update(infos=["info"]),
            lambda result: result["data"].update(resultType="matrix"),
            lambda result: result["data"].update(result=[]),
            lambda result: result["data"]["result"][0].update(extra="field"),
        ):
            result = vector(case)
            mutate(result)
            with self.assertRaises(ValueError):
                query.verify_vector(encode(result), case, AT)


class QualificationTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.engine = Path(temp.name) / "engine.json"
        self.engine.write_bytes(prepare.prepare(json.loads(prepare.SOURCE.read_text())))
        self.fixture = Fixture(self.engine)
        self.now = 0.0
        self.expressions = {
            expression: case for case, expression, _ in
            query.selected_targets(self.engine, self.fixture.get)
        }
        self.calls = []
        self.anonymous_status = 401

    def proxy(self, expression, at, *, authorized=True):
        self.calls.append((expression, at, authorized))
        if not authorized:
            return self.anonymous_status, b"{}"
        return 200, encode(vector(self.expressions[expression], at))

    def sleep(self, seconds):
        self.now += seconds

    def qualify(self, proxy=None):
        return query.qualify("127.0.0.1:12345", self.engine, get=self.fixture.get,
                             proxy=proxy or self.proxy, clock=lambda: self.now,
                             sleep=self.sleep, wall_clock=lambda: AT + self.now)

    def test_receipt_binds_models_queries_and_all_expected_values(self):
        result = self.qualify()
        self.assertEqual(result["evaluation_unix_seconds"], AT)
        self.assertEqual(len(result["authenticated_queries"]), len(query.CASES))
        self.assertEqual(len(self.calls), len(query.CASES) + 1)
        self.assertTrue(result["anonymous_proxy_refused"])
        for key in ("live_datasource_qualified", "browser_rendering_qualified",
                    "production_access_qualified", "deployment_authorized"):
            self.assertIs(result[key], False)
        self.assertEqual(result["wall_rules_sha256"],
                         hashlib.sha256((wall.WALL / "rules.yml").read_bytes()).hexdigest())
        for row, case in zip(result["authenticated_queries"], query.CASES, strict=True):
            self.assertEqual(row["values"], dict(case.expected))
            expression = next(expr for expr, item in self.expressions.items() if item == case)
            self.assertEqual(row["expression_sha256"],
                             hashlib.sha256(expression.encode()).hexdigest())
            self.assertEqual(row["dashboard_sha256"], self.fixture.selected[case.dashboard][1])
        self.assertNotIn(wall.PASSWORD, json.dumps(result))

    def test_anonymous_success_refuses_before_authenticated_queries(self):
        self.anonymous_status = 200
        with self.assertRaisesRegex(ValueError, "anonymous"):
            self.qualify()
        self.assertEqual(len(self.calls), 1)

    def test_changed_provisioned_expression_refused_before_query(self):
        route = "/api/dashboards/uid/apexes-wall-risk"
        self.fixture.responses[route]["dashboard"]["panels"][0]["targets"][0]["expr"] = "vector(0)"
        with self.assertRaises(ValueError):
            self.qualify()
        self.assertEqual(self.calls, [])

    def test_invalid_provisioned_datasource_refused(self):
        route = "/api/datasources/uid/" + wall.DATASOURCE
        self.fixture.responses[route]["url"] = "http://elsewhere:9090"
        with self.assertRaises(ValueError):
            self.qualify()
        self.assertEqual(self.calls, [])

    def test_retry_restarts_the_entire_same_instant_selection(self):
        attempts = []
        def delayed(expression, at, *, authorized=True):
            if not authorized:
                return 401, b"{}"
            attempts.append((expression, at))
            # Last result is unavailable at the initial evaluation time.
            if self.now < 1 and self.expressions[expression] == query.CASES[-1]:
                return 503, b"{}"
            return self.proxy(expression, at)
        result = self.qualify(delayed)
        self.assertEqual(result["evaluation_unix_seconds"], AT+1)
        self.assertEqual(len(attempts), len(query.CASES)*3)
        self.assertEqual({at for _, at in attempts[-len(query.CASES):]}, {AT+1})

    def test_missing_series_never_qualifies_and_has_a_deadline(self):
        def unavailable(expression, at, *, authorized=True):
            if not authorized:
                return 403, b"{}"
            result = vector(self.expressions[expression], at)
            result["data"]["result"].pop()
            return 200, encode(result)
        with self.assertRaisesRegex(RuntimeError, "deadline"):
            self.qualify(unavailable)
        self.assertGreaterEqual(self.now, query.DEADLINE)

    def test_proxy_rejects_nonloopback_and_invalid_time(self):
        for endpoint in ("example.com:3000", "127.0.0.1:0", "http://127.0.0.1:3000"):
            with self.subTest(endpoint=endpoint), self.assertRaises(ValueError):
                query.proxy_request(endpoint, "vector(1)", AT)
        with self.assertRaises(ValueError):
            query.proxy_request("127.0.0.1:3000", "vector(1)", True)


class TransportTests(unittest.TestCase):
    def test_exact_read_only_proxy_path_and_fixture_auth(self):
        captured = []
        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                captured.append((self.path, self.headers.get("Authorization")))
                self.send_response(200 if self.headers.get("Authorization") else 401)
                self.end_headers()
                self.wfile.write(b"{}")

            def log_message(self, *_):
                pass
        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                endpoint = "127.0.0.1:" + str(server.server_address[1])
                expression = 'metric{job="engine"} and (vector(1) > 0)'
                self.assertEqual(query.proxy_request(endpoint, expression, AT)[0], 200)
                self.assertEqual(query.proxy_request(endpoint, expression, AT,
                                                     authorized=False)[0], 401)
            finally:
                server.shutdown()
                thread.join(3)
        self.assertEqual(len(captured), 2)
        for raw_path, _ in captured:
            path = urlsplit(raw_path)
            self.assertEqual(path.path, query.PROXY)
            self.assertEqual(parse_qs(path.query), {"query": [expression], "time": [str(AT)]})
        self.assertTrue(captured[0][1].startswith("Basic "))
        self.assertIsNone(captured[1][1])


if __name__ == "__main__":
    unittest.main()
