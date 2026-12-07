"""Contract and HTTP integration tests for live Grafana dashboard provisioning."""
import copy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
import unittest
from urllib.error import HTTPError, URLError
from unittest import mock

import qualify_monitoring_grafana as qualification


class GrafanaApiFixture:
    def __init__(self, *, authentication_required=True):
        self.authentication_required = authentication_required
        self.password = "fixture-password"
        self.sources = qualification.read_dashboard_sources()
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                authorization = self.headers.get("Authorization")
                expected = "Basic " + __import__("base64").b64encode(
                    f"admin:{fixture.password}".encode()
                ).decode()
                if fixture.authentication_required and authorization != expected:
                    self.send_response(401)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if self.path == "/api/health":
                    body = {"database": "ok", "version": "13.3.2", "commit": "fixture"}
                elif self.path == "/api/datasources":
                    body = [{
                        "name": "Apexes Prometheus", "type": "prometheus",
                        "uid": qualification.DATASOURCE_UID,
                        "url": "http://prometheus:9090", "access": "proxy",
                        "isDefault": True, "readOnly": True,
                    }]
                elif self.path == "/api/search":
                    body = [{"uid": uid, "title": source["title"], "type": "dash-db"}
                            for uid, source in fixture.sources.items()]
                elif self.path.startswith("/api/dashboards/uid/"):
                    uid = self.path.rsplit("/", 1)[-1]
                    if uid not in fixture.sources:
                        self.send_error(404)
                        return
                    dashboard = fixture._provision(fixture.sources[uid])
                    if uid == "apexes-engine":
                        dashboard["editable"] = True
                    body = {"dashboard": dashboard, "meta": {"folderTitle": "Apexes"}}
                else:
                    self.send_error(404)
                    return
                encoded = json.dumps(body).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def log_message(self, *_args):
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    @staticmethod
    def _provision(value):
        if isinstance(value, dict):
            result = {key: GrafanaApiFixture._provision(item)
                      for key, item in value.items() if key != "__inputs"}
            if "uid" in result and "panels" in result:
                result["editable"] = False
            if "datasource" in result and isinstance(result["datasource"], dict):
                result["datasource"]["uid"] = qualification.DATASOURCE_UID
            return result
        if isinstance(value, list):
            return [GrafanaApiFixture._provision(item) for item in value]
        if value == "${DS_PROMETHEUS}":
            return qualification.DATASOURCE_UID
        return value

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


class GrafanaContractTests(unittest.TestCase):
    def test_health_requires_the_pinned_version_and_ready_database(self):
        self.assertEqual(qualification.validate_health({"database": "ok", "version": "13.3.2"}),
                         "13.3.2")
        for value in (
            {"database": "starting", "version": "13.3.2"},
            {"database": "ok", "version": "13.2.0"},
            {"database": "ok", "version": 13.3},
        ):
            with self.subTest(value=value), self.assertRaises(ValueError):
                qualification.validate_health(value)

    def test_only_the_exact_protected_default_prometheus_datasource_is_accepted(self):
        source = {
            "name": "Apexes Prometheus", "type": "prometheus",
            "uid": qualification.DATASOURCE_UID, "url": "http://prometheus:9090",
            "access": "proxy", "isDefault": True, "readOnly": True,
        }
        self.assertEqual(qualification.validate_datasources([source])["uid"],
                         qualification.DATASOURCE_UID)
        for field, value in (("url", "http://public.example"),
                             ("isDefault", False), ("readOnly", False),
                             ("type", "loki"), ("uid", "wrong")):
            changed = dict(source)
            changed[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                qualification.validate_datasources([changed])
        with self.assertRaisesRegex(ValueError, "exactly one"):
            qualification.validate_datasources([source, source])
        with self.assertRaisesRegex(ValueError, "malformed"):
            qualification.validate_datasources([None])

    def test_search_requires_exactly_the_repository_dashboard_uids_and_titles(self):
        sources = qualification.read_dashboard_sources()
        search = [{"uid": uid, "title": item["title"], "type": "dash-db"}
                  for uid, item in sources.items()]
        self.assertEqual(len(qualification.validate_search(search, sources)), 5)
        with self.assertRaisesRegex(ValueError, "UID set"):
            qualification.validate_search(search[:-1], sources)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            qualification.validate_search(search + [search[0]], sources)
        wrong_title = [dict(item) for item in search]
        wrong_title[0]["title"] = "Other dashboard"
        with self.assertRaisesRegex(ValueError, "title differs"):
            qualification.validate_search(wrong_title, sources)
        with self.assertRaisesRegex(ValueError, "malformed entries"):
            qualification.validate_search(search + [None], sources)

    def test_dashboard_api_must_preserve_read_only_grid_and_panel_contract(self):
        source = {
            "uid": "fixture-wall", "title": "Fixture wall", "refresh": "15s",
            "time": {"from": "now-30m", "to": "now"},
            "panels": [{
                "id": 1, "title": "Feed state", "type": "stat",
                "gridPos": {"x": 0, "y": 0, "w": 12, "h": 4},
                "datasource": {"type": "prometheus", "uid": qualification.DATASOURCE_UID},
                "targets": [{"expr": "up", "datasource": {
                    "type": "prometheus", "uid": qualification.DATASOURCE_UID,
                }}],
            }],
        }
        payload = {"dashboard": copy.deepcopy(source)}
        payload["dashboard"]["editable"] = False
        result = qualification.validate_dashboard("fixture-wall", payload, source)
        self.assertTrue(result["grid_no_overlap"])
        self.assertEqual(result["query_target_count"], 1)

        mutations = [
            lambda d: d.update(editable=True),
            lambda d: d.update(refresh="5s"),
            lambda d: d["panels"][0]["targets"].clear(),
            lambda d: d["panels"][0]["datasource"].update(uid="wrong"),
            lambda d: d["panels"][0]["gridPos"].update(x=20, w=8),
        ]
        mutations.extend([
            lambda d: d["panels"][0]["targets"][0].update(expr="vector(0)"),
            lambda d: d["panels"][0]["targets"][0].update(refId="B"),
            lambda d: d["panels"][0]["gridPos"].update(y=1),
        ])
        for mutate in mutations:
            changed = copy.deepcopy(payload)
            mutate(changed["dashboard"])
            with self.assertRaises(ValueError):
                qualification.validate_dashboard("fixture-wall", changed, source)

    def test_grid_overlap_and_invalid_dimensions_are_refused(self):
        first = {"id": 1, "gridPos": {"x": 0, "y": 0, "w": 13, "h": 4}}
        second = {"id": 2, "gridPos": {"x": 12, "y": 2, "w": 12, "h": 4}}
        with self.assertRaisesRegex(ValueError, "overlap"):
            qualification._no_overlap([first, second], "fixture")
        second["gridPos"] = {"x": 13, "y": 0, "w": 12, "h": 4}
        with self.assertRaisesRegex(ValueError, "24-column"):
            qualification._no_overlap([first, second], "fixture")

    def test_dashboard_source_rejects_oversized_and_duplicate_json(self):
        with mock.patch.object(
            Path, "read_bytes", return_value=b'{"uid":"x","uid":"y"}'
        ):
            with self.assertRaisesRegex(ValueError, "duplicate JSON field"):
                qualification.read_dashboard_sources()
        with mock.patch.object(
            Path, "read_bytes", return_value=b"x" * (qualification.MAX_DASHBOARD_SOURCE_BYTES + 1)
        ):
            with self.assertRaisesRegex(ValueError, "byte bound"):
                qualification.read_dashboard_sources()

    def test_timeout_and_deadline_are_bounded(self):
        fixture = GrafanaApiFixture()
        self.addCleanup(fixture.close)
        with self.assertRaisesRegex(ValueError, "outside its bound"):
            qualification.qualify(fixture.url, fixture.password, timeout=11)
        with self.assertRaisesRegex(ValueError, "outside its bound"):
            qualification.qualify(fixture.url, fixture.password, deadline=181)

    def test_only_explicit_loopback_http_urls_are_allowed(self):
        for url in ("https://127.0.0.1:3000", "http://example.com:3000",
                    "http://127.0.0.1", "http://admin:password@127.0.0.1:3000",
                    "http://127.0.0.1:3000/path?token=secret",
                    "http://127.0.0.1:3000/path"):
            with self.subTest(url=url):
                self.assertFalse(qualification.is_loopback_url(url))
        self.assertTrue(qualification.is_loopback_url("http://127.0.0.1:3000"))
        self.assertTrue(qualification.is_loopback_url("http://localhost:3000"))


class GrafanaHttpIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.fixture = GrafanaApiFixture()
        self.addCleanup(self.fixture.close)

    def test_full_api_qualification_checks_all_five_provisioned_dashboards(self):
        receipt = qualification.qualify(self.fixture.url, self.fixture.password,
                                         timeout=1, deadline=3)
        self.assertEqual(receipt["grafana_version"], "13.3.2")
        self.assertEqual(receipt["grafana_image"], qualification.GRAFANA_IMAGE)
        self.assertEqual(set(receipt["dashboard_sha256"]), set(qualification.DASHBOARDS))
        self.assertEqual(set(receipt["provisioning_sha256"]), set(qualification.PROVISIONING_FILES))
        self.assertEqual(receipt["dashboard_count"], 5)
        self.assertEqual(receipt["datasource"]["uid"], qualification.DATASOURCE_UID)
        self.assertTrue(receipt["authentication_required"])
        self.assertTrue(receipt["wall_dashboards_read_only"])
        self.assertTrue(receipt["datasource_read_only"])
        engine = next(item for item in receipt["dashboards"] if item["uid"] == "apexes-engine")
        self.assertTrue(engine["editable"])
        self.assertIs(receipt["synthetic_only"], True)
        self.assertIs(receipt["production_qualified"], False)
        self.assertGreater(receipt["panel_count"], 0)
        self.assertGreater(receipt["query_target_count"], 0)

    def test_dashboard_timeout_is_retried_during_provisioning(self):
        original = qualification._request_json
        uid = next(iter(self.fixture.sources))
        attempts = 0

        def request(base_url, path, password, timeout=qualification.DEFAULT_TIMEOUT_SECONDS):
            nonlocal attempts
            if path == f"/api/dashboards/uid/{uid}" and attempts == 0:
                attempts += 1
                raise URLError("timed out")
            return original(base_url, path, password, timeout)

        with mock.patch.object(qualification, "_request_json", side_effect=request), \
                mock.patch.object(qualification.time, "sleep"):
            receipt = qualification.qualify(
                self.fixture.url, self.fixture.password, timeout=1, deadline=3
            )
        self.assertEqual(attempts, 1)
        self.assertEqual(receipt["dashboard_count"], 5)

    def test_dashboard_authorization_failure_is_not_retried(self):
        original = qualification._request_json
        unauthorized = 0

        def request(base_url, path, password, timeout=qualification.DEFAULT_TIMEOUT_SECONDS):
            nonlocal unauthorized
            if path == "/api/datasources":
                unauthorized += 1
                raise HTTPError(base_url + path, 401, "unauthorized", None, None)
            return original(base_url, path, password, timeout)

        with mock.patch.object(qualification, "_request_json", side_effect=request):
            with self.assertRaises(HTTPError) as raised:
                qualification.qualify(
                    self.fixture.url, self.fixture.password, timeout=1, deadline=3
                )
        raised.exception.close()
        self.assertEqual(unauthorized, 1)

    def test_qualification_fails_closed_when_grafana_allows_anonymous_dashboard_api(self):
        self.fixture.close()
        self.fixture = GrafanaApiFixture(authentication_required=False)
        with self.assertRaisesRegex(ValueError, "did not enforce authentication"):
            qualification.qualify(self.fixture.url, self.fixture.password,
                                  timeout=1, deadline=3)


if __name__ == "__main__":
    unittest.main()
