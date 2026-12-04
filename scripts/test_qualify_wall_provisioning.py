"""Synthetic API model and loopback transport checks."""
import copy
import http.server
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

import qualify_wall_provisioning as wall
import prepare_monitoring_dashboard as prepare


def encode(value):
    return json.dumps(value).encode()


def datasource():
    return {"uid": wall.DATASOURCE, "name": "Apexes Prometheus",
            "type": "prometheus", "access": "proxy", "url": "http://prometheus:9090",
            "isDefault": True, "readOnly": True, "basicAuth": False}


class Fixture:
    def __init__(self, engine):
        self.selected = wall.sources(engine)
        self.calls = []
        self.responses = {
            "/api/health": {"version": wall.VERSION, "database": "ok"},
            "/api/search": [{"uid": uid, "type": "dash-db"} for uid in wall.UIDS],
            "/api/datasources/uid/" + wall.DATASOURCE: datasource(),
        }
        for uid, (model, _) in self.selected.items():
            self.responses["/api/dashboards/uid/" + uid] = {
                "dashboard": copy.deepcopy(model),
                "meta": {"provisioned": True, "canSave": False},
            }
        self.anonymous_status = 401

    def get(self, path, *, authorized=True):
        self.calls.append((path, authorized))
        if not authorized and path != "/api/health":
            return self.anonymous_status, b"{}"
        return 200, encode(self.responses[path])


class Contracts(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.engine = Path(temp.name) / "engine.json"
        self.engine.write_bytes(encode(prepare.provision(json.loads(prepare.SOURCE.read_text()))))
        self.fixture = Fixture(self.engine)

    def qualify(self):
        return wall.qualify("127.0.0.1:12345", self.engine, get=self.fixture.get)

    def test_five_models_exact_and_seven_anonymous_refusals(self):
        result = self.qualify()
        self.assertEqual([d["uid"] for d in result["dashboards"]], list(wall.UIDS))
        self.assertEqual(result["anonymous_protected_routes_refused"], 7)
        self.assertEqual([d["panels"] for d in result["dashboards"][1:]], [7, 7, 7, 4])
        for key in ("browser_rendering_qualified", "live_datasource_qualified",
                    "production_access_qualified", "deployment_authorized"):
            self.assertIs(result[key], False)
        self.assertNotIn(wall.PASSWORD, json.dumps(result))

    def test_anonymous_success_refuses_qualification(self):
        self.fixture.anonymous_status = 200
        with self.assertRaisesRegex(ValueError, "anonymous"):
            self.qualify()

    def test_dashboard_selected_query_and_unknown_mapping(self):
        route = "/api/dashboards/uid/apexes-wall-execution"
        for field in ("expr", "instant", "legendFormat"):
            self.fixture = Fixture(self.engine)
            self.fixture.responses[route]["dashboard"]["panels"][0]["targets"][0][field] = "wrong"
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.qualify()
        self.fixture = Fixture(self.engine)
        self.fixture.responses[route]["dashboard"]["panels"][0]["fieldConfig"]["defaults"]["noValue"] = "HEALTHY"
        with self.assertRaises(ValueError):
            self.qualify()

    def test_additive_defaults_and_panel_order_allowed(self):
        model = self.fixture.responses["/api/dashboards/uid/apexes-wall-risk"]["dashboard"]
        model["panels"].reverse()
        model["panels"][0]["fieldConfig"]["defaults"]["newMigrationField"] = 1
        self.qualify()

    def test_duplicate_panel_ids_or_extra_panel_refused(self):
        route = "/api/dashboards/uid/apexes-wall-risk"
        for mutate in (lambda p: p.append(copy.deepcopy(p[0])),
                       lambda p: p[1].update(id=p[0]["id"])):
            self.fixture = Fixture(self.engine)
            mutate(self.fixture.responses[route]["dashboard"]["panels"])
            with self.assertRaises(ValueError):
                self.qualify()

    def test_wrong_metadata_and_dashboard_editability(self):
        route = "/api/dashboards/uid/apexes-wall-gateway"
        self.fixture.responses[route]["meta"]["provisioned"] = False
        with self.assertRaises(ValueError):
            self.qualify()
        self.fixture = Fixture(self.engine)
        self.fixture.responses[route]["dashboard"]["editable"] = True
        with self.assertRaises(ValueError):
            self.qualify()

    def test_datasource_contract(self):
        route = "/api/datasources/uid/" + wall.DATASOURCE
        for key, value in (("url", "http://wrong:9090"), ("readOnly", False),
                           ("isDefault", 1), ("basicAuth", True),
                           ("secureJsonFields", {"password": True})):
            self.fixture = Fixture(self.engine)
            self.fixture.responses[route][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.qualify()

    def test_version_search_and_digest(self):
        self.fixture.responses["/api/health"]["version"] = "wrong"
        with self.assertRaises(ValueError):
            self.qualify()
        with self.assertRaises(ValueError):
            wall.verify_search([{"uid": wall.UIDS[0], "type": "dash-db"}]*4)
        self.engine.write_text("{}")
        with self.assertRaises(ValueError):
            self.qualify()

    def test_readiness_deadline_and_transient_failure(self):
        now = [0.0]
        def sleep(delay):
            now[0] += delay
        def missing(*_, **__):
            raise OSError("fixture")
        with self.assertRaises(RuntimeError):
            wall.wait_ready(missing, clock=lambda: now[0], sleep=sleep)
        calls = []
        def delayed(path, **kwargs):
            calls.append(path)
            if len(calls) == 1:
                raise OSError("fixture")
            return self.fixture.get(path, **kwargs)
        now[0] = 0
        wall.wait_ready(delayed, clock=lambda: now[0], sleep=sleep)
        self.assertEqual(calls.count("/api/health"), 2)

    def test_strict_json_and_endpoint(self):
        for raw in (b'{"a":1,"a":2}', b'{"a":NaN}', b"{}", b"\xff"):
            if raw == b"{}":
                self.assertEqual(wall.parse(raw), {})
            else:
                with self.assertRaises(ValueError):
                    wall.parse(raw)
        for endpoint in ("localhost:3000", "127.0.0.1:0", "127.0.0.1:65536",
                         "192.0.2.1:3000", "127.0.0.1:3000/path"):
            with self.assertRaises(ValueError):
                wall.address(endpoint)


class Transport(unittest.TestCase):
    def test_actual_http_authorization_and_no_redirect(self):
        observed = []
        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass
            def do_GET(self):
                observed.append((self.path, self.headers.get("Authorization")))
                status = 200 if self.headers.get("Authorization") else 401
                self.send_response(status)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")
        with http.server.HTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
            thread.start()
            try:
                endpoint = f"127.0.0.1:{server.server_port}"
                self.assertEqual(wall.request(endpoint, "/api/search"), (200, b"{}"))
                self.assertEqual(wall.request(endpoint, "/api/search", authorized=False), (401, b"{}"))
                with self.assertRaises(ValueError):
                    wall.request(endpoint, "/api/admin/users")
            finally:
                server.shutdown()
                thread.join(timeout=2)
        self.assertEqual(len(observed), 2)
        self.assertTrue(observed[0][1].startswith("Basic "))
        self.assertIsNone(observed[1][1])

    def test_no_request_to_nonloopback(self):
        with patch.object(wall.http.client, "HTTPConnection") as connection:
            with self.assertRaises(ValueError):
                wall.request("example.invalid:3000", "/api/search")
            connection.assert_not_called()


if __name__ == "__main__":
    unittest.main()
