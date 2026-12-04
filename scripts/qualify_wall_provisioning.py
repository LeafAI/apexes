#!/usr/bin/env python3
"""Verify provisioned Grafana wall models via a selected synthetic loopback API."""
import argparse
import base64
import hashlib
import http.client
import json
from pathlib import Path
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
WALL = ROOT / "deploy/monitoring/wall"
UIDS = ("apexes-engine", "apexes-wall-execution", "apexes-wall-gateway", "apexes-wall-risk",
        "apexes-gateway-snapshot-work")
DATASOURCE = "apexes-prometheus"
VERSION = "13.3.2"
# These values are exclusively for the disposable CI instance.
USER = "admin"
PASSWORD = "ci-only-wall-fixture-not-a-deployment-secret"
MAX_BODY = 2 * 1024 * 1024
TIMEOUT = 3
DEADLINE = 60


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def invalid_constant(_):
    raise ValueError("nonfinite JSON constant")


def parse(raw):
    require(type(raw) is bytes and 0 < len(raw) <= MAX_BODY, "invalid response size")
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique, parse_constant=invalid_constant)


def address(value):
    require(type(value) is str and re.fullmatch(r"127\.0\.0\.1:[0-9]{1,5}", value),
            "expected IPv4 loopback endpoint")
    host, port = value.split(":")
    require(1 <= int(port) <= 65535, "invalid port")
    return host, int(port)


def request(endpoint, path, *, authorized=True):
    host, port = address(endpoint)
    require(path in ("/api/health", "/api/search", "/api/datasources/uid/" + DATASOURCE,
                     *("/api/dashboards/uid/" + uid for uid in UIDS)),
            "unexpected API route")
    headers = {"Accept": "application/json", "Connection": "close"}
    if authorized:
        token = base64.b64encode((USER + ":" + PASSWORD).encode("ascii")).decode("ascii")
        headers["Authorization"] = "Basic " + token
    connection = http.client.HTTPConnection(host, port, timeout=TIMEOUT)
    try:
        connection.request("GET", path, headers=headers)
        response = connection.getresponse()
        require(response.status in (200, 401, 403, 404, 503), "unexpected API status")
        raw = response.read(MAX_BODY + 1)
        require(len(raw) <= MAX_BODY, "API response exceeds bound")
        return response.status, raw
    finally:
        connection.close()


def checked(get, path):
    status, raw = get(path)
    require(status == 200, "authenticated API request refused")
    return parse(raw)


def read_model(path):
    raw = Path(path).read_bytes()
    model = parse(raw)
    require(type(model) is dict, "invalid selected dashboard model")
    return model, hashlib.sha256(raw).hexdigest()


def sources(engine):
    models = {}
    for uid, path in zip(UIDS, (engine, WALL / "execution.json", WALL / "gateway.json",
                                WALL / "risk.json", WALL / "snapshot-work.json"), strict=True):
        model, sha = read_model(path)
        require(model.get("uid") == uid and type(model.get("panels")) is list,
                "invalid selected dashboard identity")
        models[uid] = (model, sha)
    return models


def verify_health(value):
    require(type(value) is dict and value.get("version") == VERSION and
            value.get("database") == "ok", "unexpected Grafana health/version")


def verify_search(value):
    require(type(value) is list and len(value) == len(UIDS), "unexpected dashboard search results")
    require(all(type(item) is dict and item.get("type") == "dash-db" and
                type(item.get("uid")) is str for item in value), "unexpected search item")
    require({item["uid"] for item in value} == set(UIDS), "dashboard search identity mismatch")


def verify_datasource(value):
    require(type(value) is dict, "invalid datasource")
    selected = {
        "uid": DATASOURCE, "name": "Apexes Prometheus", "type": "prometheus",
        "access": "proxy", "url": "http://prometheus:9090", "isDefault": True,
        "readOnly": True,
    }
    for key, expected in selected.items():
        require(type(value.get(key)) is type(expected) and value[key] == expected,
                "provisioned datasource mismatch")
    require(not value.get("basicAuth") and not value.get("secureJsonFields"),
            "unexpected datasource authentication")
    return selected


def panel_contract(panel):
    require(type(panel) is dict, "invalid panel")
    selected = {}
    for key in ("id", "title", "type", "description", "gridPos", "datasource"):
        if key in panel:
            selected[key] = panel[key]
    targets = panel.get("targets", [])
    require(type(targets) is list, "invalid panel targets")
    selected["targets"] = [
        {key: target[key] for key in ("refId", "expr", "instant", "range",
                                      "legendFormat", "datasource") if key in target}
        for target in targets
    ]
    # Verify the behavior-bearing field configuration, but not Grafana
    # migration-only defaults or arbitrary plugin metadata.
    defaults = panel.get("fieldConfig", {}).get("defaults", {})
    selected["defaults"] = {
        key: defaults[key] for key in ("noValue", "mappings", "unit") if key in defaults
    }
    custom = defaults.get("custom", {})
    if "spanNulls" in custom:
        selected["spanNulls"] = custom["spanNulls"]
    return selected


def subset(actual, expected):
    """Ignore only additive migration defaults, not altered selected values."""
    if type(expected) is dict:
        return type(actual) is dict and all(key in actual and subset(actual[key], value)
                                           for key, value in expected.items())
    if type(expected) is list:
        return type(actual) is list and len(actual) == len(expected) and all(
            subset(a, b) for a, b in zip(actual, expected))
    return type(actual) is type(expected) and actual == expected


def verify_dashboard(uid, selected, value):
    require(type(value) is dict and type(value.get("dashboard")) is dict and
            type(value.get("meta")) is dict, "invalid dashboard API model")
    dashboard, meta = value["dashboard"], value["meta"]
    require(dashboard.get("uid") == uid and dashboard.get("title") == selected["title"],
            "provisioned dashboard identity mismatch")
    require(meta.get("provisioned") is True and type(meta.get("canSave")) is bool,
            "dashboard provisioning metadata missing")
    for key in ("refresh", "time", "editable"):
        if key in selected:
            require(subset(dashboard.get(key), selected[key]), "dashboard behavior mismatch")
    require(type(dashboard.get("panels")) is list and
            len(dashboard["panels"]) == len(selected["panels"]), "dashboard panel count mismatch")
    # Grafana may reorder panels; the exact unique ID set is authoritative.
    actual = {p["id"]: p for p in dashboard["panels"]}
    expected = {p["id"]: p for p in selected["panels"]}
    require(len(actual) == len(dashboard["panels"]) and len(expected) == len(selected["panels"])
            and set(actual) == set(expected), "dashboard panel identity mismatch")
    for key, panel in expected.items():
        require(subset(panel_contract(actual[key]), panel_contract(panel)),
                "dashboard selected panel contract mismatch")
    return {"uid": uid, "panels": len(actual), "provisioned": True,
            "editable": dashboard.get("editable"), "can_save_reported": meta["canSave"]}


def wait_ready(get, *, clock=time.monotonic, sleep=time.sleep):
    deadline = clock() + DEADLINE
    while clock() < deadline:
        try:
            status, raw = get("/api/health", authorized=False)
        except (OSError, http.client.HTTPException):
            sleep(0.25)
            continue
        if status == 200:
            verify_health(parse(raw))
            # Dashboard provisioning can finish after database health.
            status, raw = get("/api/search")
            if status == 200:
                value = parse(raw)
                if type(value) is list and len(value) == len(UIDS):
                    verify_search(value)
                    return
        sleep(0.25)
    raise RuntimeError("Grafana fixture provisioning did not become ready")


def qualify(endpoint, engine, *, get=None):
    address(endpoint)
    selected = sources(engine)
    if get is None:
        def get(path, *, authorized=True):
            return request(endpoint, path, authorized=authorized)
    wait_ready(get)
    verify_health(checked(get, "/api/health"))
    verify_search(checked(get, "/api/search"))
    protected = ["/api/search", "/api/datasources/uid/" + DATASOURCE,
                 *("/api/dashboards/uid/" + uid for uid in UIDS)]
    for route in protected:
        status, _ = get(route, authorized=False)
        require(status in (401, 403), "anonymous protected API access not refused")
    datasource = verify_datasource(checked(get, "/api/datasources/uid/" + DATASOURCE))
    dashboards = []
    for uid, (model, sha) in selected.items():
        result = verify_dashboard(uid, model, checked(get, "/api/dashboards/uid/" + uid))
        dashboards.append({**result, "selected_source_sha256": sha})
    return {
        "schema_version": 1, "kind": "synthetic_grafana_wall_provisioning",
        "grafana_version": VERSION, "anonymous_protected_routes_refused": len(protected),
        "datasource": datasource, "dashboards": dashboards,
        "synthetic_instance": True, "browser_rendering_qualified": False,
        "live_datasource_qualified": False, "production_access_qualified": False,
        "deployment_authorized": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--engine-dashboard", required=True, type=Path)
    args = parser.parse_args()
    try:
        result = qualify(args.endpoint, args.engine_dashboard)
    except (ValueError, OSError, RuntimeError, KeyError, TypeError, RecursionError,
            http.client.HTTPException):
        print("Synthetic Grafana provisioning qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
