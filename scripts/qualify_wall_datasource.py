#!/usr/bin/env python3
"""Qualify selected provisioned wall queries through a disposable Grafana proxy.

The fixture uses synthetic recording rules and the actual wall rules. This is
a read-only, authenticated API test; it never queries a production datasource.
"""
import argparse
import base64
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import hashlib
import http.client
import json
import math
from pathlib import Path
import re
import sys
import time
from urllib.parse import urlencode

import qualify_wall_provisioning as wall

FIXTURE = wall.WALL / "qualification"
PROMETHEUS_VERSION = "3.16.0"
PROXY = "/api/datasources/proxy/uid/" + wall.DATASOURCE + "/api/v1/query"
DEADLINE = 75
MAX_EXPRESSION = 2048
MAX_SERIES = 16


@dataclass(frozen=True)
class Case:
    dashboard: str
    panel: int
    ref: str
    metric: str
    job: str
    expected: tuple
    family: str | None = None


# Exact series identities, not just counts or positive sample values. The
# down and missing instances must not be silently represented as healthy.
CASES = (
    Case("apexes-wall-execution", 1, "A", "apexes_wall:engine_feed_state",
         "apexes-engine", (("engine-healthy", 2), ("engine-degraded", 1),
                           ("engine-down", 0), ("engine-missing", 0))),
    Case("apexes-wall-gateway", 1, "A", "apexes_wall:gateway_feed_state",
         "apexes-gateway", (("gateway-healthy", 2), ("gateway-degraded", 1),
                            ("gateway-down", 0), ("gateway-missing", 0))),
    Case("apexes-wall-risk", 1, "A", "apexes_kill_switch_engaged",
         "apexes-engine", (("engine-healthy", 0), ("engine-degraded", 1))),
    Case("apexes-wall-risk", 2, "A", "apexes_stream_connected",
         "apexes-engine", (("engine-healthy", 1), ("engine-degraded", 0)), "market"),
    Case("apexes-wall-risk", 3, "A", "apexes_unflattened_positions",
         "apexes-engine", (("engine-healthy", 0), ("engine-degraded", 2))),
    Case("apexes-wall-gateway", 6, "A", "apexes_wall:gateway_cache_book_percent",
         "apexes-gateway", (("gateway-healthy", 20), ("gateway-degraded", 100))),
    Case("apexes-wall-gateway", 6, "B", "apexes_wall:gateway_cache_level_percent",
         "apexes-gateway", (("gateway-healthy", 10),)),
)


def require(condition, message):
    wall.require(condition, message)


def selected_targets(engine, get):
    """Bind exact target expressions to the provisioned dashboard models."""
    selected = wall.sources(engine)
    wall.verify_datasource(wall.checked(get, "/api/datasources/uid/" + wall.DATASOURCE))
    verified = {}
    for uid in dict.fromkeys(case.dashboard for case in CASES):
        source, sha = selected[uid]
        actual = wall.checked(get, "/api/dashboards/uid/" + uid)
        wall.verify_dashboard(uid, source, actual)
        verified[uid] = (actual["dashboard"], sha)
    targets = []
    for case in CASES:
        model, sha = verified[case.dashboard]
        panels = [panel for panel in model["panels"] if panel["id"] == case.panel]
        require(len(panels) == 1, "selected panel identity mismatch")
        panel = panels[0]
        targets_found = [target for target in panel["targets"] if target["refId"] == case.ref]
        require(len(targets_found) == 1, "selected target identity mismatch")
        target = targets_found[0]
        expression = target.get("expr")
        require(type(expression) is str and 0 < len(expression.encode("utf-8")) <= MAX_EXPRESSION
                and "$" not in expression and case.metric in expression,
                "invalid selected query expression")
        require(target.get("datasource", panel.get("datasource")) ==
                {"type": "prometheus", "uid": wall.DATASOURCE},
                "selected target datasource mismatch")
        targets.append((case, expression, sha))
    return targets


def proxy_request(endpoint, expression, observed_at, *, authorized=True):
    host, port = wall.address(endpoint)
    require(type(expression) is str and 0 < len(expression.encode("utf-8")) <= MAX_EXPRESSION,
            "invalid query length")
    require(type(observed_at) is int and 0 < observed_at <= 4_102_444_800,
            "invalid evaluation timestamp")
    # The path and datasource UID are fixed. No caller-supplied URL, redirect,
    # arbitrary request method, deployment credential or query destination.
    path = PROXY + "?" + urlencode({"query": expression, "time": observed_at})
    headers = {"Accept": "application/json", "Connection": "close"}
    if authorized:
        token = base64.b64encode((wall.USER + ":" + wall.PASSWORD).encode("ascii")).decode("ascii")
        headers["Authorization"] = "Basic " + token
    connection = http.client.HTTPConnection(host, port, timeout=wall.TIMEOUT)
    try:
        connection.request("GET", path, headers=headers)
        response = connection.getresponse()
        require(response.status in (200, 401, 403, 404, 502, 503), "unexpected proxy status")
        raw = response.read(wall.MAX_BODY + 1)
        require(len(raw) <= wall.MAX_BODY, "proxy response exceeds bound")
        return response.status, raw
    finally:
        connection.close()


def exact_number(value):
    require(type(value) is str and len(value) <= 64
            and re.fullmatch(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?", value),
            "invalid sample value")
    try:
        parsed = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("invalid sample decimal") from exc
    require(parsed.is_finite(), "nonfinite sample")
    return parsed


def verify_vector(raw, case, observed_at):
    value = wall.parse(raw)
    require(type(value) is dict and value.get("status") == "success"
            and not value.get("warnings") and not value.get("infos"),
            "unsuccessful or qualified proxy result")
    data = value.get("data")
    require(type(data) is dict and data.get("resultType") == "vector",
            "unexpected result type")
    rows = data.get("result")
    require(type(rows) is list and len(rows) <= MAX_SERIES, "invalid series set")
    expected = dict(case.expected)
    actual = {}
    for row in rows:
        require(type(row) is dict and set(row) == {"metric", "value"},
                "invalid sample row")
        labels = row["metric"]
        require(type(labels) is dict, "invalid series labels")
        labels = dict(labels)
        name = labels.pop("__name__", case.metric)
        require(name == case.metric, "unexpected metric name")
        instance = labels.get("instance")
        require(type(instance) is str and instance in expected and instance not in actual,
                "unexpected or duplicate instance")
        target_labels = {"job": case.job, "instance": instance}
        if case.family is not None:
            target_labels["family"] = case.family
        require(labels == target_labels, "unexpected series label scope")
        pair = row["value"]
        require(type(pair) is list and len(pair) == 2 and type(pair[0]) in (int, float)
                and math.isfinite(pair[0]) and pair[0] == observed_at,
                "unexpected sample timestamp")
        sample = exact_number(pair[1])
        require(sample == expected[instance], "unexpected synthetic sample")
        actual[instance] = expected[instance]
    require(set(actual) == set(expected), "incomplete selected series")
    return dict(sorted(actual.items()))


def evaluate(proxy, targets, at):
    results = []
    for case, expression, source_sha in targets:
        status, raw = proxy(expression, at)
        require(status == 200, "authenticated proxy query refused")
        results.append({
            "dashboard": case.dashboard, "panel": case.panel, "ref": case.ref,
            "dashboard_sha256": source_sha,
            "expression_sha256": hashlib.sha256(expression.encode("utf-8")).hexdigest(),
            "job": case.job, "family": case.family,
            "values": verify_vector(raw, case, at),
        })
    return results


def wait_for_samples(proxy, targets, *, clock=time.monotonic, sleep=time.sleep,
                     wall_clock=time.time):
    """Permit startup/evaluation delay, but never accept partial evidence."""
    deadline = clock() + DEADLINE
    while clock() < deadline:
        at = int(wall_clock())
        try:
            result = evaluate(proxy, targets, at)
            # A complete same-instant observation is required. Individual
            # successful queries from earlier attempts are never accumulated.
            if clock() <= deadline:
                return at, result
        except (ValueError, OSError, http.client.HTTPException):
            pass
        sleep(0.5)
    raise RuntimeError("synthetic wall samples did not qualify before deadline")


def file_digest(path):
    raw = Path(path).read_bytes()
    require(0 < len(raw) <= wall.MAX_BODY, "invalid fixture size")
    return hashlib.sha256(raw).hexdigest()


def qualify(endpoint, engine, *, get=None, proxy=None, clock=time.monotonic,
            sleep=time.sleep, wall_clock=time.time):
    wall.address(endpoint)
    if get is None:
        def get(path, *, authorized=True):
            return wall.request(endpoint, path, authorized=authorized)
    if proxy is None:
        def proxy(expression, at, *, authorized=True):
            return proxy_request(endpoint, expression, at, authorized=authorized)
    wall.wait_ready(get, clock=clock, sleep=sleep)
    wall.verify_health(wall.checked(get, "/api/health"))
    targets = selected_targets(engine, get)
    status, _ = proxy(targets[0][1], int(wall_clock()), authorized=False)
    require(status in (401, 403), "anonymous proxy access not refused")
    at, samples = wait_for_samples(proxy, targets, clock=clock, sleep=sleep,
                                   wall_clock=wall_clock)
    return {
        "schema_version": 1, "kind": "synthetic_grafana_wall_datasource",
        "grafana_version": wall.VERSION, "prometheus_fixture_version": PROMETHEUS_VERSION,
        "datasource_uid": wall.DATASOURCE, "evaluation_unix_seconds": at,
        "synthetic_config_sha256": file_digest(FIXTURE / "prometheus.yml"),
        "synthetic_rules_sha256": file_digest(FIXTURE / "synthetic.yml"),
        "wall_rules_sha256": file_digest(wall.WALL / "rules.yml"),
        "anonymous_proxy_refused": True, "authenticated_queries": samples,
        "synthetic_instance": True, "live_datasource_qualified": False,
        "browser_rendering_qualified": False, "production_access_qualified": False,
        "deployment_authorized": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--engine-dashboard", required=True, type=Path)
    args = parser.parse_args()
    try:
        receipt = qualify(args.endpoint, args.engine_dashboard)
    except (ValueError, OSError, RuntimeError, KeyError, TypeError, RecursionError,
            OverflowError, http.client.HTTPException):
        print("Synthetic Grafana datasource qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(receipt, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
