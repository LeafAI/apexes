#!/usr/bin/env python3
"""Offline review of two digest-selected synthetic Grafana wall receipts.

The trusted checkout supplies the selected dashboard and fixture models.
Recorded summaries do not establish raw API traffic or independent execution.
"""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import sys

from depth_evidence_pinning import pinned_directory
from production_release_gate import read_regular, unique_pairs
import prepare_monitoring_dashboard as prepare

ROOT = Path(__file__).resolve().parents[1]
WALL = ROOT / "deploy/monitoring/wall"
ENGINE = ROOT / "deploy/grafana"
MAX_RECEIPT = 64 * 1024
MAX_MODEL = 2 * 1024 * 1024
MAX_RULES = 2 * 1024 * 1024
UID = "apexes-prometheus"
GRAFANA = "13.3.2"
PROMETHEUS = "3.16.0"
PROVISIONING_NAME = "grafana-wall-provisioning.json"
DATASOURCE_NAME = "grafana-wall-datasource.json"

MODELS = (
    ("apexes-engine", "apexes-engine.json"),
    ("apexes-wall-execution", "execution.json"),
    ("apexes-wall-gateway", "gateway.json"),
    ("apexes-wall-risk", "risk.json"),
    ("apexes-gateway-snapshot-work", "snapshot-work.json"),
)
DATASOURCE = {
    "uid": UID, "name": "Apexes Prometheus", "type": "prometheus",
    "access": "proxy", "url": "http://prometheus:9090", "isDefault": True,
    "readOnly": True,
}
# Fixed review contract, independent of the producer's normalized receipt.
CASES = (
    ("apexes-wall-execution", 1, "A", "apexes-engine", None,
     {"engine-healthy": 2, "engine-degraded": 1, "engine-down": 0, "engine-missing": 0}),
    ("apexes-wall-gateway", 1, "A", "apexes-gateway", None,
     {"gateway-healthy": 2, "gateway-degraded": 1, "gateway-down": 0, "gateway-missing": 0}),
    ("apexes-wall-risk", 1, "A", "apexes-engine", None,
     {"engine-healthy": 0, "engine-degraded": 1}),
    ("apexes-wall-risk", 2, "A", "apexes-engine", "market",
     {"engine-healthy": 1, "engine-degraded": 0}),
    ("apexes-wall-risk", 3, "A", "apexes-engine", None,
     {"engine-healthy": 0, "engine-degraded": 2}),
    ("apexes-wall-gateway", 6, "A", "apexes-gateway", None,
     {"gateway-healthy": 20, "gateway-degraded": 100}),
    ("apexes-wall-gateway", 6, "B", "apexes-gateway", None,
     {"gateway-healthy": 10}),
)
COMMON = {
    "schema_version", "kind", "grafana_version", "synthetic_instance",
    "browser_rendering_qualified", "live_datasource_qualified",
    "production_access_qualified", "deployment_authorized",
}
PROVISIONING_FIELDS = COMMON | {
    "anonymous_protected_routes_refused", "datasource", "dashboards",
}
QUERY_FIELDS = COMMON | {
    "prometheus_fixture_version", "datasource_uid", "evaluation_unix_seconds",
    "synthetic_config_sha256", "synthetic_rules_sha256", "wall_rules_sha256",
    "anonymous_proxy_refused", "authenticated_queries",
}
MODEL_FIELDS = {"uid", "panels", "provisioned", "editable",
                "can_save_reported", "selected_source_sha256"}
ROW_FIELDS = {"dashboard", "panel", "ref", "dashboard_sha256",
              "expression_sha256", "job", "family", "values"}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def exact(obj, fields):
    require(type(obj) is dict and set(obj) == set(fields), "unexpected receipt fields")


def identical(actual, expected):
    """Reject Python bool/int aliasing and all unexpected nested fields."""
    if type(actual) is not type(expected):
        return False
    if type(expected) is dict:
        return set(actual) == set(expected) and all(
            identical(actual[k], v) for k, v in expected.items())
    if type(expected) is list:
        return len(actual) == len(expected) and all(
            identical(a, b) for a, b in zip(actual, expected))
    return actual == expected


def match(actual, expected, reason):
    require(identical(actual, expected), reason)


def digest(value):
    require(type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value),
            "invalid selected SHA-256")
    return value


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def reject_number(_):
    raise ValueError("noninteger receipt number")


def bounded_integer(raw):
    require(len(raw) <= 12, "oversized receipt integer")
    return int(raw)


def parse_receipt(raw):
    require(0 < len(raw) <= MAX_RECEIPT, "receipt size outside bounds")
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                      parse_int=bounded_integer, parse_float=reject_number,
                      parse_constant=reject_number)


def common(value, fields, kind):
    exact(value, fields)
    match(value["schema_version"], 1, "unsupported receipt schema")
    match(value["kind"], kind, "receipt kind mismatch")
    match(value["grafana_version"], GRAFANA, "Grafana version mismatch")
    match(value["synthetic_instance"], True, "missing synthetic scope")
    for key in ("browser_rendering_qualified", "live_datasource_qualified",
                "production_access_qualified", "deployment_authorized"):
        match(value[key], False, "unsupported qualification claim")


def engine_source(leaf):
    # Unlike the four file-provisioned models, the engine is transformed.
    # Pin the original checkout bytes, then reproduce the exact preparation.
    leaf.recheck()
    os.lseek(leaf.fd, 0, os.SEEK_SET)
    raw = bytearray()
    read_regular(leaf.fd, prepare.MAX_SOURCE, raw.extend)
    raw = bytes(raw)
    match(leaf.read(prepare.MAX_SOURCE, sha(raw)), raw, "engine source changed")
    source = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                        parse_float=prepare.finite_number,
                        parse_constant=prepare.finite_number)
    return prepare.prepare(source)


def model(raw, uid):
    require(0 < len(raw) <= MAX_MODEL, "dashboard model size outside bounds")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                       parse_float=prepare.finite_number,
                       parse_constant=prepare.finite_number)
    require(type(value) is dict and value.get("uid") == uid
            and type(value.get("editable")) is bool
            and type(value.get("panels")) is list
            and 0 < len(value["panels"]) <= prepare.MAX_PANELS,
            "invalid checkout dashboard")
    ids = set()
    for panel in value["panels"]:
        require(type(panel) is dict and type(panel.get("id")) is int
                and panel["id"] > 0 and panel["id"] not in ids,
                "invalid checkout panel identity")
        ids.add(panel["id"])
    return value


def provisioning(value, wall, engine):
    common(value, PROVISIONING_FIELDS, "synthetic_grafana_wall_provisioning")
    match(value["anonymous_protected_routes_refused"], 7, "incomplete protected-route refusal")
    match(value["datasource"], DATASOURCE, "recorded datasource mismatch")
    rows = value["dashboards"]
    require(type(rows) is list and len(rows) == len(MODELS), "incomplete dashboard set")
    selected = {}
    reports = []
    for row, (uid, name) in zip(rows, MODELS, strict=True):
        exact(row, MODEL_FIELDS)
        match(row["uid"], uid, "dashboard order or identity mismatch")
        expected = digest(row["selected_source_sha256"])
        raw = engine_source(engine.pin(name)) if uid == "apexes-engine" else (
            wall.read(name, MAX_MODEL, expected))
        match(sha(raw), expected, "prepared dashboard digest mismatch")
        source = model(raw, uid)
        match(row["panels"], len(source["panels"]), "recorded panel count mismatch")
        match(row["editable"], source["editable"], "recorded editability mismatch")
        match(row["provisioned"], True, "missing recorded provisioning")
        require(type(row["can_save_reported"]) is bool, "invalid recorded save capability")
        selected[uid] = (source, expected)
        reports.append(dict(row))
    return selected, reports


def target_expression(source, panel_id, ref):
    panels = [p for p in source["panels"] if p["id"] == panel_id]
    require(len(panels) == 1, "selected checkout panel missing")
    panel = panels[0]
    targets = panel.get("targets")
    require(type(targets) is list and 0 < len(targets) <= 32
            and all(type(t) is dict for t in targets), "invalid checkout targets")
    matches = [t for t in targets if t.get("refId") == ref]
    require(len(matches) == 1, "selected checkout target missing or duplicated")
    target = matches[0]
    match(target.get("datasource", panel.get("datasource")),
          {"type": "prometheus", "uid": UID}, "checkout query datasource mismatch")
    expr = target.get("expr")
    require(type(expr) is str and 0 < len(expr.encode("utf-8")) <= 2048
            and "$" not in expr, "invalid selected checkout expression")
    return expr


def queries(value, selected, wall):
    common(value, QUERY_FIELDS, "synthetic_grafana_wall_datasource")
    match(value["prometheus_fixture_version"], PROMETHEUS, "Prometheus version mismatch")
    match(value["datasource_uid"], UID, "recorded query datasource mismatch")
    match(value["anonymous_proxy_refused"], True, "missing recorded anonymous proxy refusal")
    at = value["evaluation_unix_seconds"]
    require(type(at) is int and 0 < at <= 4_102_444_800, "invalid recorded evaluation instant")
    fixture = wall.child("qualification")
    for key, directory, name in (
        ("synthetic_config_sha256", fixture, "prometheus.yml"),
        ("synthetic_rules_sha256", fixture, "synthetic.yml"),
        ("wall_rules_sha256", wall, "rules.yml"),
    ):
        directory.read(name, MAX_RULES, digest(value[key]))
    rows = value["authenticated_queries"]
    require(type(rows) is list and len(rows) == len(CASES), "incomplete selected query set")
    reports = []
    for row, (uid, panel, ref, job, family, values) in zip(rows, CASES, strict=True):
        exact(row, ROW_FIELDS)
        source, model_digest = selected[uid]
        expr = target_expression(source, panel, ref)
        match(row, {
            "dashboard": uid, "panel": panel, "ref": ref, "dashboard_sha256": model_digest,
            "expression_sha256": sha(expr.encode("utf-8")), "job": job, "family": family,
            "values": values,
        }, "recorded selected query contract mismatch")
        reports.append(dict(row))
    return at, reports


def review(root, provisioning_sha256, datasource_sha256):
    p_sha, q_sha = digest(provisioning_sha256), digest(datasource_sha256)
    require(p_sha != q_sha, "duplicate receipt selection")
    with ExitStack() as stack:
        evidence = stack.enter_context(pinned_directory(root))
        wall = stack.enter_context(pinned_directory(WALL))
        engine = stack.enter_context(pinned_directory(ENGINE))
        p = evidence.pin(PROVISIONING_NAME)
        q = evidence.pin(DATASOURCE_NAME)
        require(p.before[:2] != q.before[:2], "duplicate receipt identity")
        p_value = parse_receipt(p.read(MAX_RECEIPT, p_sha))
        q_value = parse_receipt(q.read(MAX_RECEIPT, q_sha))
        selected, models = provisioning(p_value, wall, engine)
        at, rows = queries(q_value, selected, wall)
        result = {
            "schema_version": 1, "kind": "offline_synthetic_grafana_wall_review",
            "selected_provisioning_sha256": p_sha, "selected_datasource_sha256": q_sha,
            "selected_receipt_bytes_verified": True, "checkout_model_bindings_verified": True,
            "checkout_fixture_bindings_verified": True, "recorded_contracts_verified": True,
            "grafana_version": GRAFANA, "prometheus_fixture_version": PROMETHEUS,
            "datasource_uid": UID, "evaluation_unix_seconds": at,
            "dashboards": models, "authenticated_queries": rows,
            "query_count": len(rows), "recorded_series_count": sum(len(r["values"]) for r in rows),
            "anonymous_protected_routes_recorded": p_value["anonymous_protected_routes_refused"],
            "anonymous_proxy_refusal_recorded": q_value["anonymous_proxy_refused"],
            "rule_semantics_independently_verified": False, "raw_api_responses_verified": False,
            "sample_timestamps_independently_verified": False, "common_run_identity_verified": False,
            "independent_execution_verified": False, "browser_rendering_qualified": False,
            "live_datasource_qualified": False, "production_access_qualified": False,
            "deployment_authorized": False,
        }
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--provisioning-sha256", required=True)
    parser.add_argument("--datasource-sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = review(args.root, args.provisioning_sha256, args.datasource_sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError, RecursionError):
        print("Synthetic Grafana wall receipt review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
