#!/usr/bin/env python3
"""Verify the pinned Grafana instance provisioned the exact read-only wall.

The CLI talks only to a loopback Grafana URL using a disposable CI password.
It starts no Apexes engine, gateway or trading process. This verifies the live
Grafana API and provisioned dashboard layout, not rendered pixels or production
feed readiness.
"""
import argparse
import base64
import hashlib
import json
from pathlib import Path
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

ROOT = Path(__file__).resolve().parents[1]
GRAFANA_VERSION = "13.3.2"
GRAFANA_IMAGE = (
    "grafana/grafana:13.3.2@sha256:"
    "81556409ba48b2b922e0adb69a2511337d8ba7578f11962eefa6149a2d815101"
)
DATASOURCE_UID = "apexes-prometheus"
MAX_RESPONSE_BYTES = 4 * 1024 * 1024
MAX_DASHBOARD_SOURCE_BYTES = 1024 * 1024
MAX_PASSWORD_BYTES = 4096
DEFAULT_TIMEOUT_SECONDS = 3
DEFAULT_DEADLINE_SECONDS = 120
RETRYABLE_HTTP_STATUSES = frozenset((404, 408, 425, 429, 500, 502, 503, 504))
DASHBOARDS = {
    "apexes-engine": ROOT / "deploy/grafana/apexes-engine.json",
    "apexes-wall-execution": ROOT / "deploy/monitoring/wall/execution.json",
    "apexes-wall-gateway": ROOT / "deploy/monitoring/wall/gateway.json",
    "apexes-wall-risk": ROOT / "deploy/monitoring/wall/risk.json",
    "apexes-gateway-snapshot-work": ROOT / "deploy/monitoring/wall/snapshot-work.json",
}
PROVISIONING_FILES = {
    "datasource": ROOT / "deploy/monitoring/grafana/provisioning/datasources/apexes.yml",
    "dashboard_provider": ROOT / "deploy/monitoring/grafana/provisioning/dashboards/apexes.yml",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def is_loopback_url(value):
    parsed = urlsplit(value)
    return (
        parsed.scheme == "http"
        and parsed.hostname in ("127.0.0.1", "localhost", "::1")
        and parsed.port is not None
        and parsed.path in ("", "/")
        and parsed.username is None
        and parsed.password is None
        and not parsed.query
        and not parsed.fragment
    )


def _unique_json_pairs(pairs):
    value = {}
    for key, item in pairs:
        require(key not in value, "dashboard source contains a duplicate JSON field")
        value[key] = item
    return value


def load_dashboard_sources():
    sources = {}
    digests = {}
    for uid, path in DASHBOARDS.items():
        raw = path.read_bytes()
        require(0 < len(raw) <= MAX_DASHBOARD_SOURCE_BYTES,
                f"dashboard source exceeds its byte bound: {uid}")
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_json_pairs,
                           parse_constant=lambda _item: (_ for _ in ()).throw(
                               ValueError("dashboard source contains a non-finite number")))
        require(type(value) is dict and value.get("uid") == uid,
                f"unexpected dashboard source identity: {uid}")
        sources[uid] = value
        digests[uid] = hashlib.sha256(raw).hexdigest()
    return sources, digests


def read_dashboard_sources():
    return load_dashboard_sources()[0]


def provisioning_digests():
    result = {}
    for name, path in PROVISIONING_FILES.items():
        raw = path.read_bytes()
        require(0 < len(raw) <= MAX_DASHBOARD_SOURCE_BYTES,
                f"Grafana provisioning file exceeds its byte bound: {name}")
        result[name] = hashlib.sha256(raw).hexdigest()
    return result


def _resolve_provisioned_datasource(value):
    if isinstance(value, dict):
        return {key: _resolve_provisioned_datasource(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_resolve_provisioned_datasource(item) for item in value]
    if value == "${DS_PROMETHEUS}":
        return DATASOURCE_UID
    return value


def _grid(panel, uid):
    grid = panel.get("gridPos")
    require(type(grid) is dict, f"dashboard {uid} panel has no grid position")
    values = [grid.get(name) for name in ("x", "y", "w", "h")]
    require(all(type(value) is int for value in values),
            f"dashboard {uid} panel has invalid grid coordinates")
    x, y, width, height = values
    require(0 <= x < 24 and 0 <= y and 0 < width <= 24 and 0 < height,
            f"dashboard {uid} panel grid position is outside the 24-column canvas")
    require(x + width <= 24, f"dashboard {uid} panel exceeds the 24-column canvas")
    return x, y, width, height


def _no_overlap(panels, uid):
    rectangles = []
    for panel in panels:
        x, y, width, height = _grid(panel, uid)
        for other_id, ox, oy, ow, oh in rectangles:
            overlap = x < ox + ow and x + width > ox and y < oy + oh and y + height > oy
            require(not overlap,
                    f"dashboard {uid} panels {other_id} and {panel.get('id')} overlap")
        rectangles.append((panel.get("id"), x, y, width, height))
    return True


def validate_health(health):
    require(type(health) is dict and health.get("database") == "ok",
            "Grafana health/database is not ready")
    version = health.get("version")
    require(type(version) is str and version == GRAFANA_VERSION,
            "unexpected Grafana version")
    return version


def validate_datasources(datasources):
    require(type(datasources) is list and len(datasources) == 1,
            "Grafana must provision exactly one monitoring datasource")
    source = datasources[0]
    require(type(source) is dict, "Grafana datasource entry is malformed")
    expected = {
        "name": "Apexes Prometheus",
        "type": "prometheus",
        "uid": DATASOURCE_UID,
        "url": "http://prometheus:9090",
        "access": "proxy",
        "isDefault": True,
        "readOnly": True,
    }
    for field, value in expected.items():
        require(source.get(field) == value,
                f"Grafana datasource has unexpected {field}")
    return {field: source[field] for field in expected}


def validate_search(search, expected_sources):
    require(type(search) is list, "Grafana dashboard search is not a list")
    entries = [entry for entry in search if type(entry) is dict]
    require(len(entries) == len(search), "Grafana dashboard search contains malformed entries")
    uids = [entry.get("uid") for entry in entries]
    require(len(uids) == len(set(uids)), "Grafana dashboard search contains duplicate UIDs")
    require(set(uids) == set(expected_sources),
            "Grafana provisioned dashboard UID set does not match the repository")
    titles = {}
    for entry in entries:
        uid = entry["uid"]
        require(entry.get("type") == "dash-db", f"dashboard {uid} is not a provisioned dashboard")
        require(entry.get("title") == expected_sources[uid].get("title"),
                f"dashboard {uid} title differs from the repository")
        titles[uid] = entry["title"]
    return titles


def validate_dashboard(uid, payload, source):
    require(type(payload) is dict and type(payload.get("dashboard")) is dict,
            f"Grafana dashboard API response is malformed: {uid}")
    dashboard = payload["dashboard"]
    require(dashboard.get("uid") == uid, f"Grafana returned the wrong dashboard UID: {uid}")
    require(dashboard.get("title") == source.get("title"),
            f"Grafana dashboard title changed: {uid}")
    editable = dashboard.get("editable")
    require(type(editable) is bool, f"Grafana dashboard editability is missing: {uid}")
    if uid != "apexes-engine":
        require(editable is False,
                f"monitoring wall dashboard is editable: {uid}")
    require(dashboard.get("refresh") == source.get("refresh"),
            f"Grafana dashboard refresh cadence changed: {uid}")
    require(dashboard.get("time") == source.get("time"),
            f"Grafana dashboard time range changed: {uid}")
    panels = dashboard.get("panels")
    source_panels = source.get("panels")
    require(type(panels) is list and type(source_panels) is list and panels
            and all(type(panel) is dict for panel in panels)
            and all(type(panel) is dict for panel in source_panels),
            f"Grafana dashboard has malformed or missing panels: {uid}")
    source_ids = [panel.get("id") for panel in source_panels]
    require(all(type(panel_id) is int for panel_id in source_ids)
            and len(source_ids) == len(set(source_ids)),
            f"dashboard source panel identities are invalid: {uid}")
    source_by_id = {panel["id"]: panel for panel in source_panels}
    panel_ids = [panel.get("id") for panel in panels]
    require(all(type(panel_id) is int for panel_id in panel_ids)
            and len(panel_ids) == len(set(panel_ids)) and set(panel_ids) == set(source_by_id),
            f"Grafana dashboard panel identities changed: {uid}")
    target_count = 0
    for panel in panels:
        original = source_by_id[panel["id"]]
        require(panel.get("gridPos") == original.get("gridPos"),
                f"Grafana panel layout differs from the repository: {uid}/{panel['id']}")
        require(panel.get("title") == original.get("title"),
                f"Grafana panel title changed: {uid}/{panel['id']}")
        require(panel.get("type") == original.get("type"),
                f"Grafana panel type changed: {uid}/{panel['id']}")
        datasource = panel.get("datasource") or dashboard.get("datasource")
        source_datasource = original.get("datasource")
        if source_datasource is not None:
            expected_datasource = _resolve_provisioned_datasource(source_datasource)
            require(datasource == expected_datasource,
                    f"Grafana panel datasource differs from the repository: {uid}/{panel['id']}")
        if datasource is not None:
            require(type(datasource) is dict and datasource.get("type") == "prometheus"
                    and datasource.get("uid") == DATASOURCE_UID,
                    f"Grafana panel datasource changed: {uid}/{panel['id']}")
        targets = panel.get("targets", [])
        source_targets = original.get("targets", [])
        require(type(targets) is list and type(source_targets) is list
                and targets and len(targets) == len(source_targets),
                f"Grafana panel query target count changed: {uid}/{panel['id']}")
        for target, source_target in zip(targets, source_targets):
            require(type(target) is dict and type(target.get("expr")) is str
                    and target["expr"].strip(),
                    f"Grafana panel has an empty query: {uid}/{panel['id']}")
            require(target.get("expr") == source_target.get("expr")
                    and target.get("refId") == source_target.get("refId"),
                    f"Grafana query expression or reference changed: {uid}/{panel['id']}")
            target_source = target.get("datasource")
            source_target_source = source_target.get("datasource")
            if source_target_source is not None:
                expected_target_datasource = _resolve_provisioned_datasource(source_target_source)
                require(target_source == expected_target_datasource,
                        f"Grafana query datasource changed: {uid}/{panel['id']}")
            if target_source is not None:
                require(target_source.get("type") == "prometheus"
                        and target_source.get("uid") == DATASOURCE_UID,
                        f"Grafana query datasource changed: {uid}/{panel['id']}")
            target_count += 1
    _no_overlap(panels, uid)
    time_range = dashboard.get("time")
    require(type(time_range) is dict and time_range.get("from") == source["time"]["from"]
            and time_range.get("to") == source["time"]["to"],
            f"Grafana dashboard time range changed: {uid}")
    return {
        "uid": uid,
        "title": dashboard["title"],
        "panel_count": len(panels),
        "query_target_count": target_count,
        "refresh": dashboard["refresh"],
        "time_from": time_range["from"],
        "editable": editable,
        "grid_no_overlap": True,
    }


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def _request_json(base_url, path, password, timeout=DEFAULT_TIMEOUT_SECONDS):
    credentials = base64.b64encode(f"admin:{password}".encode("utf-8")).decode("ascii")
    request = Request(
        base_url.rstrip("/") + path,
        headers={"Authorization": f"Basic {credentials}", "Accept": "application/json"},
    )
    with build_opener(NoRedirect()).open(request, timeout=timeout) as response:
        raw = response.read(MAX_RESPONSE_BYTES + 1)
        require(len(raw) <= MAX_RESPONSE_BYTES, "Grafana response exceeded the size bound")
        require(response.status == 200, "Grafana API returned an unexpected status")
    try:
        return json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("Grafana API returned invalid JSON") from error


def _require_authentication(base_url, timeout=DEFAULT_TIMEOUT_SECONDS):
    request = Request(base_url.rstrip("/") + "/api/search", headers={"Accept": "application/json"})
    opener = build_opener(NoRedirect())
    try:
        with opener.open(request, timeout=timeout) as response:
            status = response.status
    except HTTPError as error:
        status = error.code
        error.close()
    except URLError as error:
        raise ValueError("Grafana authentication endpoint is unavailable") from error
    require(status in (302, 303, 401, 403),
            "Grafana dashboard API did not enforce authentication")
    return True


def _load_provisioned_state(base_url, password, timeout, stop, sources):
    """Retry bounded reads while Grafana finishes publishing dashboards."""
    last_error = None
    while time.monotonic() < stop:
        try:
            datasources = validate_datasources(
                _request_json(base_url, "/api/datasources", password, timeout)
            )
            dashboards = []
            for uid, source in sources.items():
                payload = _request_json(
                    base_url, f"/api/dashboards/uid/{uid}", password, timeout
                )
                dashboards.append(validate_dashboard(uid, payload, source))
            return datasources, dashboards
        except HTTPError as error:
            if error.code not in RETRYABLE_HTTP_STATUSES:
                raise
            last_error = f"Grafana API returned HTTP {error.code}"
            error.close()
        except (OSError, URLError, TimeoutError, ValueError) as error:
            last_error = str(error)

        remaining = stop - time.monotonic()
        if remaining > 0:
            time.sleep(min(0.5, remaining))

    raise TimeoutError(f"Grafana dashboard APIs did not become ready: {last_error}")


def qualify(base_url, password, *, timeout=DEFAULT_TIMEOUT_SECONDS, deadline=DEFAULT_DEADLINE_SECONDS):
    require(is_loopback_url(base_url), "Grafana URL must be an explicit loopback HTTP address")
    require(type(password) is str and 8 <= len(password.encode("utf-8")) <= MAX_PASSWORD_BYTES,
            "Grafana qualification password is empty or too long")
    require(0 < timeout <= 10 and 0 < deadline <= 180,
            "Grafana request timeout or startup deadline is outside its bound")
    sources, dashboard_digests = load_dashboard_sources()
    provisioning_sha256 = provisioning_digests()
    stop = time.monotonic() + deadline
    last_error = None
    health = None
    search = None
    while time.monotonic() < stop:
        try:
            health = _request_json(base_url, "/api/health", password, timeout)
            validate_health(health)
            search = _request_json(base_url, "/api/search", password, timeout)
            validate_search(search, sources)
            break
        except (OSError, ValueError, URLError, HTTPError, TimeoutError) as error:
            last_error = str(error)
            time.sleep(0.5)
    else:
        raise TimeoutError(f"Grafana provisioning did not become ready: {last_error}")

    datasources, dashboards = _load_provisioned_state(
        base_url, password, timeout, stop, sources
    )
    _require_authentication(base_url, timeout)
    return {
        "schema_version": 1,
        "grafana_version": health["version"],
        "grafana_image": GRAFANA_IMAGE,
        "dashboard_sha256": dashboard_digests,
        "provisioning_sha256": provisioning_sha256,
        "datasource": datasources,
        "dashboards": dashboards,
        "dashboard_count": len(dashboards),
        "panel_count": sum(item["panel_count"] for item in dashboards),
        "query_target_count": sum(item["query_target_count"] for item in dashboards),
        "authentication_required": True,
        "wall_dashboards_read_only": all(
            not item["editable"] for item in dashboards if item["uid"] != "apexes-engine"
        ),
        "datasource_read_only": True,
        "synthetic_only": True,
        "production_qualified": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:3000")
    parser.add_argument("--password-file", type=Path, required=True)
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_SECONDS)
    parser.add_argument("--deadline", type=float, default=DEFAULT_DEADLINE_SECONDS)
    args = parser.parse_args()
    try:
        password_bytes = args.password_file.read_bytes()
        require(0 < len(password_bytes) <= MAX_PASSWORD_BYTES,
                "Grafana password file is empty or exceeds its byte bound")
        password = password_bytes.decode("utf-8").strip()
        receipt = qualify(args.url, password, timeout=args.timeout, deadline=args.deadline)
    except (OSError, TypeError, KeyError, ValueError, TimeoutError, URLError, HTTPError) as error:
        print(f"Grafana wall qualification refused: {error}", file=sys.stderr)
        return 1
    print(json.dumps(receipt, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
