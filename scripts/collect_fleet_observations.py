#!/usr/bin/env python3
"""Read-only selected-session monitoring; never a consolidated account report."""
import argparse
import concurrent.futures
import ipaddress
import os
from pathlib import Path
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import attest_execution_export as attestation
import canary_audit as audit
import relay_session_alerts as relay
import fleet_mtls
import review_spot_trade_aggregates as decimal

MAX_CONFIG = 32768
MAX_RESPONSE = 8192
MAX_SESSIONS = 16
AGE = 5_000_000_000
TIMEOUT = 2
PHASES = ("Initializing", "Reconciling", "Running", "Degraded", "Halted")
require = audit.require
fields = attestation.exact_fields


def endpoint(value):
    relay.label(value, 2048)
    require(value.isascii() and not any(c.isspace() for c in value)
            and not any(c in value for c in ("\\", "?", "#")), "invalid endpoint")
    parsed = urllib.parse.urlsplit(value)
    require(parsed.hostname and parsed.username is None and parsed.password is None
            and parsed.port not in (None, 0) and parsed.path == "/session/observation",
            "invalid observation endpoint")
    try:
        address = ipaddress.ip_address(parsed.hostname)
        loopback = address.is_loopback
        host = str(address)
    except ValueError:
        loopback = False
        host = parsed.hostname.lower().rstrip(".")
        require(re.fullmatch(r"[a-z0-9.-]+", host) is not None, "invalid host")
    require(parsed.scheme == "https" or (parsed.scheme == "http" and loopback),
            "remote observation requires HTTPS")
    return (parsed.scheme, host, parsed.port)


def scope(mode, network):
    require((mode, network) in (("paper", None), ("live", "mainnet"),
                                ("live", "testnet"), ("live", "demo")), "invalid session scope")


def config(raw):
    value = audit.parse(raw, MAX_CONFIG)
    fields(value, ("schema_version", "sessions"))
    require(type(value["schema_version"]) is int and value["schema_version"] in (1, 2),
            "unsupported fleet configuration")
    sessions = value["sessions"]
    require(type(sessions) is list and 1 <= len(sessions) <= MAX_SESSIONS, "invalid fleet size")
    ids, endpoints, credentials = set(), set(), set()
    for row in sessions:
        keys = ("session_id", "mode", "network", "endpoint", "token_env")
        fields(row, keys if value["schema_version"] == 1 else (*keys, "tls"))
        sid = relay.label(row["session_id"])
        scope(row["mode"], row["network"])
        ep = endpoint(row["endpoint"])
        if value["schema_version"] == 2:
            if ep[0] == "https":
                fleet_mtls.bundle_selection(row["tls"])
            else:
                require(row["tls"] is None, "TLS identity must not be sent over HTTP")
        name = row["token_env"]
        require(type(name) is str and re.fullmatch(r"APEXES_FLEET_TOKEN_[A-Z0-9_]{1,64}", name),
                "invalid token environment reference")
        require(sid not in ids and ep not in endpoints and name not in credentials,
                "duplicate fleet identity, endpoint or credential reference")
        ids.add(sid)
        endpoints.add(ep)
        credentials.add(name)
    return sorted(sessions, key=lambda row: row["session_id"])


def instant(value):
    relay.utc(value)
    seconds, nanos = attestation.timestamp(value)
    return seconds * 1_000_000_000 + nanos


def amount(value):
    if value is None:
        return None
    require(type(value) is str, "invalid monetary amount")
    negative = value.startswith("-")
    units = decimal.quantity(value[1:] if negative else value)
    return -units if negative else units


def decode(raw, expected, now):
    return validate_observation(audit.parse(raw, MAX_RESPONSE), expected, now)


def validate_observation(row, expected, now):
    fields(row, ("schema_version", "session_id", "mode", "network", "strategy",
                 "equity_currency", "observed_at", "snapshot_at", "snapshot_state",
                 "halted", "blocks_submissions", "health_phase", "equity_priced",
                 "equity", "account_pnl", "strategy_pnl"))
    require(type(row["schema_version"]) is int and row["schema_version"] == 1,
            "unsupported observation")
    require(all(row[key] == expected[key] for key in ("session_id", "mode", "network")),
            "unexpected selected identity")
    relay.label(row["strategy"])
    currency = row["equity_currency"]
    if currency is not None:
        decimal.asset(currency)
    observed, snapshot = instant(row["observed_at"]), instant(row["snapshot_at"])
    require(0 <= now - observed <= AGE, "observation clock or age refused")
    state = row["snapshot_state"]
    calculated = "future" if snapshot > observed else "stale" if observed - snapshot > AGE else "fresh"
    require(state in ("closed", calculated), "inconsistent snapshot freshness")
    halted, blocked, phase = row["halted"], row["blocks_submissions"], row["health_phase"]
    require((halted is None and blocked is None and phase is None)
            or (type(halted) is bool and type(blocked) is bool
                and (phase is None or phase in PHASES)
                and (not halted or blocked)
                and (phase is None or phase == "Running" or blocked)),
            "invalid health projection")
    priced = row["equity_priced"]
    require(type(priced) is bool, "invalid valuation flag")
    values = {key: amount(row[key]) for key in ("equity", "account_pnl", "strategy_pnl")}
    require((priced and currency is not None and state == "fresh" and values["equity"] is not None)
            or (not priced and all(value is None for value in values.values())),
            "inconsistent financial projection")
    return row


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def fetch(selected, token, tls_context=None):
    handlers = [urllib.request.ProxyHandler({}), NoRedirect()]
    if endpoint(selected["endpoint"])[0] == "https":
        if tls_context is None:
            require(selected.get("tls") is None, "selected mTLS context unavailable")
            tls_context = fleet_mtls.default_context()
        handlers.append(urllib.request.HTTPSHandler(context=tls_context))
    else:
        require(tls_context is None and selected.get("tls") is None,
                "TLS context forbidden for HTTP")
    opener = urllib.request.build_opener(*handlers)
    request = urllib.request.Request(selected["endpoint"], method="GET",
        headers={"Authorization": "Bearer " + token, "Accept": "application/json",
                 "Accept-Encoding": "identity"})
    started = time.monotonic()
    try:
        with opener.open(request, timeout=TIMEOUT) as response:
            require(response.status == 200 and response.headers.get_content_type() == "application/json"
                    and response.headers.get("Content-Encoding", "identity") == "identity"
                    and response.headers.get("Cache-Control") == "no-store", "unexpected response")
            raw = bytearray()
            while True:
                require(time.monotonic() - started <= TIMEOUT, "slow observation")
                chunk = response.read1(min(4096, MAX_RESPONSE + 1 - len(raw)))
                raw.extend(chunk)
                require(len(raw) <= MAX_RESPONSE, "oversized observation")
                if not chunk:
                    break
        require(time.monotonic() - started <= TIMEOUT, "slow observation")
        return decode(bytes(raw), selected, time.time_ns())
    except urllib.error.HTTPError as error:
        error.close()
        raise ValueError("HTTP observation refused") from None


def collect_one(selected, token, loader):
    try:
        return loader(selected, token)
    except (ValueError, OSError, TypeError, RecursionError, OverflowError, relay.Refused):
        return None


def rollup(selected, observations, now):
    rows, buckets = [], {}
    counts = {"configured": len(selected), "available": 0, "unavailable": 0,
              "fresh_snapshots": 0, "stale_or_unavailable_snapshots": 0,
              "halted": 0, "blocked": 0, "unknown_health": 0,
              "unknown_currency": 0, "fresh_priced": 0}
    for selection, row in zip(selected, observations, strict=True):
        # A failed sweep never republishes old financial values.
        if row is not None and not 0 <= now - instant(row["observed_at"]) <= AGE:
            row = None
        if row is None:
            counts["unavailable"] += 1
            counts["unknown_health"] += 1
            counts["unknown_currency"] += 1
            counts["stale_or_unavailable_snapshots"] += 1
            rows.append({key: selection[key] for key in ("session_id", "mode", "network")}
                        | {"observation": None})
            continue
        counts["available"] += 1
        fresh = row["snapshot_state"] == "fresh" and 0 <= now - instant(row["snapshot_at"]) <= AGE
        counts["fresh_snapshots" if fresh else "stale_or_unavailable_snapshots"] += 1
        counts["halted"] += row["halted"] is True
        counts["blocked"] += row["blocks_submissions"] is True
        counts["unknown_health"] += row["halted"] is None
        currency = row["equity_currency"]
        eligible = fresh and row["equity_priced"] and currency is not None
        counts["fresh_priced"] += eligible
        counts["unknown_currency"] += currency is None
        if currency is not None:
            key = (row["mode"], row["network"] or "", currency)
            bucket = buckets.setdefault(key, {"included": [], "omitted": 0})
            if eligible:
                bucket["included"].append(row)
            else:
                bucket["omitted"] += 1
        row = dict(row)
        if not eligible:
            row.update(equity_priced=False, equity=None, account_pnl=None, strategy_pnl=None)
        rows.append({"session_id": selection["session_id"], "mode": selection["mode"],
                     "network": selection["network"], "observation": row,
                     "fresh_at_rollup": fresh})
    totals = []
    for (mode, network, currency), bucket in sorted(buckets.items()):
        included = bucket["included"]
        result = {"mode": mode, "network": network or None, "currency": currency,
                  "included": len(included), "omitted": bucket["omitted"]}
        for component in ("equity", "account_pnl", "strategy_pnl"):
            values = [amount(row[component]) for row in included]
            total = None
            if values and all(v is not None for v in values):
                # Exact arbitrary-size integer arithmetic, no FX or rounding.
                total = decimal.decimal_text(sum(values))
            result[component] = total
        totals.append(result)
    return {"schema_version": 1, "scope": "selected_session_observations_not_consolidated_accounts",
            "counts": counts, "subtotals": totals, "sessions": rows,
            "account_overlap_independently_verified": False,
            "cross_session_atomic_snapshot": False,
            "trading_authorization": False}


def collect(args, environment=os.environ, loader=fetch):
    with audit.pinned_regular(args.config, MAX_CONFIG, args.config_sha256) as (raw, _):
        selected = config(raw)
    tokens = [relay.token(environment, row["token_env"]) for row in selected]
    require(len(set(tokens)) == len(tokens), "fleet tokens must be distinct")
    if loader is fetch:
        # The production path uses killable workers, with an all-worker
        # credential preflight barrier and one hard network deadline.
        import fleet_observation_workers
        observations = fleet_observation_workers.collect(selected, tokens)
    else:
        # In-process injected test loaders preserve the existing API;
        # they do not claim hard transport deadline enforcement.
        contexts = [fleet_mtls.context(row["tls"]) if row.get("tls") is not None else None
                    for row in selected]
        del contexts
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(selected)) as pool:
            pending = [pool.submit(collect_one, row, token, loader)
                       for row, token in zip(selected, tokens, strict=True)]
            observations = [task.result() for task in pending]
    completed_ns = time.time_ns()
    return build_receipt(selected, observations, completed_ns, attestation.sha(raw)), completed_ns


def build_receipt(selected, observations, now, pin):
    receipt = rollup(selected, observations, now)
    receipt["config_sha256"] = pin
    if any("tls" in row for row in selected):
        receipt["schema_version"] = 2
        # Record selected transport only; do not claim a failed connection
        # authenticated, or disclose the credential file paths.
        for item, row in zip(receipt["sessions"], selected, strict=True):
            tls = row["tls"]
            item["selected_transport"] = "mutual_tls" if tls is not None else "loopback_http"
            if tls is not None:
                item["server_ca_sha256"] = tls["server_ca"]["sha256"]
                item["client_cert_sha256"] = tls["client_cert"]["sha256"]
    return receipt


def run(args, environment=os.environ, loader=fetch):
    receipt, _ = collect(args, environment, loader)
    sys.stdout.buffer.write(audit.canonical(receipt))
    counts = receipt["counts"]
    return 0 if counts["fresh_priced"] == counts["configured"] else 2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--config-sha256", required=True)
    args = parser.parse_args()
    try:
        return run(args)
    except (OSError, ValueError, TypeError, OverflowError, RecursionError, relay.Refused):
        print("Fleet observation refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
