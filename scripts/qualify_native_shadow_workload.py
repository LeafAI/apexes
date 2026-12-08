#!/usr/bin/env python3
"""Disposable real native workload through the existing fenced supervisor.

No network other than the fixture's loopback health port.
"""
import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
import time

import canary_supervisor as supervisor
from canary_release import Journal, identity


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def config(port, token):
    source = """function on_market_event(event, ctx) {
      return [{symbol:event.symbol, venue:event.venue, asset_class:"spot",
                side:"buy", order_type:"market", quantity:1}];
    }"""
    return {
        "version": 1, "health_port": port, "viewer_token_sha256": digest(token.encode()),
        "strategy_source": source, "strategy_sha256": digest(source.encode()),
        "instruments": [{"symbol": "BTCUSDT", "market_type": "Crypto", "venue": "Binance",
                         "asset_class": "Spot", "base_currency": "BTC", "quote_currency": "USDT",
                         "tick_size": "0.01", "lot_size": "0.0001", "multiplier": "1"}],
        "initial_balances": {"USDT": "10000"}, "maker_bps": "1", "taker_bps": "2",
        "events": [{"Depth": {"symbol": "BTCUSDT", "venue": "Binance",
                              "bids": [{"price": "41", "quantity": "10"}],
                              "asks": [{"price": "42", "quantity": "10"}],
                              "sequence": 1, "is_snapshot": True,
                              "timestamp": "2026-01-01T00:00:00Z"}}] + [{"Tick": {"symbol": "BTCUSDT", "venue": "Binance", "bid_price": "41",
                              "ask_price": "42", "bid_size": "10", "ask_size": "10",
                              "timestamp": "2026-01-01T00:00:00Z"}}] + [{"Trade": {"symbol": "BTCUSDT", "venue": "Binance", "price": "42",
                             "quantity": "10", "side": None, "trade_id": str(i),
                             "timestamp": f"2026-01-01T00:00:0{i}Z"}} for i in range(1, 5)],
    }


def request(port, path, token=None, method="GET"):
    with_connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        headers = {} if token is None else {"Authorization": "Bearer " + token}
        with_connection.request(method, path, headers=headers)
        response = with_connection.getresponse()
        body = response.read(65537)
        assert len(body) <= 65536
        assert response.getheader("Cache-Control") == "no-store"
        return response.status, body
    finally:
        with_connection.close()


def qualify(binary):
    binary = Path(binary).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="native-shadow-") as temp:
        root = Path(temp)
        artifacts = root / "artifacts"
        work = root / "work"
        artifacts.mkdir(mode=0o700)
        work.mkdir(mode=0o700)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        token = secrets.token_hex(32)
        selected = config(port, token)
        raw = json.dumps(selected, separators=(",", ":")).encode()
        release = {"commit": "a" * 40, "artifact_sha256": digest(binary.read_bytes()),
                   "config_sha256": digest(raw)}
        directory = artifacts / identity(release)
        directory.mkdir(mode=0o700)
        artifact = directory / "artifact"
        shutil.copyfile(binary, artifact)
        artifact.chmod(0o700)
        config_path = directory / "config"
        config_path.write_bytes(raw)
        config_path.chmod(0o600)
        db, state, lock = root / "policy.db", root / "state.json", root / "state.lock"
        Journal(db, release)
        result = supervisor.start(db, release, artifacts, state, lock, work,
                                  role="stable", workload_id="fixture")
        running = result["state"]
        try:
            assert result["deployment_authorized"] is False
            assert supervisor.process_matches(running)
            deadline = time.monotonic() + 10
            while True:
                try:
                    status, raw_receipt = request(port, "/canary/shadow-receipt", token)
                    break
                except OSError:
                    if time.monotonic() >= deadline or not supervisor.process_matches(running):
                        raise
                    time.sleep(0.025)
            assert status == 200
            receipt = json.loads(raw_receipt)
            assert receipt == json.loads((work / "shadow-receipt.json").read_bytes())
            report_bytes = (work / "shadow-report.json").read_bytes()
            report = json.loads(report_bytes)
            assert receipt["binding"] == {"release_id": identity(release), "fence": running["fence"],
                                          "workload_id": "fixture"}
            assert receipt["config_sha256"] == release["config_sha256"]
            assert receipt["strategy_sha256"] == selected["strategy_sha256"]
            assert receipt["report_sha256"] == digest(report_bytes)
            assert receipt["observations"] == len(selected["events"])
            assert receipt["simulated_fills"] == len(report["trades"]) > 0
            assert receipt["shadow_only"] and receipt["orders_disabled"]
            assert not receipt["live_ready"] and not receipt["deployment_authorized"]
            for path in ("/canary/healthz", "/canary/shadow-receipt"):
                assert request(port, path)[0] == 401
                assert request(port, path, "x" * 64)[0] == 401
            status, body = request(port, "/canary/healthz", token)
            assert status == 503
            assert json.loads(body) == {
                "status": "not_ready", "managed": False, "ready": False, "halted": False,
                "health_state": None, "reconciled": False, "feed_fresh": False,
            }
            assert request(port, "/canary/shadow-receipt", token, "POST")[0] == 405
            assert request(port, "/session/alerts", token)[0] == 404
            assert token.encode() not in report_bytes + raw_receipt
            assert report["simulated_execution"] is not None
        finally:
            stopped = supervisor.stop(state, lock)
            assert stopped["state"]["phase"] == "stopped"
            assert not supervisor.process_matches(running)
        # The exact launch flags alone are not sufficient, even with a
        # valid selected config. The environment must bind the launch.
        result = subprocess.run([str(artifact), "--config", str(config_path),
                                 "--shadow-only", "--orders-disabled"],
                                cwd=work, env={"PATH": os.defpath}, capture_output=True, timeout=5)
        assert result.returncode != 0
        assert (work / "shadow-report.json").read_bytes() == report_bytes
        def invoke(selected_config, output, modify_environment=None, flags=None):
            selected_file = root / "selected-config.json"
            selected_file.write_text(json.dumps(selected_config))
            env = {"PATH": os.defpath, "HOME": str(output), "LANG": "C",
                   "APEXES_CANARY_SHADOW_ONLY": "1", "APEXES_ORDERS_DISABLED": "1",
                   "APEXES_LIVE_TRADING_DISABLED": "1", "APEXES_CANARY_FENCE": "2",
                   "APEXES_CANARY_RELEASE_ID": identity(release),
                   "APEXES_CANARY_CONFIG": str(selected_file)}
            if modify_environment is not None:
                env.update(modify_environment)
            command = [str(artifact), "--config", str(selected_file)]
            command += ["--shadow-only", "--orders-disabled"] if flags is None else flags
            result = subprocess.run(command, cwd=output, env=env, capture_output=True, timeout=5)
            assert result.returncode != 0
            assert token.encode() not in result.stdout + result.stderr

        # The executable independently checks the entire launch contract
        # and validates all observation types before reserving a port.
        refused = root / "refused"
        refused.mkdir(mode=0o700)
        for key, value in [
            ("APEXES_ORDERS_DISABLED", "0"), ("APEXES_LIVE_TRADING_DISABLED", "0"),
            ("APEXES_CANARY_SHADOW_ONLY", "0"), ("APEXES_CANARY_FENCE", "01"),
            ("APEXES_CANARY_CONFIG", "/wrong"), ("APEXES_CANARY_RELEASE_ID", "../wrong"),
            ("APEXES_CANARY_WORKLOAD_ID", "wrong/name"),
        ]:
            invoke(selected, refused, {key: value})
        invoke(selected, refused, flags=["--shadow-only"])
        invoke(selected, refused, flags=["--orders-disabled"])
        invalid_configs = []
        import copy
        for field, value in [
            ("version", 2), ("strategy_sha256", "f" * 64), ("viewer_token_sha256", "bad"),
            ("health_port", 0), ("events", []), ("maker_bps", "-1"),
        ]:
            invalid_configs.append({**selected, field: value})
        for mutate in [
            lambda c: c["events"][0]["Depth"].update(is_snapshot=False),
            lambda c: c["events"][0]["Depth"]["bids"][0].update(price="43"),
            lambda c: c["events"][0]["Depth"]["asks"][0].update(quantity="0"),
            lambda c: c["events"][0]["Depth"]["bids"].append({"price":"41","quantity":"10"}),
            lambda c: c["events"][-1]["Trade"].update(symbol="ETHUSDT"),
            lambda c: c["events"][-1]["Trade"].update(timestamp="2025-01-01T00:00:00Z"),
            lambda c: c["instruments"][0].update(asset_class="Futures"),
            lambda c: c["instruments"].append(c["instruments"][0]),
            lambda c: c.update(unselected_option=True),
        ]:
            changed = copy.deepcopy(selected)
            mutate(changed)
            invalid_configs.append(changed)
        for bad in invalid_configs:
            invoke(bad, refused)
            assert not list(refused.iterdir())
        # Even with valid launch bindings, a previous result must survive.
        invoke(selected, work)
        assert (work / "shadow-report.json").read_bytes() == report_bytes
        assert json.loads((work / "shadow-receipt.json").read_bytes()) == receipt
        # A port collision is not a completed shadow evaluation.
        with socket.socket() as busy:
            busy.bind(("127.0.0.1", 0))
            busy.listen()
            invoke({**selected, "health_port": busy.getsockname()[1]}, refused)
        assert not list(refused.iterdir())
        return {"observations": receipt["observations"], "simulated_fills": receipt["simulated_fills"],
                "native_supervisor": True, "live_ready": False}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    args = parser.parse_args()
    from qualify_bound_native_shadow import qualify_bound
    result = qualify(args.binary)
    result["bound_candidate"] = qualify_bound(args.binary)
    print(json.dumps(result, sort_keys=True))
