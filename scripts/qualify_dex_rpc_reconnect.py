#!/usr/bin/env python3
"""Bounded opt-in live Ethereum V2/V3 retry/restart qualification (read-only).

Forward actual JSON-RPC replies, injecting exactly one late HTTP 503. Never
log credentials or upstream bodies. The Rust assertions and proxy request
sequence must both pass; a Python-only probe is not Rust qualification.
"""
import argparse
import http.server
import json
import os
from pathlib import Path
import subprocess
import threading
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "crates/apexes-market-data-chain/tests/fixtures/uniswap-v2-finalized-swap.json"
PROTOCOLS = {"v2": FIXTURE, "v3": FIXTURE.with_name("uniswap-v3-finalized-swap.json")}
MAX_BODY = 2 * 1024 * 1024
MAX_REQUESTS = 40
ALLOWED = {"eth_chainId", "eth_getBlockByNumber", "eth_getLogs", "eth_call"}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Proxy(http.server.HTTPServer):
    def __init__(self, endpoint, fixture):
        super().__init__(("127.0.0.1", 0), Handler)
        self.endpoint = endpoint
        self.fixture = fixture
        self.trace = []
        self.faults = 0
        self.opener = urllib.request.build_opener(NoRedirect())

    def process(self, request):
        if len(self.trace) >= MAX_REQUESTS:
            raise ValueError("request budget exceeded")
        method = request.get("method")
        params = request.get("params")
        if method not in ALLOWED or not isinstance(params, list):
            raise ValueError("unexpected RPC")
        # Fail after real log and three metadata replies, on quote decimals
        # in the retained block; the next attempt must read the whole block.
        log_hash = self.fixture["block"]["hash"]
        target = {"to": self.fixture["token0"]["address"], "data": "0x313ce567"}
        fault = (method == "eth_call" and len(params) == 2 and params[0] == target
                 and params[1] == {"blockHash": log_hash, "requireCanonical": True}
                 and self.faults == 0)
        self.trace.append((method, params, fault))
        if fault:
            self.faults += 1
            return 503, b"{}"
        data = json.dumps(request).encode()
        req = urllib.request.Request(self.endpoint, data=data, headers={"Content-Type": "application/json", "User-Agent": "apexes-dex-qualification"})
        with self.opener.open(req, timeout=10) as response:
            result = response.read(MAX_BODY + 1)
            if len(result) > MAX_BODY:
                raise ValueError("RPC response exceeds bound")
            return response.status, result

    def verify(self):
        first = self.fixture["block"]["hash"]
        logs = [params[0]["blockHash"] for method, params, _ in self.trace if method == "eth_getLogs"]
        if self.faults != 1 or len(logs) != 3 or logs[:2] != [first, first] or logs[2] == first:
            raise ValueError("missing retry or restart log continuity evidence")
        fault_index = next(i for i, (_, _, fault) in enumerate(self.trace) if fault)
        if self.trace[fault_index + 1][0] != "eth_chainId":
            raise ValueError("retry did not restart the whole poll")
        return {"injected_503": self.faults, "rpc_requests": len(self.trace), "log_block_hashes": logs}


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        try:
            length = int(self.headers["Content-Length"])
            if self.path != "/" or not 0 < length <= MAX_BODY:
                raise ValueError("invalid request")
            self.connection.settimeout(10)
            request = json.loads(self.rfile.read(length))
            status, body = self.server.process(request)
        except (ValueError, KeyError, TypeError, OSError, urllib.error.URLError):
            status, body = 502, b"{}"
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except OSError:
            pass


def run(endpoint, protocol="v2"):
    parsed = urllib.parse.urlsplit(endpoint)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.fragment:
        raise ValueError("invalid explicit RPC endpoint")
    fixture = json.loads(PROTOCOLS[protocol].read_text())
    command = ["cargo", "test", "--locked", "-p", "apexes-market-data-chain", "--test", "public_dex_reconnect"]
    subprocess.run(command + ["--no-run"], cwd=ROOT, check=True, timeout=900)
    with Proxy(endpoint, fixture) as proxy:
        worker = threading.Thread(target=proxy.serve_forever, daemon=True)
        worker.start()
        try:
            env = os.environ.copy()
            env.pop("APEXES_DEX_RPC_URL", None)
            env["APEXES_DEX_QUALIFICATION_PROXY"] = f"http://127.0.0.1:{proxy.server_port}"
            subprocess.run(command + ["--", f"public_{protocol}_reconnect_and_restart", "--exact", "--ignored", "--nocapture", "--test-threads=1"], cwd=ROOT, env=env, check=True, timeout=210)
            print(json.dumps({"qualified": True, "protocol": protocol, **proxy.verify()}, sort_keys=True))
        finally:
            proxy.shutdown()
            worker.join()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--protocol", choices=tuple(PROTOCOLS), default="v2")
    args = parser.parse_args()
    endpoint = os.environ.get("APEXES_DEX_RPC_URL")
    if not endpoint:
        parser.error("APEXES_DEX_RPC_URL is required")
    try:
        run(endpoint, args.protocol)
    except (ValueError, OSError, subprocess.SubprocessError):
        raise SystemExit("qualification failed; no live Rust qualification recorded") from None
