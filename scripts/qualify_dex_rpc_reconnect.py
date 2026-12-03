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

from dex_rpc_trace import Trace, parse, MAX_BODY, require
from strategy_recovery_process import run_case
from qualify_strategy_timer_recovery import require_exact_pass

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "crates/apexes-market-data-chain/tests/fixtures/uniswap-v2-finalized-swap.json"
PROTOCOLS = {"v2": FIXTURE, "v3": FIXTURE.with_name("uniswap-v3-finalized-swap.json")}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Proxy(http.server.HTTPServer):
    def __init__(self, endpoint, fixture):
        super().__init__(("127.0.0.1", 0), Handler)
        self.endpoint = endpoint
        self.fixture = fixture
        self.trace = Trace(fixture)
        self.failed = False
        self.opener = urllib.request.build_opener(NoRedirect())

    def process(self, request):
        require(not self.failed, "previous proxy refusal")
        try:
            self.trace.check_request(request)
            if self.trace.inject():
                status, raw = 503, b"{}"
            else:
                data = json.dumps(request).encode("utf-8")
                req = urllib.request.Request(self.endpoint, data=data, headers={"Content-Type": "application/json", "User-Agent": "apexes-dex-qualification"})
                with self.opener.open(req, timeout=10) as response:
                    status = response.status
                    raw = response.read(MAX_BODY + 1)
            self.trace.observe(request, status, raw)
            return status, raw
        except (ValueError, KeyError, TypeError, OSError, RecursionError, OverflowError):
            self.failed = True
            raise

    def verify(self):
        require(not self.failed, "proxy refused unexpected request or reply")
        return self.trace.verify()


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def setup(self):
        super().setup()
        self.connection.settimeout(10)

    def do_POST(self):
        try:
            lengths = self.headers.get_all("Content-Length", [])
            require(len(lengths) == 1 and lengths[0].isascii() and lengths[0].isdigit() and not self.headers.get("Transfer-Encoding"), "invalid request framing")
            length = int(lengths[0])
            if self.path != "/" or not 0 < length <= MAX_BODY:
                raise ValueError("invalid request")
            self.connection.settimeout(10)
            raw = self.rfile.read(length)
            require(len(raw) == length, "incomplete RPC request")
            request = parse(raw)
            status, body = self.server.process(request)
        except (ValueError, KeyError, TypeError, OSError, RecursionError, OverflowError):
            self.server.failed = True
            status, body = 502, b"{}"
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except OSError:
            pass


def run(endpoint, protocol="v2", retained=None):
    parsed = urllib.parse.urlsplit(endpoint)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.fragment:
        raise ValueError("invalid explicit RPC endpoint")
    fixture_raw = PROTOCOLS[protocol].read_bytes()
    fixture = parse(fixture_raw)
    command = ["cargo", "test", "--locked", "-p", "apexes-market-data-chain", "--test", "public_dex_reconnect"]
    env = os.environ.copy()
    env.pop("APEXES_DEX_RPC_URL", None)
    env.pop("APEXES_DEX_QUALIFICATION_PROXY", None)
    subprocess.run(command + ["--no-run"], cwd=ROOT, env=env, check=True, timeout=900)
    with Proxy(endpoint, fixture) as proxy:
        worker = threading.Thread(target=proxy.serve_forever, daemon=True)
        worker.start()
        try:
            env["APEXES_DEX_QUALIFICATION_PROXY"] = f"http://127.0.0.1:{proxy.server_port}"
            name = f"public_{protocol}_reconnect_and_restart"
            result = run_case(command + ["--", name, "--exact", "--ignored", "--nocapture", "--test-threads=1"], cwd=ROOT, env=env, timeout=210)
            require_exact_pass(result.stdout, name, result.returncode)
            summary = proxy.verify()
            receipt = {"qualified": True, "protocol": protocol, **summary}
            if retained is not None:
                from dex_rpc_trace_receipt import encode, retain
                raw = encode(protocol, fixture_raw, proxy.trace.records, result.stdout)
                receipt["receipt_sha256"] = retain(retained, raw)
            print(json.dumps(receipt, sort_keys=True))
        finally:
            proxy.shutdown()
            worker.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--protocol", choices=tuple(PROTOCOLS), default="v2")
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--read-receipt", type=Path)
    parser.add_argument("--sha256")
    args = parser.parse_args()
    if args.read_receipt is not None:
        if args.receipt is not None or args.sha256 is None:
            parser.error("offline review requires --read-receipt and --sha256")
        from dex_rpc_trace_receipt import verify
        print(json.dumps(verify(args.read_receipt, args.sha256, args.protocol,
                                PROTOCOLS[args.protocol].read_bytes()), sort_keys=True))
        return
    if args.sha256 is not None:
        parser.error("--sha256 is offline only")
    endpoint = os.environ.get("APEXES_DEX_RPC_URL")
    if not endpoint:
        parser.error("APEXES_DEX_RPC_URL is required")
    run(endpoint, args.protocol, args.receipt)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, RuntimeError, subprocess.SubprocessError, KeyError, TypeError, RecursionError, OverflowError):
        raise SystemExit("qualification failed; no live Rust qualification recorded") from None
