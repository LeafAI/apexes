#!/usr/bin/env python3
"""Verify, launch or query readiness of the packaged public Futures demo relay.

No exchange credentials, database connections, trading, fallback, or automatic
process supervision. Use trusted source and an owner-controlled installation.
"""
import argparse
import http.client
import json
import os
from pathlib import Path
import re
import runpy
import sys

# Isolated Python (-I) does not include the script directory in sys.path.
# Only the explicitly trusted caller's sibling verifier is interpreted.
native = runpy.run_path(str(Path(__file__).resolve().with_name("run_futures_demo_native.py")))
PROFILE = native["RELAY_PROFILE"]
TOKEN = native["RELAY_TOKEN"]
Refusal = native["Refusal"]
require = native["require"]


def selection(port, instruments):
    require(type(port) is int and 1 <= port <= 65535, "explicit nonzero loopback port required")
    require(type(instruments) is str and len(instruments) <= 75,
            "one to four unique USDT perpetual instruments required")
    symbols = instruments.split(",")
    require(1 <= len(symbols) <= 4 and len(set(symbols)) == len(symbols)
            and all(re.fullmatch(r"[A-Z0-9]{1,14}USDT", symbol, re.ASCII) for symbol in symbols),
            "one to four unique USDT perpetual instruments required")
    return ["--port", str(port), "--instruments", ",".join(sorted(symbols))]


def relay_environment(environ):
    token = environ.get(TOKEN)
    require(type(token) is str and 32 <= len(token) <= 512
            and all(33 <= ord(c) <= 126 and c != "," for c in token),
            "explicit dedicated relay token required")
    allowed = native["BASE_ENV"] | native["TLS_ENV"] | native["VENUE_ENV"] | {TOKEN}
    result = {name: value for name, value in environ.items() if name in allowed}
    result["RUST_BACKTRACE"] = "0"
    return result


def verify(directory, binary_pin, manifest_pin):
    return native["verify_installation"](directory, binary_pin, manifest_pin, profile=PROFILE)


def launch(directory, binary_pin, manifest_pin, port, instruments, environ=None):
    args = selection(port, instruments)
    native["canonical_pin"](manifest_pin)
    env = relay_environment(os.environ if environ is None else environ)
    native["exec_selected"](directory, binary_pin, args, env, manifest_pin, profile=PROFILE)


READINESS_PATH = "/futures-demo/readiness"
READINESS_VERSION = "apexes-futures-demo-relay-readiness-v1"


def readiness(directory, binary_pin, manifest_pin, port, instruments, environ=None):
    """One direct authenticated loopback observation, never a launch or retry."""
    args = selection(port, instruments)
    env = relay_environment(os.environ if environ is None else environ)
    verified = verify(directory, binary_pin, manifest_pin)
    identity = {"x-apexes-network": "futures-demo",
                "x-apexes-product": "binance-usdm-perpetual-v1",
                "x-apexes-symbol-scope": args[-1]}
    # HTTPConnection uses the selected literal loopback IP directly. There
    # is no redirect handler, proxy discovery, configurable URL or fallback.
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        connection.request("GET", READINESS_PATH, headers={
            **identity, "Authorization": "Bearer " + env[TOKEN],
            "Connection": "close", "Cache-Control": "no-store"})
        response = connection.getresponse()
        require(response.status in (200, 503), "relay readiness status refused")
        for name, value in {**identity, "Cache-Control": "no-store"}.items():
            require(response.headers.get_all(name) == [value],
                    "relay readiness response identity refused")
        # The protocol is deliberately bodyless. Refuse an ambiguous or
        # chunked body without consuming attacker-selected response bytes.
        require(response.headers.get_all("Transfer-Encoding") is None
                and response.headers.get_all("Content-Length") == ["0"],
                "relay readiness response must be empty")
        ready = response.status == 200
        return {"version": READINESS_VERSION, "network": identity["x-apexes-network"],
                "product": identity["x-apexes-product"], "symbols": args[-1].split(","),
                "loopback_port": port, "relay_reported_ready": ready,
                "http_status": response.status, "binary_sha256": verified["binary_sha256"],
                "manifest_sha256": verified["manifest_sha256"],
                "local_installation_verified": True, "stream_coverage_verified": False,
                "running_binary_identity_verified": False, "execution_authorized": False,
                "authenticated_demo_qualification_claimed": False}
    except (OSError, http.client.HTTPException):
        raise Refusal("relay readiness query failed") from None
    finally:
        connection.close()


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("action", choices=("verify", "launch", "readiness"))
    p.add_argument("--install", type=Path)
    p.add_argument("--binary-sha256", required=True)
    p.add_argument("--manifest-sha256", required=True)
    p.add_argument("--port", type=int)
    p.add_argument("--instruments")
    return p


def main():
    args = parser().parse_args()
    directory = args.install.absolute() if args.install else Path(__file__).absolute().parent
    try:
        if args.action == "verify":
            require(args.port is None and args.instruments is None,
                    "offline verification accepts no launch selection")
            print(json.dumps(verify(directory, args.binary_sha256, args.manifest_sha256),
                             sort_keys=True, indent=2))
            return 0
        if args.action == "readiness":
            report = readiness(directory, args.binary_sha256, args.manifest_sha256,
                               args.port, args.instruments)
            print(json.dumps(report, sort_keys=True, indent=2))
            return 0 if report["relay_reported_ready"] else 3
        launch(directory, args.binary_sha256, args.manifest_sha256, args.port, args.instruments)
    except (Refusal, OSError, ValueError, TypeError, RecursionError):
        # Never print the token or arbitrary selected path/arguments.
        print("Futures demo relay selection refused; inspect the trusted package and explicit scope",
              file=sys.stderr)
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
