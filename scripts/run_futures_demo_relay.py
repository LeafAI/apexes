#!/usr/bin/env python3
"""Verify or explicitly launch the separately packaged public Futures demo relay.

No exchange credentials, database connections, trading, fallback, or automatic
process supervision. Use trusted source and an owner-controlled installation.
"""
import argparse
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


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("action", choices=("verify", "launch"))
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
        launch(directory, args.binary_sha256, args.manifest_sha256, args.port, args.instruments)
    except (Refusal, OSError, ValueError, TypeError, RecursionError):
        # Never print the token or arbitrary selected path/arguments.
        print("Futures demo relay selection refused; inspect the trusted package and explicit scope",
              file=sys.stderr)
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
