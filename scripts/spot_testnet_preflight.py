#!/usr/bin/env python3
"""Local-only launcher checks plus an unsigned, fixed Testnet clock read."""
import argparse
import http.client
import json
import math
import os
from pathlib import Path
import re
import signal
import socket
import ssl
import stat
import subprocess
import sys
import time

from production_release_gate import identity, open_directory, read_regular, unique_pairs

HOST = "testnet.binance.vision"
MAX_CONFIG = 32 * 1024
KEY = re.compile(r"[A-Za-z0-9]{64}")
MAX_CLOCK_BODY = 4096
CLOCK_BUDGET = 35
MAX_ADDRESSES = 8
MAX_RTT_MS = 1000
MAX_OFFSET_MS = 4000
DB_NAME = "apexes_live"


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def parse_credentials(raw, *, section_name="testnet"):
    import yaml
    # Refuse aliases and duplicate keys rather than silently taking the
    # last value or expanding an unbounded alias graph.
    class StrictLoader(yaml.SafeLoader):
        def compose_node(self, parent, index):
            if self.check_event(yaml.AliasEvent):
                raise ValueError("credential aliases refused")
            return super().compose_node(parent, index)

        def construct_mapping(self, node, deep=False):
            result = {}
            for key_node, value_node in node.value:
                key = self.construct_object(key_node, deep=deep)
                require(type(key) is str and key not in result and key != "<<",
                        "invalid or duplicate credential key")
                result[key] = self.construct_object(value_node, deep=deep)
            return result
    try:
        config = yaml.load(raw.decode("utf-8"), Loader=StrictLoader)
        require(type(config) is dict, "invalid credential document")
        section = config[section_name]["hmac-sha256"]
        require(type(section) is dict, "invalid Testnet HMAC section")
        values = (section["api-key"], section["secret-key"])
        require(all(type(value) is str and KEY.fullmatch(value) for value in values),
                "expected two 64-character Testnet HMAC strings")
        return values
    except (yaml.YAMLError, KeyError, TypeError, AttributeError, RecursionError) as error:
        raise ValueError("invalid credential document") from error


def credentials(path, *, section_name="testnet"):
    path = Path(path).absolute()
    parent = open_directory(path.parent)
    try:
        parent_before = identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            meta = os.fstat(fd)
            require(meta.st_uid == os.geteuid() and stat.S_IMODE(meta.st_mode) == 0o600,
                    "credential file must be owned by caller with mode 0600")
            before = identity(meta)
            raw = bytearray()
            read_regular(fd, MAX_CONFIG, raw.extend)
            values = (parse_credentials(raw) if section_name == "testnet"
                      else parse_credentials(raw, section_name=section_name))
            require(before == identity(os.fstat(fd)) ==
                    identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)),
                    "credential file changed")
            require(parent_before == identity(os.fstat(parent)) == identity(path.parent.lstat()),
                    "credential parent changed")
            return values
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def evaluate_clock(raw, status, wall_start, wall_end, elapsed):
    require(status == 200 and 0 < len(raw) <= MAX_CLOCK_BODY, "invalid Testnet clock response")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs)
    require(type(value) is dict and set(value) == {"serverTime"} and
            type(value["serverTime"]) is int and 0 < value["serverTime"] < 10**15,
            "invalid Testnet server time")
    require(all(math.isfinite(t) for t in (wall_start, wall_end, elapsed)) and
            0 <= elapsed <= MAX_RTT_MS / 1000 and wall_end >= wall_start,
            "invalid Testnet timing sample")
    require(abs((wall_end - wall_start) - elapsed) <= 0.1, "wall clock changed during sample")
    offset = (wall_start + wall_end) * 500 - value["serverTime"]
    # Conservatively include half the measured round-trip uncertainty.
    require(abs(offset) + elapsed * 500 <= MAX_OFFSET_MS, "Testnet clock outside safe bound")
    return round(offset)


def clock_sample(address, context):
    # Connect by address but preserve TLS SNI and hostname verification.
    with socket.create_connection((address, 443), timeout=4) as sock:
        with context.wrap_socket(sock, server_hostname=HOST) as tls:
            tls.settimeout(4)
            connection = http.client.HTTPSConnection(HOST, 443, timeout=4)
            try:
                # HTTPSConnection is not a context manager on all supported
                # Python runtimes; close it explicitly while retaining the
                # pinned-IP socket and hostname-verified TLS session.
                connection.sock = tls
                wall_start = time.time()
                start = time.monotonic()
                connection.request("GET", "/api/v3/time")
                response = connection.getresponse()
                try:
                    raw = response.read(MAX_CLOCK_BODY + 1)
                    status = response.status
                finally:
                    response.close()
                elapsed = time.monotonic() - start
                wall_end = time.time()
            finally:
                connection.close()
    return evaluate_clock(raw, status, wall_start, wall_end, elapsed)


class ClockDeadline(ValueError):
    pass


def clock():
    # Launcher is a POSIX CLI, run on its main thread. A single alarm
    # bounds DNS, all connection attempts, TLS and the response read.
    def expired(*_):
        raise ClockDeadline("clock budget expired")
    previous = signal.signal(signal.SIGALRM, expired)
    signal.alarm(CLOCK_BUDGET)
    try:
        addresses = sorted({entry[4][0] for entry in
                            socket.getaddrinfo(HOST, 443, socket.AF_INET, socket.SOCK_STREAM)})
        require(0 < len(addresses) <= MAX_ADDRESSES, "unexpected Testnet DNS address count")
        context = ssl.create_default_context()
        deadline = time.monotonic() + CLOCK_BUDGET
        for address in addresses:
            if time.monotonic() >= deadline:
                break
            try:
                return clock_sample(address, context)
            except ClockDeadline:
                raise
            except (OSError, ValueError, http.client.HTTPException, RecursionError):
                continue
        raise ValueError("no safe Testnet clock sample")
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previous)


def database_query(database, statement):
    # Match the GUI's default localhost connection. No inherited PG*
    # overrides, service files, password prompts or user psqlrc.
    require(database in ("postgres", DB_NAME), "unexpected database selection")
    env = {"PATH": os.environ.get("PATH", os.defpath), "LC_ALL": "C",
           "PGPASSWORD": "apexes", "PGCONNECT_TIMEOUT": "3", "PGSSLMODE": "disable"}
    result = subprocess.run(
        ["psql", "-X", "-w", "-qAt", "-v", "ON_ERROR_STOP=1", "-h", "localhost",
         "-p", "5432", "-U", "apexes", "-d", database, "-c", statement],
        env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL, timeout=6, check=False,
    )
    require(result.returncode == 0 and len(result.stdout) <= 128,
            "local PostgreSQL connection or query failed")
    return result.stdout.decode("ascii").strip()


def database_ready():
    result = database_query(DB_NAME, "SELECT current_database() || ':' || current_user;")
    require(result == DB_NAME + ":apexes", "unexpected local database identity")


def database_exists():
    result = database_query("postgres", "SELECT count(*) FROM pg_database WHERE datname='apexes_live';")
    require(result in ("0", "1"), "unexpected database inventory result")
    return result == "1"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    credential = sub.add_parser("credentials", help="internal launcher pipe only; emits secret strings")
    credential.add_argument("path", type=Path)
    sub.add_parser("clock")
    sub.add_parser("database-ready")
    sub.add_parser("database-exists")
    sub.add_parser("database-create")
    sub.add_parser("_clock-worker")
    args = parser.parse_args()
    try:
        if args.action == "credentials":
            print(*credentials(args.path), sep="\n")
        elif args.action == "clock":
            # The parent deadline also covers a stuck native DNS resolver.
            result = subprocess.run([sys.executable, __file__, "_clock-worker"],
                                    stdin=subprocess.DEVNULL, capture_output=True,
                                    timeout=CLOCK_BUDGET + 2, check=False)
            require(result.returncode == 0 and re.fullmatch(rb"-?[0-9]{1,4}\n", result.stdout),
                    "Testnet clock worker refused")
            print(result.stdout.decode("ascii").strip())
        elif args.action == "_clock-worker":
            print(clock())
        elif args.action == "database-ready":
            database_ready()
        elif args.action == "database-exists":
            print("yes" if database_exists() else "no")
        else:
            # Normal startup only; never overwrite or drop a database.
            require(not database_exists(), "database already exists")
            require(database_query("postgres", "CREATE DATABASE apexes_live;") == "",
                    "unexpected database creation response")
            database_ready()
    except (ValueError, OSError, TypeError, ImportError, KeyError, RecursionError,
            OverflowError, subprocess.SubprocessError, http.client.HTTPException):
        print("Spot Testnet preflight refused: " + args.action, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
