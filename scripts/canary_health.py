#!/usr/bin/env python3
"""Collect authenticated, bounded runtime health evidence for a shadow canary.

The collector never launches processes, routes work or authorizes deployment.
It records what the authenticated engine health endpoint reports and leaves
operator shadow-only attestation explicit in the invocation.
"""
import argparse
import json
import math
import os
import ssl
import stat
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from canary_health_transport import parse_health_url, prepare_transport
from canary_release import Journal, identity, read_document, release, require
from production_release_gate import unique_pairs

TOKEN_LIMIT = 4096
MAX_DURATION = 600
MIN_DURATION = 30
MAX_INTERVAL = 10
MIN_INTERVAL = 0.1
MAX_SAMPLES = 100_000


def read_token(path):
    """Read a singly-linked, private regular token file without following links."""
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = os.fstat(fd)
            require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1,
                    "token must be a singly linked regular file")
            require(before.st_uid == os.getuid(), "token file must be owned by the collector user")
            require(before.st_mode & 0o077 == 0, "token file permissions must be 0600 or stricter")
            require(before.st_size <= TOKEN_LIMIT, "oversized token file")
            chunks = bytearray()
            while len(chunks) <= TOKEN_LIMIT:
                block = os.read(fd, min(1024, TOKEN_LIMIT + 1 - len(chunks)))
                if not block:
                    break
                chunks.extend(block)
            after = os.fstat(fd)
            named = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
            require((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) ==
                    (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns) ==
                    (named.st_dev, named.st_ino, named.st_size, named.st_mtime_ns),
                    "token file identity changed")
            token = bytes(chunks).decode("ascii").strip()
            require(16 <= len(token) <= TOKEN_LIMIT
                    and all(33 <= ord(character) <= 126 for character in token), "invalid token")
            return token
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def percentile_99(values):
    if not values:
        return 60_001
    ordered = sorted(values)
    return ordered[math.ceil(0.99 * len(ordered)) - 1]


class NoRedirect(urllib.request.HTTPRedirectHandler):
    """Do not forward a bearer credential to a redirected endpoint."""

    def redirect_request(self, request, file_pointer, code, message, headers, new_url):
        return None


def sample(url, token, timeout, ssl_context=None):
    parsed, _port = parse_health_url(url)
    if parsed.scheme == "https":
        require(isinstance(ssl_context, ssl.SSLContext),
                "HTTPS health sampling requires a validated mutual TLS context")
    else:
        require(ssl_context is None, "TLS context is not valid for loopback HTTP")
    request = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}",
                                                   "Accept": "application/json"})
    started = time.monotonic_ns()
    try:
        handlers = [urllib.request.ProxyHandler({}), NoRedirect]
        if parsed.scheme == "https":
            handlers.append(urllib.request.HTTPSHandler(context=ssl_context))
        opener = urllib.request.build_opener(*handlers)
        with opener.open(request, timeout=timeout) as response:
            status = response.status
            if response.headers.get_content_type() != "application/json":
                return False, None, 60_001
            raw = response.read(16_385)
            if len(raw) > 16_384:
                return False, None, 60_001
        elapsed = max(0, (time.monotonic_ns() - started) // 1_000_000)
        if status != 200:
            return False, None, elapsed
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs)
        healthy = (type(value) is dict and value.get("status") == "ok"
                   and value.get("managed") is True and value.get("ready") is True
                   and value.get("halted") is False and value.get("health_state") == "Running"
                   and value.get("reconciled") is True and value.get("feed_fresh") is True)
        return healthy, value, elapsed
    except urllib.error.HTTPError as error:
        if error.code in (401, 403):
            raise PermissionError("authenticated health request was refused") from None
        elapsed = max(0, (time.monotonic_ns() - started) // 1_000_000)
        return False, None, elapsed
    except (urllib.error.URLError, TimeoutError, OSError, ValueError, UnicodeError):
        elapsed = max(0, (time.monotonic_ns() - started) // 1_000_000)
        return False, None, elapsed


def collect(database, genesis, candidate, generation, url, token_file,
            duration, interval, shadow_only, ca_file=None, ca_sha256=None,
            client_cert_file=None, client_key_file=None):
    require(shadow_only is True, "explicit shadow-only confirmation required")
    require(type(generation) is int and 0 <= generation <= 9999, "invalid generation")
    require(type(duration) is int and MIN_DURATION <= duration <= MAX_DURATION,
            "duration must be 30–600 seconds")
    require(type(interval) in (int, float) and MIN_INTERVAL <= interval <= MAX_INTERVAL,
            "interval must be 0.1–10 seconds")
    expected_samples = int(duration / interval) + 1
    require(100 <= expected_samples <= MAX_SAMPLES, "sampling schedule must yield 100–100000 samples")
    selected = release(candidate)
    state = Journal.inspect_existing(database, genesis)
    require(state["generation"] == generation and state["candidate"] == selected,
            "candidate does not match the current staged policy")
    transport = prepare_transport(
        url, ca_file=ca_file, ca_sha256=ca_sha256,
        client_cert_file=client_cert_file, client_key_file=client_key_file,
    )
    token = read_token(token_file)
    start = int(time.time())
    deadline = time.monotonic() + duration
    latencies = []
    errors = 0
    feed_fresh = True
    reconciled = True
    samples = 0
    while True:
        healthy, observation, latency = sample(
            url, token, timeout=min(5.0, max(1.0, interval * 4)),
            ssl_context=transport.ssl_context)
        samples += 1
        latencies.append(latency)
        if not healthy:
            errors += 1
            feed_fresh = False
            reconciled = False
        else:
            feed_fresh = feed_fresh and observation["feed_fresh"]
            reconciled = reconciled and observation["reconciled"]
        now = time.monotonic()
        if now >= deadline:
            break
        time.sleep(min(interval, max(0, deadline - now)))
    end = int(time.time())
    # Re-read the policy after sampling; a staged candidate cannot be silently
    # substituted while the evidence window is being observed.
    require(Journal.inspect_existing(database, genesis) == state, "policy changed during health window")
    require(samples >= 100, "fewer than 100 health samples collected")
    return {
        "release_id": identity(selected),
        "generation": generation,
        "start": start,
        "end": end,
        "samples": samples,
        "errors": errors,
        "p99_ms": percentile_99(latencies),
        "feed_fresh": bool(feed_fresh and errors == 0),
        "reconciled": bool(reconciled and errors == 0),
        "shadow_only": True,
        "transport": transport.receipt,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--genesis-release", type=Path, required=True)
    parser.add_argument("--candidate-release", type=Path, required=True)
    parser.add_argument("--generation", type=int, required=True)
    parser.add_argument("--url", required=True, help="authenticated /canary/healthz URL")
    parser.add_argument("--token-file", type=Path, required=True)
    parser.add_argument("--ca-file", type=Path,
                        help="private PEM CA bundle for remote mutual TLS HTTPS")
    parser.add_argument("--ca-sha256", help="SHA-256 pin of the exact CA bundle bytes")
    parser.add_argument("--client-cert-file", type=Path,
                        help="private PEM client certificate for mutual TLS HTTPS")
    parser.add_argument("--client-key-file", type=Path,
                        help="private PEM client key for mutual TLS HTTPS")
    parser.add_argument("--duration", type=int, default=30)
    parser.add_argument("--interval", type=float, default=0.25)
    parser.add_argument("--confirm-shadow-only", action="store_true", required=True,
                        help="attest that this observation is for isolated shadow workloads only")
    args = parser.parse_args()
    try:
        receipt = collect(args.database, read_document(args.genesis_release),
                          read_document(args.candidate_release), args.generation,
                          args.url, args.token_file, args.duration, args.interval,
                          args.confirm_shadow_only, args.ca_file, args.ca_sha256,
                          args.client_cert_file, args.client_key_file)
    except (ValueError, TypeError, KeyError, OSError, PermissionError, RuntimeError) as error:
        print(f"Canary health collection refused: {error}", file=sys.stderr)
        return 1
    print(json.dumps(receipt, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
