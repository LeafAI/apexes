#!/usr/bin/env python3
"""Read-only Linux-local, process-attributed shadow workload health evidence.

This is deliberately not a promotion receipt: a single selected workload
cannot establish complete candidate-cohort coverage or deployment authority.
"""
import argparse
import hashlib
import ipaddress
import os
from pathlib import Path
import re
import secrets
import sqlite3
import socket
import sys
import time
import uuid

import canary_audit as audit
import canary_cohort_executor as cohort
import canary_health as health
import canary_release as policy
import canary_supervisor as supervisor

MAX_TCP_TABLE = 4 * 1024 * 1024
MAX_FDS = 4096
MAX_BODY = 16384
MAX_SELECTION = 4096
DEADLINE = 2.0
require = audit.require


def exact(value, keys):
    require(type(value) is dict and set(value) == set(keys), "invalid fields")


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def boot_id():
    require(sys.platform == "linux", "Linux process attribution required")
    return str(uuid.UUID(Path("/proc/sys/kernel/random/boot_id").read_text().strip()))


def selection(raw):
    value = audit.parse(raw, MAX_SELECTION)
    exact(value, ("schema_version", "cohort_id", "cohort_sha256",
                  "workload_id", "boot_id", "port"))
    require(type(value["schema_version"]) is int and value["schema_version"] == 1,
            "unsupported selection")
    for name in ("cohort_id", "workload_id"):
        require(type(value[name]) is str and cohort.IDENT.fullmatch(value[name]),
                "invalid selected identity")
    audit.sha(value["cohort_sha256"])
    require(type(value["boot_id"]) is str and str(uuid.UUID(value["boot_id"])) == value["boot_id"],
            "invalid boot identity")
    require(type(value["port"]) is int and 1 <= value["port"] <= 65535,
            "invalid port")
    return value


def file_key(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


class Binding:
    """Retain only selected process and artifact identities, never /proc environ."""

    def __init__(self, selected, state_root, artifact_root, database, genesis):
        self.selected = selected
        self.database = database
        self.genesis = genesis
        self.path = cohort.receipt_path(state_root, selected["cohort_id"])
        self.receipt = self.read_cohort()
        require(self.receipt["phase"] == "running", "cohort not running")
        entries = [item for item in self.receipt["workloads"]
                   if item["workload_id"] == selected["workload_id"]]
        require(len(entries) == 1 and entries[0]["role"] == "candidate"
                and entries[0]["started"], "selected candidate not running")
        self.entry = entries[0]
        self.pid = self.entry["pid"]
        self.state_path, _, _ = cohort.workload_paths(self.path.parent, None,
                                                     selected["workload_id"])
        self.policy = policy.Journal.inspect_existing(database, genesis)
        require(self.policy["candidate"] is not None
                and self.policy["generation"] == self.receipt["generation"]
                and digest(policy.canonical(self.policy).encode()) == self.receipt["policy_state_sha256"]
                and policy.identity(self.policy["candidate"]) == self.entry["release_id"],
                "cohort policy mismatch")
        self.artifact_root = artifact_root
        self.artifact, self.config = supervisor.artifact_paths(artifact_root, self.policy["candidate"])
        self.artifact_key = file_key(self.artifact.lstat())
        self.config_key = file_key(self.config.lstat())
        self.check()

    def read_cohort(self):
        with audit.pinned_regular(self.path, cohort.MAX_RECEIPT,
                                  self.selected["cohort_sha256"]) as (raw, _):
            return cohort.validate_receipt(audit.parse(raw, cohort.MAX_RECEIPT),
                                           self.selected["cohort_id"])

    def check(self, complete=False):
        require(boot_id() == self.selected["boot_id"], "kernel boot changed")
        state = supervisor.read_state(self.state_path)
        require(state["phase"] == "running" and cohort.state_matches_entry(state, self.entry)
                and self.entry["process_start"].startswith("linux:")
                and supervisor.process_matches(state), "candidate process changed")
        proc = Path(f"/proc/{self.pid}")
        require(proc.stat().st_uid == os.geteuid(), "candidate must run as collector user")
        require((proc / "ns/net").stat().st_ino == Path("/proc/self/ns/net").stat().st_ino,
                "candidate network namespace differs")
        # A shebang/interpreter or a replaced executable does not establish
        # the native candidate identity. Do not follow a selected path alone.
        require(file_key((proc / "exe").stat()) == self.artifact_key
                and file_key(self.artifact.lstat()) == self.artifact_key
                and file_key(self.config.lstat()) == self.config_key,
                "candidate executable or selected files changed")
        if complete:
            require(self.read_cohort() == self.receipt
                    and policy.Journal.inspect_existing(self.database, self.genesis) == self.policy,
                    "cohort or staged policy changed")
            # Rehash the selected artifact/config through the existing admission path.
            require(supervisor.artifact_paths(self.artifact_root, self.policy["candidate"])
                    == (self.artifact, self.config), "selected artifact paths changed")

    def owns_connection(self, connection):
        """Match the exact established server-side tuple and socket inode."""
        self.check()
        local = connection.getsockname()
        remote = connection.getpeername()
        require(local[0] == remote[0] == "127.0.0.1"
                and remote[1] == self.selected["port"], "wrong connection tuple")

        def address(pair):
            return ipaddress.IPv4Address(pair[0]).packed[::-1].hex().upper() + f":{pair[1]:04X}"

        proc = Path(f"/proc/{self.pid}")
        with (proc / "net/tcp").open("rb") as stream:
            raw = stream.read(MAX_TCP_TABLE + 1)
        require(len(raw) <= MAX_TCP_TABLE, "TCP table exceeds observation bound")
        matches = []
        for line in raw.decode("ascii").splitlines()[1:]:
            fields = line.split()
            require(len(fields) >= 10, "invalid kernel TCP row")
            if fields[1] == address(remote) and fields[2] == address(local) and fields[3] == "01":
                require(fields[9].isdigit(), "invalid socket inode")
                if int(fields[9]) > 0:
                    matches.append(f"socket:[{fields[9]}]")
        if len(matches) != 1:
            return False
        # Only inspect socket link identity; never open candidate descriptors.
        found = False
        with os.scandir(proc / "fd") as entries:
            for index, entry in enumerate(entries):
                require(index < MAX_FDS, "candidate descriptor bound exceeded")
                try:
                    found |= os.readlink(entry.path) == matches[0]
                except FileNotFoundError:
                    continue
        self.check()
        return found


def remaining(deadline):
    value = deadline - time.monotonic()
    require(value > 0, "health observation timed out")
    return value


def read_response(sock, deadline):
    """Read a bounded HTTP/1.1 response with a total monotonic deadline."""
    raw = bytearray()
    while b"\r\n\r\n" not in raw:
        sock.settimeout(remaining(deadline))
        chunk = sock.recv(4096)
        require(chunk, "truncated HTTP headers")
        raw.extend(chunk)
        require(len(raw) <= 32768, "oversized HTTP response headers")
    header, body = raw.split(b"\r\n\r\n", 1)
    require(len(header) <= 16384, "oversized HTTP headers")
    lines = header.decode("ascii").split("\r\n")
    status = re.fullmatch(r"HTTP/1\.1 ([1-5][0-9]{2}) [ -~]*", lines[0])
    require(status is not None and len(lines) <= 65, "invalid HTTP status or headers")
    headers = {}
    for line in lines[1:]:
        name, sep, value = line.partition(":")
        name = name.lower()
        require(sep and re.fullmatch(r"[a-z0-9-]+", name) and name not in headers
                and all(32 <= ord(c) <= 126 for c in value), "invalid or duplicate HTTP header")
        headers[name] = value.strip()
    length = headers.get("content-length", "")
    require(re.fullmatch(r"[0-9]{1,5}", length) and int(length) <= MAX_BODY
            and "transfer-encoding" not in headers
            and headers.get("content-encoding", "identity").lower() == "identity"
            and headers.get("connection", "keep-alive").lower() == "keep-alive",
            "persistent bounded response required")
    size = int(length)
    while len(body) < size:
        sock.settimeout(remaining(deadline))
        chunk = sock.recv(min(4096, size - len(body)))
        require(chunk, "truncated HTTP body")
        body.extend(chunk)
    require(len(body) == size, "unexpected response bytes")
    return int(status.group(1)), headers, bytes(body)


def attributed_request(binding, token, path):
    """Never send the bearer until the selected candidate owns the connection.

    A persistent connection is mandatory so the accepted socket can be checked
    again after the complete response. No redirect, proxy or DNS resolution.
    """
    require(path in ("/canary/healthz", "/canary/shadow-receipt"), "unsupported read-only endpoint")
    start = time.monotonic_ns()
    deadline = time.monotonic() + DEADLINE
    port = binding.selected["port"]
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(remaining(deadline))
        sock.connect(("127.0.0.1", port))
        # Wait for the server accept, without sending credentials.
        while not binding.owns_connection(sock):
            time.sleep(min(0.01, remaining(deadline)))
        headers = [f"GET {path} HTTP/1.1", f"Host: 127.0.0.1:{port}",
                   "Accept: application/json", "Accept-Encoding: identity", "Connection: keep-alive"]
        if token is not None:
            require(type(token) is str and 16 <= len(token) <= health.TOKEN_LIMIT
                    and all(33 <= ord(c) <= 126 for c in token), "invalid token")
            headers.append("Authorization: Bearer " + token)
        sock.settimeout(remaining(deadline))
        sock.sendall(("\r\n".join(headers) + "\r\n\r\n").encode("ascii"))
        status, headers, raw = read_response(sock, deadline)
        require(binding.owns_connection(sock), "candidate lost response connection")
        remaining(deadline)
        return status, headers, raw, (time.monotonic_ns() - start) // 1_000_000


def request(binding, token, expect_denied=False):
    status, headers, raw, latency_ms = attributed_request(binding, token, "/canary/healthz")
    if token is None or expect_denied:
        require(status in (401, 403), "endpoint did not refuse invalid authentication")
        return None
    require(status in (200, 503)
            and headers.get("content-type", "").split(";", 1)[0].strip() == "application/json",
            "authenticated health response refused")
    body = audit.parse(raw, MAX_BODY)
    exact(body, ("status", "managed", "ready", "halted", "health_state",
                 "reconciled", "feed_fresh"))
    for flag in ("managed", "ready", "halted", "reconciled", "feed_fresh"):
        require(type(body[flag]) is bool, "invalid health flag")
    require(body["health_state"] is None or
            body["health_state"] in ("Initializing", "Reconciling", "Running", "Degraded", "Halted"),
            "unknown health state")
    ready = body["managed"] and not body["halted"] and body["health_state"] == "Running"
    require(body["ready"] == ready and body["reconciled"] == ready
            and body["feed_fresh"] == ready
            and (status, body["status"]) == ((200, "ok") if ready else (503, "not_ready")),
            "inconsistent engine health projection")
    return {"received_at_ns": time.time_ns(),
            "latency_ms": latency_ms,
            "http_status": status, "ready": ready, "response_sha256": digest(raw)}


def collect(binding, token, duration, interval_ms, sampler=request):
    require(type(duration) is int and 30 <= duration <= 600
            and type(interval_ms) is int and 100 <= interval_ms <= 1000
            and duration * 1000 // interval_ms >= 100, "invalid sampling schedule")
    binding.check(complete=True)
    wrong_token = secrets.token_hex(32)
    require(wrong_token != token, "invalid challenge selection")
    sampler(binding, None)
    sampler(binding, wrong_token, expect_denied=True)
    start_wall, start = time.time_ns(), time.monotonic()
    deadline = start + duration
    observations = []
    while True:
        observations.append(sampler(binding, token))
        require(len(observations) <= 6001, "sampling bound exceeded")
        now = time.monotonic()
        if now >= deadline:
            break
        time.sleep(min(interval_ms / 1000, deadline - now))
    # A second unauthenticated challenge prevents accidental admission of
    # an endpoint that removed its application authentication during the run.
    sampler(binding, None)
    sampler(binding, wrong_token, expect_denied=True)
    end_wall = time.time_ns()
    binding.check(complete=True)
    require(len(observations) >= 100 and end_wall >= start_wall + duration * 10**9,
            "incomplete health window")
    require(all(start_wall <= row["received_at_ns"] <= end_wall for row in observations)
            and all(a["received_at_ns"] <= b["received_at_ns"]
                    for a, b in zip(observations, observations[1:])), "noncausal health clock")
    errors = sum(not row["ready"] for row in observations)
    return {
        "schema_version": 1, "kind": "local_candidate_workload_health",
        "cohort_id": binding.selected["cohort_id"],
        "cohort_sha256": binding.selected["cohort_sha256"],
        "generation": binding.receipt["generation"],
        "policy_state_sha256": binding.receipt["policy_state_sha256"],
        "workload_id": binding.entry["workload_id"], "release_id": binding.entry["release_id"],
        "pid": binding.pid, "process_start": binding.entry["process_start"],
        "fence": binding.entry["fence"], "boot_id": binding.selected["boot_id"],
        "start_ns": start_wall, "end_ns": end_wall,
        "samples": observations, "sample_count": len(observations), "not_ready_count": errors,
        "p99_ms": health.percentile_99([row["latency_ms"] for row in observations]),
        "selected_artifact_and_config_verified": True,
        "candidate_connection_attributed": True,
        "unauthenticated_challenges_refused": True,
        "wrong_bearer_challenges_refused": True,
        "configuration_consumption_independently_verified": False,
        "whole_cohort_coverage": False, "deployment_authorized": False,
        "execution_authorized": False, "shadow_only": True,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "state-root", "artifact-root", "database", "genesis-release", "token-file"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--selection-sha256", required=True)
    parser.add_argument("--duration", type=int, default=30)
    parser.add_argument("--interval-ms", type=int, default=200)
    args = parser.parse_args()
    try:
        with audit.pinned_regular(args.selection, MAX_SELECTION, args.selection_sha256) as (raw, _):
            selected = selection(raw)
        binding = Binding(selected, args.state_root, args.artifact_root, args.database,
                          policy.read_document(args.genesis_release))
        result = collect(binding, health.read_token(args.token_file), args.duration, args.interval_ms)
        result["selection_sha256"] = digest(raw)
        sys.stdout.buffer.write(audit.canonical(result))
        return 2 if result["not_ready_count"] else 0
    except (ValueError, TypeError, KeyError, OSError, RuntimeError, sqlite3.Error, OverflowError):
        print("Bound canary health collection refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
