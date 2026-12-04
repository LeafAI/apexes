#!/usr/bin/env python3
"""Exercise the existing local shadow policy in a disposable synthetic store.

No deployment, executable artifacts, strategy execution, or real orders.
Only a fixture health endpoint is contacted, with an explicitly virtual clock.
"""
from contextlib import contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import threading
import time
from unittest.mock import patch

import canary_artifacts as artifacts
import canary_health as health
import canary_release as policy
import canary_routing as routing

TOKEN = "synthetic-canary-fixture-token"
WORKLOADS = tuple(f"synthetic-{i:04d}" for i in range(1000))
BASIS_POINTS = 1000
START = 1_767_225_600
ACTOR = "synthetic-operator"
REVIEWER = "synthetic-reviewer"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def encoded(value):
    return (policy.canonical(value) + "\n").encode("utf-8")


def state_digest(value):
    return digest(policy.canonical(value).encode("utf-8"))


def write(path, raw):
    with path.open("xb") as stream:
        stream.write(raw)
    path.chmod(0o600)


def make_release(root, label):
    binary = ("inert synthetic artifact " + label).encode("ascii")
    config = ("inert synthetic config " + label).encode("ascii")
    value = {"commit": hashlib.sha1(label.encode("ascii")).hexdigest(),
             "artifact_sha256": digest(binary), "config_sha256": digest(config)}
    directory = root / policy.identity(value)
    directory.mkdir(mode=0o700)
    write(directory / "artifact", binary)
    write(directory / "config", config)
    return value


class VirtualClock:
    """Accelerate only collector schedule/wall time, not HTTP latency."""
    def __init__(self, start):
        self.start = start
        self.elapsed = 0.0

    def time(self):
        return self.start + self.elapsed

    def monotonic(self):
        return self.elapsed

    def monotonic_ns(self):
        return time.monotonic_ns()

    def sleep(self, duration):
        require(0 <= duration <= 0.25, "unexpected virtual sampling interval")
        self.elapsed += duration


class Fixture:
    def __init__(self, *, healthy):
        self.healthy = healthy
        self.requests = 0
        self.failed = False
        self.lock = threading.Lock()

    def observe(self, path, authorization, accept):
        with self.lock:
            if (path != "/canary/healthz" or authorization != "Bearer " + TOKEN
                    or accept != "application/json" or self.requests >= 121):
                self.failed = True
                return 403, {}
            self.requests += 1
            # One observation is deliberately non-ready in the failed run.
            ready = self.healthy or self.requests != 51
            return 200, {"status": "ok", "managed": True, "ready": ready,
                         "halted": not ready, "health_state": "Running" if ready else "Halted",
                         "reconciled": ready, "feed_fresh": ready}

    def finish(self, samples):
        with self.lock:
            require(not self.failed and self.requests == samples == 121,
                    "unexpected synthetic request accounting")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def setup(self):
        super().setup()
        self.connection.settimeout(2)

    def do_GET(self):
        status, value = self.server.fixture.observe(self.path, self.headers.get("Authorization"),
                                                    self.headers.get("Accept"))
        raw = encoded(value)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


@contextmanager
def serve(fixture):
    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        server.fixture = fixture
        thread = threading.Thread(target=server.serve_forever,
                                  kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/canary/healthz"
        finally:
            server.shutdown()
            thread.join(timeout=3)
            require(not thread.is_alive(), "fixture failed to stop")


def observe(database, stable, candidate, generation, token_file, start, *, healthy):
    fixture = Fixture(healthy=healthy)
    clock = VirtualClock(start)
    with serve(fixture) as url, patch.object(health, "time", clock):
        value = health.collect(database, stable, candidate, generation, url, token_file,
                               30, 0.25, True)
    fixture.finish(value["samples"])
    require(clock.elapsed == 30 and value["start"] == start and value["end"] == start + 30,
            "unexpected virtual observation window")
    require(value["errors"] == (0 if healthy else 1)
            and value["feed_fresh"] is healthy and value["reconciled"] is healthy,
            "unexpected health observation")
    return value


def verify_selection(state, receipt, assignment, workloads=WORKLOADS):
    selected = state_digest(state)
    require(receipt["generation"] == assignment["generation"] == state["generation"]
            and receipt["policy_state_sha256"] == assignment["policy_state_sha256"] == selected,
            "selected policy evidence disagrees")
    require(receipt["artifact_bytes_verified"] is True and receipt["shadow_policy_only"] is True
            and receipt["deployment_authorized"] is False
            and assignment["shadow_only"] is True and assignment["deployment_authorized"] is False
            and assignment["execution_authorized"] is False, "unexpected authorization claim")
    selections = receipt["selections"]
    require(set(selections) == {"stable", "candidate", "previous"}, "unexpected artifact selection")
    for role in selections:
        value = state[role]
        actual = selections[role]
        if value is None:
            require(actual is None, "unexpected selected artifact")
        else:
            require(actual["release_id"] == policy.identity(value)
                    and actual["artifact"]["sha256"] == value["artifact_sha256"]
                    and actual["config"]["sha256"] == value["config_sha256"],
                    "selected artifact bytes disagree")
    require(assignment["stable_release_id"] == policy.identity(state["stable"])
            and assignment["candidate_release_id"] == (policy.identity(state["candidate"])
                 if state["candidate"] is not None else None)
            and assignment["basis_points"] == state["basis_points"], "routing release identity mismatch")
    rows = assignment["assignments"]
    require([row["workload_id"] for row in rows] == sorted(workloads),
            "unexpected selected workloads")
    require(assignment["assignments_sha256"] == state_digest(rows), "assignment digest mismatch")
    count = 0
    for row in rows:
        require(set(row) == {"workload_id", "role", "release_id"}, "unexpected assignment fields")
        candidate = state["candidate"]
        # Independent cohort reference for the fixed policy grammar.
        candidate_id = policy.identity(candidate) if candidate is not None else None
        selected_candidate = candidate_id is not None and (
            int.from_bytes(hashlib.sha256(
                ("apexes-shadow-v1:" + candidate_id + ":" + row["workload_id"]).encode()
            ).digest()[:8], "big") % 10000 < state["basis_points"])
        role = "candidate" if selected_candidate else "stable"
        require(row["role"] == role and row["release_id"] == policy.identity(state[role]),
                "incorrect workload assignment")
        count += int(selected_candidate)
    require(count == assignment["candidate_count"] and len(rows)-count == assignment["stable_count"],
            "assignment count mismatch")
    if state["candidate"] is None:
        require(count == 0, "candidate selected after rollback or promotion")
    else:
        require(0 < count < len(rows), "synthetic cohort lacks both populations")
    return count


class Drill:
    def __init__(self, root):
        self.root = root
        self.release_root = root / "releases"
        self.release_root.mkdir(mode=0o700)
        self.stable = make_release(self.release_root, "stable")
        self.candidate = make_release(self.release_root, "candidate")
        self.database = root / "policy.db"
        self.token = root / "fixture.token"
        write(self.token, TOKEN.encode("ascii"))
        self.journal = policy.Journal(self.database, self.stable)
        self.steps = []
        self.refusals = []

    def current(self):
        return policy.Journal.inspect_existing(self.database, self.stable)

    def snapshot(self, label, expected_generation):
        state = self.current()
        require(state["generation"] == expected_generation, "unexpected journal generation")
        selected = state_digest(state)
        manifest = {"schema_version": 1, "generation": expected_generation,
                    "policy_state_sha256": selected, "workloads": list(WORKLOADS), "shadow_only": True}
        path = self.root / f"manifest-{expected_generation}.json"
        raw = encoded(manifest)
        write(path, raw)
        receipt = artifacts.verify_snapshot(self.database, self.stable, self.release_root, selected)
        assignment = routing.route(self.database, self.stable, path, digest(raw))
        require(assignment == routing.route(self.database, self.stable, path, digest(raw)),
                "nondeterministic cohort assignment")
        count = verify_selection(state, receipt, assignment)
        require(self.current() == state, "policy changed during qualification")
        self.steps.append({
            "step": label, "generation": expected_generation, "policy_state_sha256": selected,
            "manifest_sha256": digest(raw), "assignments_sha256": assignment["assignments_sha256"],
            "artifact_receipt_sha256": state_digest(receipt), "candidate_count": count,
            "stable_count": len(WORKLOADS)-count,
            "stable_release_id": policy.identity(state["stable"]),
            "candidate_release_id": policy.identity(state["candidate"]) if state["candidate"] else None,
            "previous_release_id": policy.identity(state["previous"]) if state["previous"] else None,
        })
        return state, path, digest(raw)

    def apply(self, operation, command, now):
        result = self.journal.apply(operation, command, now)
        require(result["historical_retry"] is False and result["decision_state"] == result["current_state"]
                and result["current_state"] == self.current(), "new decision mismatch")
        return result["current_state"]

    def refuse(self, label, call, reason):
        before = self.current()
        try:
            call()
        except ValueError as error:
            require(reason in str(error), "unexpected refusal reason")
        else:
            raise ValueError("expected refusal did not occur")
        require(self.current() == before, "refused operation mutated the journal")
        self.refusals.append(label)

    def stage(self, generation, now, operation):
        return self.apply(operation, {"kind": "stage", "generation": generation, "actor": ACTOR,
                          "release": self.candidate, "basis_points": BASIS_POINTS}, now)

    def promote_command(self, generation, observation):
        return {"kind": "promote", "generation": generation, "actor": ACTOR,
                "reviewer": REVIEWER, "health": observation}

    def rollback(self, generation, now, operation):
        return self.apply(operation, {"kind": "rollback", "generation": generation, "actor": ACTOR,
                          "reviewer": REVIEWER, "target": self.stable}, now)

    def run(self):
        _, old_manifest, old_digest = self.snapshot("genesis", 0)
        self.stage(0, START, "stage-first")
        staged, manifest, manifest_digest = self.snapshot("first-stage", 1)
        self.refuse("stale-manifest", lambda: routing.route(
            self.database, self.stable, old_manifest, old_digest), "policy selection mismatch")
        path = self.release_root / policy.identity(self.candidate) / "artifact"
        original = path.read_bytes()
        path.write_bytes(original + b"tampered")
        try:
            self.refuse("artifact-mismatch", lambda: artifacts.verify_snapshot(
                self.database, self.stable, self.release_root, state_digest(staged)), "release digest mismatch")
        finally:
            path.write_bytes(original)
        bad = observe(self.database, self.stable, self.candidate, 1, self.token, START, healthy=False)
        command = self.promote_command(1, bad)
        self.refuse("unhealthy-promotion", lambda: self.journal.apply("bad-promote", command, START+30),
                    "health gate failed")
        self.rollback(1, START+31, "abort")
        self.snapshot("aborted", 2)
        self.refuse("aborted-manifest", lambda: routing.route(
            self.database, self.stable, manifest, manifest_digest), "policy selection mismatch")

        self.stage(2, START+32, "stage-second")
        self.snapshot("second-stage", 3)
        good = observe(self.database, self.stable, self.candidate, 3, self.token, START+32, healthy=True)
        command = self.promote_command(3, good)
        self.refuse("prior-generation-health", lambda: self.journal.apply(
            "prior-health", self.promote_command(3, bad), START+62), "wrong health binding")
        self.refuse("same-reviewer", lambda: self.journal.apply(
            "same-reviewer", dict(command, reviewer=ACTOR), START+62), "independent reviewer")
        promoted = self.apply("promote", command, START+62)
        require(promoted["stable"] == self.candidate and promoted["previous"] == self.stable,
                "wrong promoted release")
        self.snapshot("promoted", 4)
        self.refuse("wrong-rollback-target", lambda: self.journal.apply(
            "wrong-target", {"kind": "rollback", "generation": 4, "actor": ACTOR,
                             "reviewer": REVIEWER, "target": self.candidate}, START+63),
                    "wrong rollback target")
        rolled_back = self.rollback(4, START+63, "rollback")
        self.snapshot("rolled-back", 5)
        require(rolled_back["stable"] == self.stable and rolled_back["previous"] is None
                and rolled_back["candidate"] is None, "rollback did not restore genesis selection")
        # A historical retry must not re-promote after rollback.
        retried = self.journal.apply("promote", command, START+64)
        require(retried["historical_retry"] is True and retried["decision_state"] == promoted
                and retried["current_state"] == rolled_back and self.current() == rolled_back,
                "historical retry changed the current selection")
        self.refuse("stale-new-operation", lambda: self.journal.apply(
            "new-promote", command, START+64), "stale generation")
        self.refuse("operation-identity-conflict", lambda: self.journal.apply(
            "promote", dict(command, reviewer="other"), START+64), "operation identity conflict")
        return {"schema_version": 1, "kind": "synthetic_shadow_canary_lifecycle",
                "steps": self.steps, "refusals": self.refusals,
                "health_windows": [{"healthy": False, "samples": bad["samples"], "errors": bad["errors"],
                                    "receipt_sha256": state_digest(bad)},
                                   {"healthy": True, "samples": good["samples"], "errors": good["errors"],
                                    "receipt_sha256": state_digest(good)}],
                "historical_retry_preserved_rollback": True,
                "virtual_sampling_clock": True, "real_loopback_http": True,
                "runtime_deployment_qualified": False, "execution_authorized": False,
                "deployment_authorized": False}


def qualify():
    with tempfile.TemporaryDirectory(prefix="apexes-canary-lifecycle-") as directory:
        return Drill(Path(directory)).run()


def main():
    try:
        result = qualify()
    except (ValueError, OSError, TypeError, KeyError, sqlite3.Error, RecursionError):
        print("Synthetic shadow canary lifecycle qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
