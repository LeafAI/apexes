#!/usr/bin/env python3
"""Exercise end-to-end canary reconciliation, crash recovery, rollback switching, and S3 audit retention.

Uses disposable local directories, real fenced child processes, an authenticated
loopback /canary/healthz server, Ed25519 signed approvals/audits, and a local
HTTPS S3 Object Lock fixture. No production systems or live orders are touched.
"""
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import parse_qsl, quote, urlsplit

import canary_approval as approval
import canary_audit as audit
import canary_audit_s3 as archive
import canary_authorized_release as coordinator
import canary_cohort_executor as cohort
import canary_health as health
import canary_release as policy
import canary_routing as routing
import canary_supervisor as supervisor

TOKEN = "synthetic-recovery-drill-token"
BASIS_POINTS = 1000
START = 1_767_225_600
ACTOR = "alice"
REVIEWER = "bob"
ACCESS_KEY = "AKIDEXAMPLE000000"
SECRET_KEY = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
REGION = "us-east-1"
BUCKET = "apexes-canary-recovery-audit"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def write_private(path, raw, mode=0o600):
    with path.open("xb") as stream:
        stream.write(raw)
    path.chmod(mode)


def make_executable_release(root, label):
    script = (
        f"#!/bin/sh\n"
        f"# release={label}\n"
        f"trap 'exit 0' TERM INT\n"
        f"while true; do sleep 1; done\n"
    ).encode("ascii")
    config = policy.canonical({"release": label, "shadow_only": True}).encode("utf-8")
    value = {
        "commit": hashlib.sha1(label.encode("ascii")).hexdigest(),
        "artifact_sha256": digest(script),
        "config_sha256": digest(config),
    }
    directory = root / policy.identity(value)
    directory.mkdir(mode=0o700)
    write_private(directory / "artifact", script, mode=0o700)
    write_private(directory / "config", config, mode=0o600)
    return value


class VirtualClock:
    """Accelerate collector polling intervals while using real loopback HTTP."""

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


class HealthFixture:
    def __init__(self, *, reconciled):
        self.reconciled = reconciled
        self.requests = 0
        self.failed = False
        self.lock = threading.Lock()

    def observe(self, path, authorization, accept):
        with self.lock:
            if (
                path != "/canary/healthz"
                or authorization != "Bearer " + TOKEN
                or accept != "application/json"
                or self.requests >= 121
            ):
                self.failed = True
                return 403, {}
            self.requests += 1
            # Simulate an exchange/account reconciliation drift on sample 51.
            ok = self.reconciled or self.requests != 51
            return 200, {
                "status": "ok" if ok else "not_ready",
                "managed": True,
                "ready": ok,
                "halted": False,
                "health_state": "Running" if ok else "Reconciling",
                "reconciled": ok,
                "feed_fresh": True,
            }

    def finish(self, samples):
        with self.lock:
            require(
                not self.failed and self.requests == samples == 121,
                "unexpected health fixture request accounting",
            )


class HealthHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def setup(self):
        super().setup()
        self.connection.settimeout(2)

    def do_GET(self):
        code, payload = self.server.fixture.observe(
            self.path,
            self.headers.get("Authorization"),
            self.headers.get("Accept"),
        )
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@contextmanager
def health_server(reconciled):
    server = HTTPServer(("127.0.0.1", 0), HealthHandler)
    server.fixture = HealthFixture(reconciled=reconciled)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/canary/healthz", server.fixture
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def observe_health(database, genesis, candidate, generation, token_path, start, *, reconciled):
    clock = VirtualClock(start)
    with health_server(reconciled) as (url, fixture), patch.object(health, "time", clock):
        observation = health.collect(
            database, genesis, candidate, generation, url, token_path, 30, 0.25, True
        )
        fixture.finish(observation["samples"])
        return observation


class S3ObjectLockFixture:
    """Minimal local HTTPS S3 Object Lock server for audit retention qualification."""

    def __init__(self, root):
        openssl = shutil.which("openssl")
        require(openssl is not None, "openssl is required for HTTPS S3 audit fixture")
        self.openssl = openssl
        self.root = Path(root)
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.ca = self.root / "ca.pem"
        self.ca_key = self.root / "ca.key"
        self.server_key = self.root / "server.key"
        self.server_csr = self.root / "server.csr"
        self.server_cert = self.root / "server.pem"
        self.server_ext = self.root / "server.ext"
        self._run(
            "req", "-x509", "-newkey", "rsa:2048", "-nodes",
            "-keyout", str(self.ca_key), "-out", str(self.ca), "-days", "2",
            "-subj", "/CN=Apexes Drill CA",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        )
        self._run(
            "req", "-newkey", "rsa:2048", "-nodes",
            "-keyout", str(self.server_key), "-out", str(self.server_csr),
            "-subj", "/CN=127.0.0.1",
        )
        self.server_ext.write_text(
            "subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n",
            encoding="ascii",
        )
        self._run(
            "x509", "-req", "-in", str(self.server_csr),
            "-CA", str(self.ca), "-CAkey", str(self.ca_key), "-CAcreateserial",
            "-out", str(self.server_cert), "-days", "2",
            "-extfile", str(self.server_ext),
        )
        for cert_file in (self.ca, self.ca_key, self.server_key, self.server_cert):
            cert_file.chmod(0o600)
        self.lock = threading.Lock()
        self.objects = {}
        self.counter = 0

        fixture = self

        class S3Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_):
                pass

            def _send(self, status, body=b"", headers=None):
                self.send_response(status)
                for key, value in (headers or {}).items():
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                if self.command != "HEAD" and body:
                    self.wfile.write(body)
                self.close_connection = True

            def _object_headers(self, entry, version_id):
                headers = {"x-amz-version-id": version_id}
                if entry["mode"]:
                    headers["x-amz-object-lock-mode"] = entry["mode"]
                if entry["retain_until"]:
                    headers["x-amz-object-lock-retain-until-date"] = entry["retain_until"]
                headers.update(entry["meta"])
                return headers

            def do_HEAD(self):
                parsed = urlsplit(self.path)
                params = dict(parse_qsl(parsed.query, keep_blank_values=True))
                prefix = f"/{BUCKET}/"
                if not parsed.path.startswith(prefix):
                    return self._send(404)
                key = parsed.path[len(prefix):]
                version_id = params.get("versionId")
                with fixture.lock:
                    if version_id is None:
                        matches = [(v, e) for (k, v), e in fixture.objects.items() if k == key]
                        if not matches:
                            return self._send(404)
                        version_id, entry = matches[-1]
                    else:
                        entry = fixture.objects.get((key, version_id))
                        if entry is None:
                            return self._send(404)
                    return self._send(200, b" " * len(entry["body"]), self._object_headers(entry, version_id))

            def do_GET(self):
                parsed = urlsplit(self.path)
                params = dict(parse_qsl(parsed.query, keep_blank_values=True))
                if parsed.path == f"/{BUCKET}" and "object-lock" in params:
                    return self._send(
                        200,
                        b'<ObjectLockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                        b"<ObjectLockEnabled>Enabled</ObjectLockEnabled>"
                        b"</ObjectLockConfiguration>",
                        {"Content-Type": "application/xml"},
                    )
                if parsed.path == f"/{BUCKET}" and "versioning" in params:
                    return self._send(
                        200,
                        b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                        b"<Status>Enabled</Status>"
                        b"</VersioningConfiguration>",
                        {"Content-Type": "application/xml"},
                    )
                prefix = f"/{BUCKET}/"
                if not parsed.path.startswith(prefix):
                    return self._send(404)
                key = parsed.path[len(prefix):]
                version_id = params.get("versionId")
                with fixture.lock:
                    entry = fixture.objects.get((key, version_id))
                    if entry is None:
                        return self._send(404)
                    return self._send(200, entry["body"], self._object_headers(entry, version_id))

            def do_PUT(self):
                parsed = urlsplit(self.path)
                length = int(self.headers.get("Content-Length") or "0")
                body = self.rfile.read(length) if length else b""
                prefix = f"/{BUCKET}/"
                if not parsed.path.startswith(prefix):
                    return self._send(404)
                key = parsed.path[len(prefix):]
                with fixture.lock:
                    fixture.counter += 1
                    new_version = f"v{fixture.counter:04d}"
                    meta = {
                        k.lower(): v
                        for k, v in self.headers.items()
                        if k.lower().startswith("x-amz-meta-")
                    }
                    fixture.objects[(key, new_version)] = {
                        "body": body,
                        "sha256": hashlib.sha256(body).hexdigest(),
                        "mode": self.headers.get("x-amz-object-lock-mode"),
                        "retain_until": self.headers.get("x-amz-object-lock-retain-until-date"),
                        "meta": meta,
                    }
                self._send(200, b"", {"x-amz-version-id": new_version})

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), S3Handler)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certfile=str(self.server_cert), keyfile=str(self.server_key))
        self.httpd.socket = context.wrap_socket(self.httpd.socket, server_side=True)
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    def _run(self, *args):
        subprocess.run([self.openssl, *args], check=True, capture_output=True)

    @property
    def endpoint(self):
        return f"https://127.0.0.1:{self.httpd.server_port}"

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=2)


class Drill:
    def __init__(self, root):
        self.root = Path(root)
        self.openssl = shutil.which("openssl")
        require(self.openssl is not None, "openssl is required")
        self.artifacts = self.root / "artifacts"
        self.states = self.root / "states"
        self.work = self.root / "work"
        self.sup_work = self.root / "sup-work"
        for folder in (self.artifacts, self.states, self.work, self.sup_work):
            folder.mkdir(mode=0o700)

        self.stable = make_executable_release(self.artifacts, "stable")
        self.candidate = make_executable_release(self.artifacts, "candidate")
        self.genesis_path = self.root / "genesis.json"
        write_private(self.genesis_path, audit.canonical(self.stable))
        self.database = self.root / "policy.db"
        policy.Journal(self.database, self.stable)

        self.token_path = self.root / "health.token"
        write_private(self.token_path, TOKEN.encode("ascii"))

        self.keys = {}
        self.pub_paths = {}
        self.registry = {"version": 1, "namespace": "shadow-recovery-drill", "identities": []}
        for name, role in ((ACTOR, "actor"), (REVIEWER, "reviewer")):
            priv = self.root / f"{name}.key"
            subprocess.run(
                [self.openssl, "genpkey", "-algorithm", "ED25519", "-out", str(priv)],
                check=True, capture_output=True,
            )
            priv.chmod(0o600)
            pub = subprocess.check_output([self.openssl, "pkey", "-in", str(priv), "-pubout"])
            der = subprocess.check_output([self.openssl, "pkey", "-in", str(priv), "-pubout", "-outform", "DER"])
            pub_path = self.root / f"{name}.pub"
            write_private(pub_path, pub)
            self.keys[role] = priv
            self.pub_paths[role] = pub_path
            self.registry["identities"].append({
                "identity": name,
                "role": role,
                "key_sha256": digest(der),
            })
        self.registry_path = self.root / "registry.json"
        write_private(self.registry_path, audit.canonical(self.registry))
        self.registry_pin = approval.digest(self.registry)

    def current(self):
        return policy.Journal.inspect_existing(self.database, self.stable)

    def sign_and_apply(self, tag, kind, now, *, health_file=None):
        state = self.current()
        op = f"op-{tag}"
        statement_path = self.root / f"{tag}-statement.json"
        build_args = SimpleNamespace(
            action=kind,
            actor=ACTOR,
            reviewer=REVIEWER,
            health=health_file,
        )
        command = coordinator.build_intent(state, build_args)
        statement = approval.prepare(state, self.registry, op, command, now, now + 300)
        write_private(statement_path, audit.canonical(statement))

        sig_paths = {}
        for role in ("actor", "reviewer"):
            msg_path = self.root / f"{tag}-{role}.msg"
            sig_path = self.root / f"{tag}-{role}.sig"
            write_private(msg_path, approval.message(statement, role))
            sig = subprocess.check_output([
                self.openssl, "pkeyutl", "-sign", "-rawin",
                "-inkey", str(self.keys[role]), "-in", str(msg_path),
            ])
            write_private(sig_path, sig)
            sig_paths[role] = sig_path

        exec_args = SimpleNamespace(
            database=self.database,
            genesis_release=self.genesis_path,
            artifact_root=self.artifacts,
            registry=self.registry_path,
            registry_sha256=self.registry_pin,
            statement=statement_path,
            actor_key=self.pub_paths["actor"],
            actor_signature=sig_paths["actor"],
            reviewer_key=self.pub_paths["reviewer"],
            reviewer_signature=sig_paths["reviewer"],
            operation=op,
            action=kind,
            actor=ACTOR,
            reviewer=REVIEWER,
            health=health_file,
        )
        return coordinator.execute(exec_args, now=now + 1)

    def run(self):
        # 1. Stage candidate release in the policy journal.
        staged = policy.Journal(self.database, self.stable).apply_intent(
            "op-stage",
            {
                "kind": "stage",
                "actor": ACTOR,
                "release": self.candidate,
                "basis_points": BASIS_POINTS,
            },
            START,
        )
        require(staged["current_state"]["generation"] == 1, "stage did not advance generation")

        # 2. Start fenced cohort with both stable and candidate workloads.
        workloads = []
        cand_id = next(f"work-{i}" for i in range(1000) if policy.cohort(self.candidate, f"work-{i}", BASIS_POINTS))
        stab_id = next(f"work-{i}" for i in range(1000) if not policy.cohort(self.candidate, f"work-{i}", BASIS_POINTS))
        workloads = sorted([cand_id, stab_id])
        manifest_path = self.root / "manifest.json"
        manifest_raw = audit.canonical({
            "schema_version": 1,
            "generation": 1,
            "policy_state_sha256": digest(policy.canonical(staged["current_state"]).encode("utf-8")),
            "workloads": workloads,
            "shadow_only": True,
        })
        write_private(manifest_path, manifest_raw)
        cohort_receipt = cohort.start_cohort(
            self.database, self.stable, self.artifacts, manifest_path,
            digest(manifest_raw), self.states, self.work, "drill-cohort",
        )
        require(cohort_receipt["phase"] == "running", "cohort did not reach running phase")
        status_before = cohort.status_cohort(self.states, "drill-cohort", self.database, self.stable)
        require(status_before["healthy"] and status_before["policy_current"], "cohort should be healthy before drill")

        # 3. Exchange/account reconciliation gate: refuse promotion when reconciled=False.
        unreconciled = observe_health(
            self.database, self.stable, self.candidate, 1, self.token_path, START + 10, reconciled=False
        )
        require(unreconciled["reconciled"] is False and unreconciled["errors"] == 1, "expected reconciliation failure")
        unreconciled_file = self.root / "health-unreconciled.json"
        write_private(unreconciled_file, audit.canonical(unreconciled))
        try:
            self.sign_and_apply("bad-promote", "promote", START + 50, health_file=unreconciled_file)
        except ValueError as error:
            require("health gate failed" in str(error), f"unexpected error: {error}")
        else:
            raise ValueError("promotion succeeded despite unreconciled health")
        require(self.current()["generation"] == 1, "refused promotion mutated generation")

        # 4. Reconciled health passes -> signed promotion advances to generation 2.
        reconciled = observe_health(
            self.database, self.stable, self.candidate, 1, self.token_path, START + 60, reconciled=True
        )
        require(reconciled["reconciled"] is True and reconciled["errors"] == 0, "expected reconciled health")
        reconciled_file = self.root / "health-reconciled.json"
        write_private(reconciled_file, audit.canonical(reconciled))
        promoted = self.sign_and_apply("promote", "promote", START + 100, health_file=reconciled_file)
        require(promoted["current_state"]["generation"] == 2, "promotion did not advance generation")
        require(promoted["current_state"]["stable"] == self.candidate, "candidate was not promoted to stable")

        # 5. Supervisor service crash & recovery + atomic switch_shadow rollback.
        sup_state = self.root / "sup-state.json"
        sup_lock = self.root / "sup.lock"
        sup_started = supervisor.start(
            self.database, self.stable, self.artifacts, sup_state, sup_lock,
            self.sup_work, "stable", workload_id="sup-primary",
        )
        crashed_pid = sup_started["state"]["pid"]
        require(sup_started["state"]["fence"] == 1, "expected initial supervisor fence 1")
        os.kill(crashed_pid, signal.SIGKILL)
        for _ in range(40):
            if supervisor.status(sup_state, sup_lock)["process_alive"] is False:
                break
            time.sleep(0.05)
        require(supervisor.status(sup_state, sup_lock)["process_alive"] is False, "killed process still alive")
        recovered = supervisor.recover(sup_state, sup_lock)
        require(recovered["stale_process_cleared"] is True and recovered["state"]["fence"] == 1,
                "recover did not clear stale process while preserving fence")

        # Restart supervisor after crash recovery -> fence advances to 2.
        restarted = supervisor.start(
            self.database, self.stable, self.artifacts, sup_state, sup_lock,
            self.sup_work, "stable", workload_id="sup-primary",
        )
        require(restarted["state"]["fence"] == 2, "restarted supervisor did not advance fence")

        # 6. Signed one-click rollback to original genesis stable release -> generation 3.
        rolled_back = self.sign_and_apply("rollback", "rollback", START + 120)
        rolled_state = rolled_back["current_state"]
        require(rolled_state["generation"] == 3 and rolled_state["stable"] == self.stable,
                "rollback did not restore genesis stable release")

        # Cohort status detects policy drift and cleanly stops all cohort workloads.
        cohort_drifted = cohort.status_cohort(self.states, "drill-cohort", self.database, self.stable)
        require(cohort_drifted["policy_current"] is False and cohort_drifted["healthy"] is False,
                "cohort status did not detect policy rollback")
        cohort_stopped = cohort.stop_cohort(self.states, "drill-cohort")
        require(cohort_stopped["phase"] == "stopped", "cohort stop failed after rollback")

        # Supervisor atomically switches running process to rolled-back stable release -> fence 3.
        switched = supervisor.switch_shadow(
            self.database, self.stable, self.artifacts, sup_state, sup_lock,
            self.sup_work, "stable", workload_id="sup-primary", expected_policy=rolled_state,
        )
        require(
            switched["state"]["fence"] == 3
            and switched["state"]["release_id"] == policy.identity(self.stable)
            and supervisor.status(sup_state, sup_lock)["process_alive"] is True,
            "switch_shadow did not atomically switch to rolled-back stable release",
        )
        sup_stopped = supervisor.stop(sup_state, sup_lock)
        require(sup_stopped["state"]["phase"] == "stopped", "supervisor stop failed")

        # 7. External durable audit export, Ed25519 signature verification, and S3 Object Lock archive.
        audit_snapshot = self.root / "audit-snapshot.json"
        export_summary = audit.export_command(SimpleNamespace(
            database=self.database,
            genesis_release=self.genesis_path,
            output=audit_snapshot,
            captured_at=START + 130,
        ))
        snap_sha = export_summary["snapshot_sha256"]
        reviewer_key_sha = self.registry["identities"][1]["key_sha256"]
        audit_msg = self.root / "audit-snapshot.msg"
        audit.message_command(SimpleNamespace(
            snapshot=audit_snapshot,
            snapshot_sha256=snap_sha,
            output=audit_msg,
        ))
        audit_sig = self.root / "audit-snapshot.sig"
        audit_sig.write_bytes(subprocess.check_output([
            self.openssl, "pkeyutl", "-sign", "-rawin",
            "-inkey", str(self.keys["reviewer"]), "-in", str(audit_msg),
        ]))
        audit_sig.chmod(0o600)
        verify_summary = audit.verify_command(SimpleNamespace(
            snapshot=audit_snapshot,
            snapshot_sha256=snap_sha,
            public_key=self.pub_paths["reviewer"],
            reviewer_key_sha256=reviewer_key_sha,
            signature=audit_sig,
        ))
        require(verify_summary["audit_snapshot_verified"] is True and verify_summary["reviewer_authenticated"] is True and verify_summary["event_count"] == 3,
                "audit snapshot verification failed")

        creds_path = self.root / "s3-creds.json"
        write_private(creds_path, audit.canonical({
            "version": 1,
            "access_key_id": ACCESS_KEY,
            "secret_access_key": SECRET_KEY,
        }))
        archive_receipt_path = self.root / "s3-archive-receipt.json"
        s3_fixture = S3ObjectLockFixture(self.root / "s3")
        try:
            ca_sha = digest(s3_fixture.ca.read_bytes())
            archive_args = SimpleNamespace(
                snapshot=audit_snapshot,
                snapshot_sha256=snap_sha,
                signature=audit_sig,
                public_key=self.pub_paths["reviewer"],
                reviewer_key_sha256=reviewer_key_sha,
                endpoint=s3_fixture.endpoint,
                region=REGION,
                bucket=BUCKET,
                namespace="canary-recovery-drill",
                retention_days=30,
                ca_file=s3_fixture.ca,
                ca_sha256=ca_sha,
                credentials_file=creds_path,
                receipt=archive_receipt_path,
            )
            archive_receipt = archive.archive_command(
                archive_args, now=datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
            )
            require(
                archive_receipt["external_durability_verified"] is True
                and archive_receipt["readback_verified"] is True
                and archive_receipt["object_lock_mode"] == "COMPLIANCE"
                and archive_receipt["deployment_authorized"] is False,
                "S3 Object Lock archive verification failed",
            )
            stored = list(s3_fixture.objects.values())[0]
            require(stored["sha256"] == archive_receipt["archive_sha256"], "stored S3 object digest mismatch")
        finally:
            s3_fixture.close()

        return {
            "schema_version": 1,
            "kind": "canary_recovery_reconciliation_audit_drill",
            "reconciliation_refusal_verified": True,
            "reconciled_promotion_verified": True,
            "crash_recovery_fence": recovered["state"]["fence"],
            "restarted_fence": restarted["state"]["fence"],
            "rollback_switch_fence": switched["state"]["fence"],
            "final_generation": rolled_state["generation"],
            "audit_event_count": export_summary["event_count"],
            "audit_chain_head_sha256": export_summary["chain_head_sha256"],
            "s3_archive_version_id": archive_receipt["version_id"],
            "s3_archive_sha256": archive_receipt["archive_sha256"],
            "external_durability_verified": True,
            "shadow_only": True,
            "deployment_authorized": False,
            "execution_authorized": False,
        }


def qualify():
    with tempfile.TemporaryDirectory(prefix="apexes-canary-recovery-drill-") as directory:
        return Drill(Path(directory)).run()


def main():
    try:
        result = qualify()
    except (ValueError, OSError, TypeError, KeyError, subprocess.CalledProcessError) as error:
        print(f"Canary recovery drill refused: {error}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
