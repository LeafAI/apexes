#!/usr/bin/env python3
"""End-to-end mTLS multi-host / cross-process fleet operator monitoring drill.

Exercises:
1. mTLS session observation collection (schema_version=2) and currency-bounded rollup.
2. Durable fleet incident sweep recording.
3. mTLS incident webhook delivery (schema_version=2) with uncertain-response retry.
4. Independent receiver ledger retention, Ed25519 signed inventory & checkpoint continuity.
5. Ed25519 signed shared/team-wide operator acknowledgement & portable verification.
"""
import argparse
import datetime as dt
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import platform
import shutil
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import canary_audit as audit
import collect_fleet_observations as fleet
import fleet_ack_portable as ack_portable
import fleet_delivery_worker as workers
import fleet_incident_ack as fleet_ack
import record_fleet_incidents as history
import retain_fleet_receiver as ledger
import review_fleet_receiver as receiver_review
import review_fleet_receiver_checkpoint as checkpoint

ROOT = Path(__file__).resolve().parent
SESSION_TOKEN_A = "session-token-alpha-0123456789abcdef"
SESSION_TOKEN_B = "session-token-bravo-0123456789abcdef"
WEBHOOK_TOKEN = "receiver-webhook-token-0123456789abcdef"
require = audit.require


def sha_bytes(raw):
    return history.sha(raw)


def sha_file(path):
    return sha_bytes(Path(path).read_bytes())


def run_openssl(*args):
    subprocess.run(["openssl", *args], check=True, capture_output=True, timeout=15)


def run_script(name, *args, env=None):
    merged_env = dict(os.environ)
    if env:
        merged_env.update(env)
    proc = subprocess.run(
        [sys.executable, "-B", str(ROOT / name), *map(str, args)],
        check=True,
        capture_output=True,
        env=merged_env,
        timeout=30,
    )
    return proc.stdout


def make_mtls_pki(directory, cn, client_cn):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    server_ca_key = directory / "server-ca.key"
    server_ca_cert = directory / "server-ca.pem"
    server_key = directory / "server.key"
    server_csr = directory / "server.csr"
    server_cert = directory / "server.pem"
    client_ca_key = directory / "client-ca.key"
    client_ca_cert = directory / "client-ca.pem"
    client_key = directory / "client.key"
    client_csr = directory / "client.csr"
    client_cert = directory / "client.pem"
    ext = directory / "server.ext"
    ext.write_text("subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n")
    for args in [
        ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
         "-subj", f"/CN={cn} Server CA", "-keyout", str(server_ca_key), "-out", str(server_ca_cert)],
        ["req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
         "-keyout", str(server_key), "-out", str(server_csr)],
        ["x509", "-req", "-in", str(server_csr), "-CA", str(server_ca_cert),
         "-CAkey", str(server_ca_key), "-CAcreateserial", "-days", "1",
         "-extfile", str(ext), "-out", str(server_cert)],
        ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
         "-subj", f"/CN={cn} Client CA", "-keyout", str(client_ca_key), "-out", str(client_ca_cert)],
        ["req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={client_cn}",
         "-keyout", str(client_key), "-out", str(client_csr)],
        ["x509", "-req", "-in", str(client_csr), "-CA", str(client_ca_cert),
         "-CAkey", str(client_ca_key), "-CAcreateserial", "-days", "1",
         "-out", str(client_cert)],
    ]:
        run_openssl(*args)
    for cert_path in (server_ca_cert, server_cert, client_ca_cert, client_cert):
        os.chmod(cert_path, 0o644)
    os.chmod(server_key, 0o400)
    os.chmod(client_key, 0o400)
    return {
        "server_ca_cert": server_ca_cert,
        "server_cert": server_cert,
        "server_key": server_key,
        "client_ca_cert": client_ca_cert,
        "client_cert": client_cert,
        "client_key": client_key,
        "selection": {
            "server_ca": {"path": str(server_ca_cert), "sha256": sha_file(server_ca_cert)},
            "client_cert": {"path": str(client_cert), "sha256": sha_file(client_cert)},
            "client_key": str(client_key),
        },
    }


def make_ed25519_keypair(directory, prefix):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    private_key = directory / f"{prefix}-ed25519.pem"
    public_key = directory / f"{prefix}-ed25519.pub"
    run_openssl("genpkey", "-algorithm", "Ed25519", "-out", str(private_key))
    run_openssl("pkey", "-in", str(private_key), "-pubout", "-out", str(public_key))
    os.chmod(private_key, 0o400)
    return private_key, public_key


def ed25519_key_sha256(public_key_path):
    proc = subprocess.run(
        ["openssl", "pkey", "-pubin", "-inform", "PEM", "-outform", "DER",
         "-in", str(public_key_path)],
        check=True, capture_output=True, timeout=10,
    )
    return sha_bytes(proc.stdout)


def sign_ed25519(private_key, message_path, signature_path):
    run_openssl("pkeyutl", "-sign", "-inkey", str(private_key), "-rawin",
                "-in", str(message_path), "-out", str(signature_path))


class SessionMtlsServer:
    def __init__(self, pki, token, payload):
        self.payload = payload
        self.calls = 0
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                if self.path != "/session/observation":
                    self.send_response(404)
                    self.end_headers()
                    return
                if self.headers.get("Authorization") != f"Bearer {token}":
                    self.send_response(401)
                    self.end_headers()
                    return
                owner.calls += 1
                raw = audit.canonical(owner.payload)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.load_cert_chain(pki["server_cert"], pki["server_key"])
        ctx.load_verify_locations(cafile=str(pki["client_ca_cert"]))
        ctx.verify_mode = ssl.CERT_REQUIRED
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.socket = ctx.wrap_socket(self.server.socket, server_side=True)
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()
        self.url = f"https://127.0.0.1:{self.server.server_port}/session/observation"

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)


class ReceiverMtlsServer:
    def __init__(self, pki, token, ledger_path, pins, *, bind_host="127.0.0.1", bind_port=0, slow_first=True):
        self.calls = []
        self.slow_first = slow_first
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.ledger_path = ledger_path
        self.pins = pins
        self.receiver_head = history.GENESIS
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                if self.path != "/fleet":
                    self.send_response(404)
                    self.end_headers()
                    return
                if self.headers.get("Authorization") != f"Bearer {token}":
                    self.send_response(401)
                    self.end_headers()
                    return
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                key = self.headers.get("Idempotency-Key", "")
                with owner.lock:
                    owner.calls.append((key, sha_bytes(raw), len(raw)))
                    body_file = owner.ledger_path.parent / "incoming-body.json"
                    body_file.write_bytes(raw)
                    out = run_script(
                        "retain_fleet_receiver.py", "record",
                        "--ledger", owner.ledger_path,
                        "--config-sha256", owner.pins["config_sha256"],
                        "--delivery-config-sha256", owner.pins["delivery_config_sha256"],
                        "--baseline-head-sha256", owner.pins["baseline_head_sha256"],
                        "--receiver-head-sha256", owner.receiver_head,
                        "--body", body_file,
                        "--body-sha256", sha_bytes(raw),
                        "--idempotency-key", key,
                    )
                    body_file.unlink(missing_ok=True)
                    rec = json.loads(out)
                    owner.receiver_head = rec["receiver_ledger_head_sha256"]
                    should_slow = owner.slow_first and len(owner.calls) == 1
                if should_slow:
                    try:
                        for byte in b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n":
                            self.wfile.write(bytes([byte]))
                            self.wfile.flush()
                            if owner.stop.wait(0.1):
                                return
                    except OSError:
                        pass
                else:
                    self.send_response(204)
                    self.end_headers()

        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.load_cert_chain(pki["server_cert"], pki["server_key"])
        ctx.load_verify_locations(cafile=str(pki["client_ca_cert"]))
        ctx.verify_mode = ssl.CERT_REQUIRED
        self.server = ThreadingHTTPServer((bind_host, bind_port), Handler)
        self.server.socket = ctx.wrap_socket(self.server.socket, server_side=True)
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()
        self.url = f"https://127.0.0.1:{self.server.server_port}/fleet"

    def close(self):
        self.stop.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)


def make_observation(session_id, mode, network, currency, equity, status, reason, _ts_ns):
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    halted = status != "healthy"
    return {
        "schema_version": 1,
        "session_id": session_id,
        "mode": mode,
        "network": network,
        "strategy": "grid-mm",
        "equity_currency": currency,
        "observed_at": now,
        "snapshot_at": now,
        "snapshot_state": "fresh",
        "halted": halted,
        "blocks_submissions": halted,
        "health_phase": "Halted" if halted else "Running",
        "equity_priced": True,
        "equity": equity,
        "account_pnl": "10.00",
        "strategy_pnl": "10.00",
    }


def run_drill(*, external_receiver=None):
    temp_root = Path(tempfile.mkdtemp(prefix="apexes-f0702-drill-")).resolve()
    os.chmod(temp_root, 0o700)
    try:
        observer_dir = temp_root / "observer"
        receiver_dir = temp_root / "receiver"
        operator_dir = temp_root / "operator"
        for d in (observer_dir, receiver_dir, operator_dir):
            d.mkdir(mode=0o700, parents=True, exist_ok=True)

        # 1. PKI & session mTLS endpoints (distinct currencies USDT & USDC)
        obs_pki = make_mtls_pki(observer_dir / "session-pki", "Apexes Session", "fleet-observer")
        now_ns = time.time_ns()
        obs_a = make_observation("alpha-mainnet", "live", "mainnet", "USDT", "12500.50",
                                 "healthy", "nominal", now_ns)
        obs_b = make_observation("bravo-testnet", "live", "testnet", "USDC", "3400.25",
                                 "healthy", "nominal", now_ns)
        srv_a = SessionMtlsServer(obs_pki, SESSION_TOKEN_A, obs_a)
        srv_b = SessionMtlsServer(obs_pki, SESSION_TOKEN_B, obs_b)
        try:
            fleet_cfg = {
                "schema_version": 2,
                "sessions": [
                    {
                        "session_id": "alpha-mainnet",
                        "mode": "live",
                        "network": "mainnet",
                        "endpoint": srv_a.url,
                        "token_env": "APEXES_FLEET_TOKEN_ALPHA",
                        "tls": obs_pki["selection"],
                    },
                    {
                        "session_id": "bravo-testnet",
                        "mode": "live",
                        "network": "testnet",
                        "endpoint": srv_b.url,
                        "token_env": "APEXES_FLEET_TOKEN_BRAVO",
                        "tls": obs_pki["selection"],
                    },
                ],
            }
            fleet_cfg_path = observer_dir / "fleet.json"
            fleet_cfg_path.write_bytes(audit.canonical(fleet_cfg))
            fleet_cfg_sha = sha_file(fleet_cfg_path)

            session_env = {
                "APEXES_FLEET_TOKEN_ALPHA": SESSION_TOKEN_A,
                "APEXES_FLEET_TOKEN_BRAVO": SESSION_TOKEN_B,
            }

            # Verify currency-bounded rollup (never mixes USDT & USDC)
            obs_report = json.loads(run_script(
                "collect_fleet_observations.py",
                "--config", fleet_cfg_path,
                "--config-sha256", fleet_cfg_sha,
                env=session_env,
            ))
            require(len(obs_report["subtotals"]) == 2, "expected 2 currency-bounded subtotals")

            # 2. Record Sweep 1 (healthy) and Sweep 2 (alpha halted)
            history_db = observer_dir / "history.sqlite"
            sweep1 = json.loads(run_script(
                "record_fleet_incidents.py", "record",
                "--config", fleet_cfg_path,
                "--config-sha256", fleet_cfg_sha,
                "--history", history_db,
                "--head-sha256", history.GENESIS,
                env=session_env,
            ))
            baseline_head = sweep1["sha256"]

            now_ns2 = time.time_ns()
            srv_a.payload = make_observation("alpha-mainnet", "live", "mainnet", "USDT", "12450.00",
                                             "halted", "risk-limit-breach", now_ns2)
            srv_b.payload = make_observation("bravo-testnet", "live", "testnet", "USDC", "3400.25",
                                             "healthy", "nominal", now_ns2)
            sweep2 = json.loads(run_script(
                "record_fleet_incidents.py", "record",
                "--config", fleet_cfg_path,
                "--config-sha256", fleet_cfg_sha,
                "--history", history_db,
                "--head-sha256", baseline_head,
                env=session_env,
            ))
            head_sha = sweep2["sha256"]
        finally:
            srv_a.close()
            srv_b.close()

        # 3. Prepare mTLS webhook receiver (either external cross-OS host or local mTLS server)
        if external_receiver is not None:
            webhook_url = external_receiver["url"]
            rec_tls_selection = external_receiver["tls_selection"]
            receiver_pub = Path(external_receiver["public_key"])
            receiver_ledger = Path(external_receiver["ledger"])
            webhook_token = external_receiver["token"]
            slow_first = False
            rec_priv = None
            srv_rec = None
        else:
            rec_pki = make_mtls_pki(receiver_dir / "webhook-pki", "Apexes Receiver", "fleet-delivery")
            rec_priv, receiver_pub = make_ed25519_keypair(receiver_dir / "keys", "receiver")
            receiver_ledger = receiver_dir / "claims.sqlite"
            rec_tls_selection = rec_pki["selection"]
            webhook_token = WEBHOOK_TOKEN
            slow_first = True

        delivery_cfg_path = observer_dir / "delivery.json"
        # Provisional URL if local server needs delivery_cfg_sha256 first:
        # start local server on a bound port first so URL is known before writing delivery.json
        if external_receiver is None:
            pins_box = {}
            srv_rec = ReceiverMtlsServer(
                rec_pki, webhook_token, receiver_ledger, pins_box, slow_first=True
            )
            webhook_url = srv_rec.url
        try:
            delivery_cfg = {
                "schema_version": 2,
                "fleet_config_sha256": fleet_cfg_sha,
                "baseline_head_sha256": baseline_head,
                "webhook": webhook_url,
                "tls": rec_tls_selection,
            }
            delivery_cfg_path.write_bytes(audit.canonical(delivery_cfg))
            delivery_cfg_sha = sha_file(delivery_cfg_path)

            if external_receiver is None:
                pins_box.update({
                    "config_sha256": fleet_cfg_sha,
                    "delivery_config_sha256": delivery_cfg_sha,
                    "baseline_head_sha256": baseline_head,
                })
                init_out = json.loads(run_script(
                    "retain_fleet_receiver.py", "initialize",
                    "--ledger", receiver_ledger,
                    "--config-sha256", fleet_cfg_sha,
                    "--delivery-config-sha256", delivery_cfg_sha,
                    "--baseline-head-sha256", baseline_head,
                ))
                srv_rec.receiver_head = init_out["receiver_ledger_head_sha256"]
                initial_receiver_head = init_out["receiver_ledger_head_sha256"]

            delivery_state = observer_dir / "delivery-state"
            delivery_env = {"APEXES_FLEET_INCIDENT_WEBHOOK_TOKEN": webhook_token}
            orig_attempt = workers.ATTEMPT_SECONDS
            try:
                if slow_first:
                    # Run in-process with shorter attempt timeout to exercise slow-header uncertain retry
                    import argparse as _ap
                    args = _ap.Namespace(
                        config=fleet_cfg_path,
                        config_sha256=fleet_cfg_sha,
                        history=history_db,
                        head_sha256=head_sha,
                        delivery_config=delivery_cfg_path,
                        delivery_config_sha256=delivery_cfg_sha,
                        state_dir=delivery_state,
                        confirm="deliver-selected-fleet-incidents",
                    )
                    import deliver_fleet_incidents as delivery_mod
                    workers.ATTEMPT_SECONDS = 1.5
                    first_del = delivery_mod.deliver(args, environ=delivery_env)
                    require(first_del["delivery_ok"] is False and first_del["pending"] == 1,
                            "expected uncertain first attempt to keep event pending")
                    srv_rec.slow_first = False
                    second_del = delivery_mod.deliver(args, environ=delivery_env)
                    require(second_del["delivery_ok"] is True and second_del["accepted_this_run"] == 1,
                            "expected idempotent retry to accept")
                else:
                    second_del = json.loads(run_script(
                        "deliver_fleet_incidents.py", "deliver",
                        "--config", fleet_cfg_path,
                        "--config-sha256", fleet_cfg_sha,
                        "--history", history_db,
                        "--head-sha256", head_sha,
                        "--delivery-config", delivery_cfg_path,
                        "--delivery-config-sha256", delivery_cfg_sha,
                        "--state-dir", delivery_state,
                        "--confirm", "deliver-selected-fleet-incidents",
                        env=delivery_env,
                    ))
                    require(second_del["delivery_ok"] is True and second_del["accepted_this_run"] == 1,
                            "expected external mTLS delivery to accept")
            finally:
                workers.ATTEMPT_SECONDS = orig_attempt

            if srv_rec is not None:
                receiver_head = srv_rec.receiver_head
                receiver_calls = len(srv_rec.calls)
            else:
                receiver_head = external_receiver["get_head"]()
                receiver_calls = external_receiver["get_calls"]()
        finally:
            if srv_rec is not None:
                srv_rec.close()

        # 4. Sender inventory export & review
        sender_inv = observer_dir / "sender.json"
        run_script(
            "review_fleet_delivery.py",
            "--config", fleet_cfg_path,
            "--config-sha256", fleet_cfg_sha,
            "--history", history_db,
            "--head-sha256", head_sha,
            "--delivery-config", delivery_cfg_path,
            "--delivery-config-sha256", delivery_cfg_sha,
            "export",
            "--outbox", delivery_state / "outbox.sqlite3",
            "--output", sender_inv,
        )
        sender_inv_sha = sha_file(sender_inv)
        sender_review_path = observer_dir / "sender-review.json"
        run_script(
            "review_fleet_delivery.py",
            "--config", fleet_cfg_path,
            "--config-sha256", fleet_cfg_sha,
            "--history", history_db,
            "--head-sha256", head_sha,
            "--delivery-config", delivery_cfg_path,
            "--delivery-config-sha256", delivery_cfg_sha,
            "review",
            "--receipt", sender_inv,
            "--receipt-sha256", sender_inv_sha,
            "--output", sender_review_path,
        )
        sender_review = json.loads(sender_review_path.read_text())
        require(sender_review["recorded_accepted_count"] == 1 and sender_review["recorded_pending_count"] == 0,
                "sender review mismatch")

        # 5. Receiver inventory export, Ed25519 sign & review
        rec_inv = receiver_dir / "receiver.json"
        run_script(
            "retain_fleet_receiver.py", "export",
            "--ledger", receiver_ledger,
            "--config-sha256", fleet_cfg_sha,
            "--delivery-config-sha256", delivery_cfg_sha,
            "--baseline-head-sha256", baseline_head,
            "--receiver-head-sha256", receiver_head,
            "--config", fleet_cfg_path,
            "--delivery-config", delivery_cfg_path,
            "--history", history_db,
            "--head-sha256", head_sha,
            "--output", rec_inv,
        )
        rec_inv_sha = sha_file(rec_inv)
        rec_msg = receiver_dir / "receiver.message"
        rec_sig = receiver_dir / "receiver.sig"
        run_script(
            "review_fleet_receiver.py", "prepare",
            "--receiver-inventory", rec_inv,
            "--receiver-inventory-sha256", rec_inv_sha,
            "--output", rec_msg,
        )
        if rec_priv is not None:
            sign_ed25519(rec_priv, rec_msg, rec_sig)
        else:
            external_receiver["sign"](rec_msg, rec_sig)
        rec_key_sha = ed25519_key_sha256(receiver_pub)
        rec_review_out = observer_dir / "receiver-review.json"
        rec_review = json.loads(run_script(
            "review_fleet_receiver.py", "verify",
            "--config", fleet_cfg_path,
            "--config-sha256", fleet_cfg_sha,
            "--delivery-config", delivery_cfg_path,
            "--delivery-config-sha256", delivery_cfg_sha,
            "--history", history_db,
            "--head-sha256", head_sha,
            "--sender-inventory", sender_inv,
            "--sender-inventory-sha256", sender_inv_sha,
            "--receiver-inventory", rec_inv,
            "--receiver-inventory-sha256", rec_inv_sha,
            "--public-key", receiver_pub,
            "--receiver-key-sha256", rec_key_sha,
            "--signature", rec_sig,
            "--output", rec_review_out,
        ))
        require(rec_review["sender_receiver_disagreement_count"] == 0, "receiver inventory disagreement")

        # 6. Signed receiver checkpoint continuity
        ckpt_json = receiver_dir / "checkpoint.json"
        ckpt_msg = receiver_dir / "checkpoint.message"
        ckpt_sig = receiver_dir / "checkpoint.sig"
        pins_args = [
            "--config-sha256", fleet_cfg_sha,
            "--delivery-config-sha256", delivery_cfg_sha,
            "--baseline-head-sha256", baseline_head,
            "--head-sha256", head_sha,
            "--prior-receiver-head-sha256", initial_receiver_head,
            "--prior-claim-count", "0",
            "--receiver-head-sha256", receiver_head,
        ]
        run_script(
            "review_fleet_receiver_checkpoint.py", "export",
            *pins_args,
            "--config", fleet_cfg_path,
            "--delivery-config", delivery_cfg_path,
            "--history", history_db,
            "--ledger", receiver_ledger,
            "--output", ckpt_json,
        )
        ckpt_sha = sha_file(ckpt_json)
        run_script(
            "review_fleet_receiver_checkpoint.py", "prepare",
            *pins_args,
            "--checkpoint", ckpt_json,
            "--checkpoint-sha256", ckpt_sha,
            "--output", ckpt_msg,
        )
        if rec_priv is not None:
            sign_ed25519(rec_priv, ckpt_msg, ckpt_sig)
        else:
            external_receiver["sign"](ckpt_msg, ckpt_sig)
        ckpt_review = json.loads(run_script(
            "review_fleet_receiver_checkpoint.py", "verify",
            *pins_args,
            "--config", fleet_cfg_path,
            "--delivery-config", delivery_cfg_path,
            "--history", history_db,
            "--checkpoint", ckpt_json,
            "--checkpoint-sha256", ckpt_sha,
            "--sender-inventory", sender_inv,
            "--sender-inventory-sha256", sender_inv_sha,
            "--public-key", receiver_pub,
            "--receiver-key-sha256", rec_key_sha,
            "--signature", ckpt_sig,
            "--output", observer_dir / "checkpoint-review.json",
        ))
        require(ckpt_review["sender_receiver_disagreement_count"] == 0, "checkpoint disagreement")

        # 7. Shared/team-wide signed operator acknowledgement & portable verification
        op_priv, op_pub = make_ed25519_keypair(operator_dir / "keys", "operator-oncall")
        registry = {
            "schema_version": 1,
            "namespace": "apexes-ops",
            "fleet_config_sha256": fleet_cfg_sha,
            "operators": [
                {
                    "identity": "oncall-primary",
                    "key_sha256": ed25519_key_sha256(op_pub),
                    "public_key_pem": op_pub.read_text(),
                },
            ],
        }
        registry_path = operator_dir / "operators.json"
        registry_path.write_bytes(audit.canonical(registry))
        registry_sha = sha_file(registry_path)
        ack_db = operator_dir / "acks.sqlite"
        listed = json.loads(run_script(
            "fleet_incident_ack.py",
            "--config", fleet_cfg_path, "--config-sha256", fleet_cfg_sha,
            "--history", history_db, "--head-sha256", head_sha,
            "--registry", registry_path, "--registry-sha256", registry_sha,
            "list",
        ))
        require(len(listed["active"]) == 1, "expected 1 open incident for acknowledgement")
        occ_id = listed["active"][0]["occurrence_id"]
        stmt_bytes = run_script(
            "fleet_incident_ack.py",
            "--config", fleet_cfg_path, "--config-sha256", fleet_cfg_sha,
            "--history", history_db, "--head-sha256", head_sha,
            "--registry", registry_path, "--registry-sha256", registry_sha,
            "prepare", "--actor", "oncall-primary", "--occurrence-id", occ_id,
        )
        stmt_path = operator_dir / "ack-statement.json"
        stmt_path.write_bytes(stmt_bytes)
        sign_msg_path = operator_dir / "ack-signing-msg.bin"
        sign_msg_path.write_bytes(fleet_ack.SIGN_DOMAIN + stmt_bytes)
        ack_sig = operator_dir / "ack.sig"
        sign_ed25519(op_priv, sign_msg_path, ack_sig)
        ack_res = json.loads(run_script(
            "fleet_incident_ack.py",
            "--config", fleet_cfg_path, "--config-sha256", fleet_cfg_sha,
            "--history", history_db, "--head-sha256", head_sha,
            "--registry", registry_path, "--registry-sha256", registry_sha,
            "acknowledge",
            "--ack-db", ack_db,
            "--ack-head-sha256", history.GENESIS,
            "--statement", stmt_path,
            "--signature", ack_sig,
        ))
        ack_head = ack_res["ack_head_sha256"]
        portable_bundle = operator_dir / "ack-bundle.json"
        run_script(
            "fleet_ack_portable.py",
            "--config", fleet_cfg_path, "--config-sha256", fleet_cfg_sha,
            "--registry", registry_path, "--registry-sha256", registry_sha,
            "--head-sha256", head_sha, "--ack-head-sha256", ack_head,
            "export", "--history", history_db, "--ack-db", ack_db, "--output", portable_bundle,
        )
        portable_verify_path = operator_dir / "ack-verify.json"
        run_script(
            "fleet_ack_portable.py",
            "--config", fleet_cfg_path, "--config-sha256", fleet_cfg_sha,
            "--registry", registry_path, "--registry-sha256", registry_sha,
            "--head-sha256", head_sha, "--ack-head-sha256", ack_head,
            "verify", "--bundle", portable_bundle,
            "--bundle-sha256", sha_file(portable_bundle),
            "--output", portable_verify_path,
        )
        portable_verify = json.loads(portable_verify_path.read_text())
        require(portable_verify["acknowledgement_count"] == 1, "expected 1 verified portable ack")

        return {
            "schema_version": 1,
            "kind": "fleet_multihost_operator_monitoring_drill",
            "host_platform": platform.platform(),
            "cross_host_mode": external_receiver is not None,
            "observation_subtotals_count": len(obs_report["subtotals"]),
            "currencies": sorted({s["currency"] for s in obs_report["subtotals"]}),
            "mtls_delivery_accepted": second_del["accepted_this_run"],
            "receiver_http_calls": receiver_calls,
            "receiver_disagreements": rec_review["sender_receiver_disagreement_count"],
            "checkpoint_disagreements": ckpt_review["sender_receiver_disagreement_count"],
            "acknowledged_count": portable_verify["acknowledgement_count"],
            "fleet_config_sha256": fleet_cfg_sha,
            "delivery_config_sha256": delivery_cfg_sha,
            "history_head_sha256": head_sha,
            "receiver_head_sha256": receiver_head,
            "ack_head_sha256": ack_head,
            "continuous_coverage": False,
            "trading_authorization": False,
        }
    finally:
        shutil.rmtree(temp_root, ignore_errors=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("--output", type=Path)
    args = p.parse_args()
    report = run_drill()
    raw = audit.canonical(report)
    if args.output is not None:
        audit.write_exclusive(args.output, raw)
    sys.stdout.buffer.write(raw)
    return 0


if __name__ == "__main__":
    sys.exit(main())
