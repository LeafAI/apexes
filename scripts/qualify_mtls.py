#!/usr/bin/env python3
"""Run a private, synthetic mTLS nginx proxy and two mock upstreams."""
import argparse
import base64
import contextlib
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from mtls_fixture import create_fixture, openssl

ROOT = Path(__file__).resolve().parents[1]
HOST = "apexes-control.local"
AUTH = "Bearer synthetic-test-token"


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


class Mock(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_GET(self):
        self.server.seen.append(self.path)
        valid = (self.path == self.server.expected_path
                 and self.headers.get("Authorization") == AUTH
                 and not any(self.headers.get(name) for name in (
                     "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto",
                     "X-Real-IP", "Forwarded", "X-Client-Cert",
                     "X-SSL-Client-Verify", "X-SSL-Client-DN")))
        if not valid or self.headers.get("Upgrade", "").lower() != "websocket":
            self.send_response(401)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        key = self.headers["Sec-WebSocket-Key"]
        accept = base64.b64encode(hashlib.sha1(
            (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()
        ).digest()).decode()
        self.send_response(101)
        self.send_header("Upgrade", "websocket")
        self.send_header("Connection", "Upgrade")
        self.send_header("Sec-WebSocket-Accept", accept)
        self.end_headers()
        # A real small server-to-client frame through the upgraded tunnel.
        self.wfile.write(b"\x81\x02ok")
        self.wfile.flush()
        self.close_connection = True


@contextlib.contextmanager
def upstream(path):
    server = ThreadingHTTPServer(("127.0.0.1", 0), Mock)
    server.expected_path = path
    server.seen = []
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def context(tls, certificate=None, ca="server-ca"):
    ctx = ssl.create_default_context(cafile=str(tls / f"{ca}.crt"))
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    if certificate:
        ctx.load_cert_chain(tls / f"{certificate}.crt", tls / f"{certificate}.key")
    return ctx


def request(port, ctx, path="/session/ws", *, host=HOST, token=AUTH, method="GET"):
    with socket.create_connection(("127.0.0.1", port), timeout=3) as raw:
        with ctx.wrap_socket(raw, server_hostname=host) as stream:
            stream.settimeout(3)
            key = base64.b64encode(b"0123456789abcdef").decode()
            headers = [
                f"{method} {path} HTTP/1.1", f"Host: {HOST}",
                "Connection: Upgrade", "Upgrade: websocket",
                "Sec-WebSocket-Version: 13", f"Sec-WebSocket-Key: {key}",
                "X-Forwarded-For: spoof", "X-Forwarded-Host: spoof",
                "X-Forwarded-Proto: spoof", "X-Real-IP: spoof",
                "Forwarded: spoof", "X-Client-Cert: spoof",
                "X-SSL-Client-Verify: spoof", "X-SSL-Client-DN: spoof",
            ]
            if token is not None:
                headers.append(f"Authorization: {token}")
            stream.sendall(("\r\n".join(headers) + "\r\n\r\n").encode())
            data = b""
            while b"\r\n\r\n" not in data:
                chunk = stream.recv(4096)
                require(chunk and len(data) < 32768, "incomplete HTTP response")
                data += chunk
            head, body = data.split(b"\r\n\r\n", 1)
            status = int(head.split(b" ", 2)[1])
            if status == 101:
                while len(body) < 4:
                    chunk = stream.recv(4 - len(body))
                    require(chunk, "missing upgraded frame")
                    body += chunk
                require(body[:4] == b"\x81\x02ok", "invalid upgraded frame")
            return status


def reject_client(port, ctx):
    try:
        status = request(port, ctx)
    except (ssl.SSLError, ConnectionResetError, BrokenPipeError):
        return
    require(status in (400, 403, 495, 496), "invalid client unexpectedly accepted")


def configure(root, engine, market):
    config = (ROOT / "deploy/mtls/nginx.conf").read_text()
    # Replace only these fixed test addresses; use ephemeral loopback ports.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    config = (config.replace("127.0.0.1:9443", f"127.0.0.1:{port}")
              .replace("127.0.0.1:9100", f"127.0.0.1:{engine}")
              .replace("127.0.0.1:9001", f"127.0.0.1:{market}"))
    (root / "nginx.conf").write_text(config)
    shutil.copyfile(ROOT / "deploy/mtls/proxy-common.conf", root / "proxy-common.conf")
    return port


@contextlib.contextmanager
def proxy(root):
    args = ["nginx", "-p", str(root) + "/", "-c", str(root / "nginx.conf")]
    check = subprocess.run(args + ["-t"], capture_output=True, timeout=10)
    if check.returncode:
        raise RuntimeError("nginx config validation failed: " + check.stderr.decode(errors="replace"))
    with (root / "nginx.log").open("wb") as log:
        process = subprocess.Popen(args + ["-g", "daemon off; master_process off;"],
                                   stdout=log, stderr=log)
        try:
            yield process
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def ready(port, process):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        require(process.poll() is None, "nginx terminated before readiness")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("nginx readiness timeout")


def qualify():
    require(os.geteuid() != 0, "run as an unprivileged user")
    with tempfile.TemporaryDirectory(prefix="apexes-mtls-") as directory:
        root = Path(directory)
        tls = root / "tls"
        create_fixture(tls)
        with upstream("/session/ws") as engine, upstream("/market") as market:
            port = configure(root, engine.server_port, market.server_port)
            with proxy(root) as process:
                ready(port, process)
                valid = context(tls, "valid")
                for cert in (None, "foreign", "expired", "revoked", "wrong-purpose"):
                    reject_client(port, context(tls, cert))
                require(not engine.seen and not market.seen, "invalid certificate reached upstream")
                for ctx, host in ((valid, "wrong.local"), (context(tls, "valid", "foreign-ca"), HOST)):
                    try:
                        request(port, ctx, host=host)
                    except ssl.SSLCertVerificationError:
                        pass
                    else:
                        raise RuntimeError("server identity verification was bypassed")
                require(request(port, valid, token=None) == 401, "missing bearer forwarded as authorized")
                require(request(port, valid, token="Bearer wrong") == 401, "bad bearer accepted")
                require(request(port, valid, "/session/ws") == 101, "control upgrade refused")
                require(request(port, valid, "/market") == 101, "market upgrade refused")
                count = len(engine.seen) + len(market.seen)
                for path in ("/metrics", "/healthz", "/readyz", "/session/ws?x=1", "/session/%77s", "/market/"):
                    require(request(port, valid, path) == 404, "unintended route accepted")
                    time.sleep(0.12)
                require(request(port, valid, method="POST") == 405, "non-GET accepted")
                require(len(engine.seen) + len(market.seen) == count, "unintended route reached upstream")
                # Saturate only the local mock endpoint; rate-limit refusal
                # must happen before forwarding to either upstream.
                time.sleep(1.2)
                throttled = 0
                accepted = 0
                count = len(engine.seen)
                for _ in range(40):
                    status = request(port, valid)
                    require(status in (101, 429), "unexpected burst result")
                    throttled += status == 429
                    accepted += status == 101
                require(throttled > 0 and accepted > 0, "rate limit not exercised")
                require(len(engine.seen) - count == accepted, "throttled request reached upstream")
            # Revoke the formerly valid certificate and start a fresh proxy.
            # Restart, rather than graceful reload, is required to drop old tunnels.
            openssl(tls, "ca", "-batch", "-config", "ca.cnf", "-revoke", "valid.crt")
            openssl(tls, "ca", "-batch", "-config", "ca.cnf", "-gencrl", "-out", "client-ca.crl")
            count = len(engine.seen) + len(market.seen)
            with proxy(root) as process:
                ready(port, process)
                reject_client(port, context(tls, "valid"))
                require(len(engine.seen) + len(market.seen) == count, "revoked identity reached upstream after restart")


    return {"kind": "synthetic_loopback_mtls", "valid_control_and_market_upgrade": True,
            "missing_foreign_expired_revoked_wrong_purpose_refused": True,
            "wrong_server_identity_refused": True, "bearer_forwarded": True,
            "forwarded_identity_stripped": True, "unexpected_routes_refused": True, "request_rate_limit_verified": True, "updated_crl_enforced_after_restart": True,
            "deployment_qualified": False}


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    print(json.dumps(qualify(), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
