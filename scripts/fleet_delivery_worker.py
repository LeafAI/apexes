"""Isolate one selected HTTPS delivery attempt behind a hard parent deadline.

No automatic retry, no receipt from the recipient beyond HTTP acceptance.
The outbox owner alone may commit acceptance after a verified worker exit.
"""
import base64
import binascii
import hashlib
from pathlib import Path
import subprocess
import sys
import time

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import canary_audit as audit
import fleet_mtls
import fleet_observation_workers as ipc
import record_fleet_incidents as history
import relay_session_alerts as relay

ATTEMPT_SECONDS = 5.0
BATCH_SECONDS = 15.0
require = audit.require


def payload_digest(raw):
    return hashlib.sha256(raw).hexdigest()


def request_frame(url, key, raw, token, tls=None):
    require(type(raw) is bytes and 0 < len(raw) <= history.MAX_ROW,
            "invalid delivery body size")
    payload = {"url": relay.endpoint(url, False), "key": audit.sha(key),
               "body": base64.b64encode(raw).decode("ascii"),
               "token": relay.token({"token": token}, "token")}
    if tls is not None:
        fleet_mtls.bundle_selection(tls)
        payload["tls"] = tls
    return ipc.frame(payload)


def parse_request_with_tls(data):
    value = ipc.parse_frame(data)
    keys = {"url", "key", "body", "token"}
    require(type(value) is dict and set(value) in (keys, keys | {"tls"}),
            "invalid delivery worker selection")
    tls = value.get("tls")
    if tls is not None:
        fleet_mtls.bundle_selection(tls)
    require(type(value["body"]) is str, "invalid delivery body encoding")
    raw = base64.b64decode(value["body"], validate=True)
    require(base64.b64encode(raw).decode("ascii") == value["body"]
            and 0 < len(raw) <= history.MAX_ROW, "invalid delivery body")
    body = audit.parse(raw, history.MAX_ROW)
    require(audit.canonical(body) == raw, "noncanonical delivery body")
    return (relay.endpoint(value["url"], False), audit.sha(value["key"]),
            raw, relay.token({"token": value["token"]}, "token"), tls)


def parse_request(data):
    url, key, raw, token, _ = parse_request_with_tls(data)
    return url, key, raw, token


def acceptance(key, raw):
    return {"accepted": True, "key": key, "body_sha256": payload_digest(raw)}


class DeadlineTransport:
    """Sequential one-shot workers share one monotonic batch budget.

    Credentials travel only over the worker's private stdin pipe.
    An expired or malformed response never admits a later event.
    """
    def __init__(self, token, *, worker_path=None, tls=None):
        self.token = relay.token({"token": token}, "token")
        self.worker_path = worker_path or Path(__file__).resolve()
        if tls is not None:
            fleet_mtls.bundle_selection(tls)
        self.tls = tls
        self.batch_deadline = None
        self.refused = False

    def send(self, url, key, payload):
        if self.refused:
            raise relay.Refused("previous delivery attempt uncertain")
        try:
            now = time.monotonic()
            if self.batch_deadline is None:
                self.batch_deadline = now + BATCH_SECONDS
            deadline = min(now + ATTEMPT_SECONDS, self.batch_deadline)
            require(now < deadline, "delivery deadline exhausted")
            raw = payload.encode("ascii")
            frame = request_frame(url, key, raw, self.token, tls=self.tls)
            require(time.monotonic() < deadline, "delivery deadline exhausted")
            workers = []
            try:
                worker = ipc.Worker(self.worker_path)
                workers.append(worker)
                response, = ipc.exchange(workers, [frame], deadline, terminal=True)
                require(time.monotonic() < deadline and response == acceptance(key, raw)
                        and type(response.get("accepted")) is bool,
                        "delivery acceptance not established")
                code = worker.process.wait(timeout=max(0.0, deadline - time.monotonic()))
                require(code == 0 and time.monotonic() < deadline,
                        "delivery worker did not complete before deadline")
            finally:
                ipc.cleanup(workers)
        except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError,
                subprocess.SubprocessError, relay.Refused):
            self.refused = True
            raise relay.Refused("delivery attempt uncertain; retain pending event") from None


def worker():
    try:
        url, key, raw, token, tls = parse_request_with_tls(sys.stdin.buffer.readline(ipc.MAX_FRAME + 1))
        tls_context = fleet_mtls.context(tls) if tls is not None else None
        relay.WebhookTransport(token, tls_context=tls_context).send(url, key, raw.decode("ascii"))
        sys.stdout.buffer.write(ipc.frame(acceptance(key, raw)))
        sys.stdout.buffer.flush()
        return 0
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError,
            binascii.Error, relay.Refused):
        return 1


if __name__ == "__main__":
    sys.exit(worker())
