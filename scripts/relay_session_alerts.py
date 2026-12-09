#!/usr/bin/env python3
"""Read-only session alert relay with a durable, bounded local delivery outbox.

Run once from a scheduler. A failed/uncertain HTTP delivery is retried using
the same event and idempotency key; the receiver must deduplicate that key.
"""
import argparse
import contextlib
import datetime as dt
import fcntl
import hashlib
import ipaddress
import json
import os
import re
from pathlib import Path
import sqlite3
import ssl
import stat
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid

MAX_CONFIG = 8192
MAX_RESPONSE = 65536
MAX_RETAINED = 10000
MAX_DELIVERIES = 8
TIMEOUT = 5
KINDS = frozenset((
    "snapshot_channel_closed", "snapshot_future_dated", "snapshot_stale",
    "engine_halted", "managed_health_degraded", "valuation_unavailable",
    "recent_order_rejected", "risk_limit_reached",
))
SOURCE_TOKEN_ENV = "APEXES_ALERT_SOURCE_TOKEN"
DESTINATION_TOKEN_ENV = "APEXES_ALERT_WEBHOOK_TOKEN"


class Refused(RuntimeError):
    """A deliberately sanitized error safe to print without credentials."""


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def strict_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise Refused("duplicate JSON field")
        result[key] = value
    return result


def decode(data):
    try:
        return json.loads(data, object_pairs_hook=strict_object)
    except (UnicodeError, ValueError, RecursionError):
        raise Refused("invalid JSON") from None


def fields(obj, expected):
    if not isinstance(obj, dict) or set(obj) != set(expected):
        raise Refused("unexpected JSON schema")


def label(value, maximum=256):
    if (not isinstance(value, str) or not value.strip()
            or len(value.encode("utf-8", errors="surrogatepass")) > maximum
            or any(ord(c) < 32 or 127 <= ord(c) < 160
                   or 0xD800 <= ord(c) <= 0xDFFF for c in value)):
        raise Refused("invalid identity")
    return value


def utc(value):
    if (not isinstance(value, str) or not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:[.][0-9]{1,9})?(?:Z|[+]00:00)", value)):
        raise Refused("invalid timestamp")
    try:
        timestamp = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        if timestamp.utcoffset() != dt.timedelta(0) or "T" not in value:
            raise ValueError
    except (ValueError, OverflowError):
        raise Refused("invalid UTC timestamp") from None
    return value


def occurrence(value):
    if not isinstance(value, str):
        raise Refused("invalid occurrence")
    try:
        parsed = uuid.UUID(value)
    except ValueError:
        raise Refused("invalid occurrence") from None
    if str(parsed) != value or parsed.version != 4:
        raise Refused("invalid occurrence")
    return value


def endpoint(value, source):
    value = label(value, 2048)
    if not value.isascii() or any(c.isspace() for c in value):
        raise Refused("invalid endpoint")
    try:
        parsed = urllib.parse.urlsplit(value)
        port = parsed.port
    except ValueError:
        raise Refused("invalid endpoint") from None
    if (not parsed.hostname or parsed.username is not None
            or parsed.password is not None or parsed.query or parsed.fragment
            or not parsed.path or "\\" in value
            or port == 0):
        raise Refused("invalid endpoint")
    if source:
        try:
            loopback = ipaddress.ip_address(parsed.hostname).is_loopback
        except ValueError:
            loopback = False
        if (parsed.scheme not in ("http", "https") or not loopback
                or parsed.path != "/session/alerts" or port is None):
            raise Refused("source must be an explicit loopback session alert endpoint")
    elif parsed.scheme != "https":
        raise Refused("webhook requires HTTPS")
    return value


def token(environment, name):
    value = environment.get(name)
    if (not isinstance(value, str) or not 16 <= len(value) <= 4096
            or not all(33 <= ord(c) <= 126 for c in value)):
        raise Refused("missing or invalid relay credential")
    return value


def read_config(path):
    with open(path, "rb") as source:
        if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
            raise Refused("configuration must be a regular file")
        raw = source.read(MAX_CONFIG + 1)
    if len(raw) > MAX_CONFIG:
        raise Refused("configuration exceeds capacity")
    obj = decode(raw)
    fields(obj, ("schema_version", "session_id", "source", "webhook"))
    if type(obj["schema_version"]) is not int or obj["schema_version"] != 1:
        raise Refused("unsupported configuration")
    label(obj["session_id"])
    endpoint(obj["source"], True)
    endpoint(obj["webhook"], False)
    return obj


def scope_for(config):
    return hashlib.sha256(
        b"apexes-alert-relay-v1\0" + canonical(config).encode()
    ).hexdigest()


def event_key(scope, event_id):
    return hashlib.sha256(
        b"apexes-alert-event-v1\0" + scope.encode() + b"\0" + event_id.encode()
    ).hexdigest()


def parse_snapshot(data, config):
    obj = decode(data)
    fields(obj, ("session_id", "alerts"))
    if obj["session_id"] != config["session_id"]:
        raise Refused("source session mismatch")
    alerts = obj["alerts"]
    if not isinstance(alerts, list) or len(alerts) > len(KINDS):
        raise Refused("invalid alert count")
    seen = set()
    seen_kinds = set()
    result = []
    for alert in alerts:
        fields(alert, ("kind", "occurrence", "first_observed_at", "acknowledgement"))
        kind = alert["kind"]
        if not isinstance(kind, str) or kind not in KINDS or kind in seen_kinds:
            raise Refused("unknown or duplicate alert kind")
        event_id = occurrence(alert["occurrence"])
        if event_id in seen:
            raise Refused("duplicate occurrence")
        seen.add(event_id)
        seen_kinds.add(kind)
        observed = utc(alert["first_observed_at"])
        ack = alert["acknowledgement"]
        if ack is not None:
            fields(ack, ("actor", "observed_at"))
            label(ack["actor"])
            utc(ack["observed_at"])
            # Already acknowledged on first observation: retain a tombstone,
            # not a new delivery. Never export operator identities.
        result.append(({
            "schema_version": 1, "event": "session_alert_observed",
            "session_id": obj["session_id"], "kind": kind,
            "occurrence": event_id, "first_observed_at": observed,
        }, ack is not None))
    return result


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class WebhookTransport:
    """Dedicated HTTPS delivery transport; no source credential or source calls."""
    def __init__(self, destination_token, *, tls_context=None):
        self.destination_token = destination_token
        # Default HTTPS verifies certificate and hostname. No ambient
        # proxy configuration or redirect is admitted.
        handlers = [urllib.request.ProxyHandler({}), NoRedirect()]
        if tls_context is not None:
            if not isinstance(tls_context, ssl.SSLContext):
                raise Refused("invalid TLS context")
            handlers.append(urllib.request.HTTPSHandler(context=tls_context))
        self.opener = urllib.request.build_opener(*handlers)

    def send(self, url, key, payload):
        request = urllib.request.Request(url, data=payload.encode(), headers={
            "Authorization": "Bearer " + self.destination_token,
            "Content-Type": "application/json",
            "Idempotency-Key": key,
        }, method="POST")
        try:
            with self.opener.open(request, timeout=TIMEOUT) as response:
                # No response body, receipt or asynchronous delivery claim
                # is inferred. Only a 2xx acceptance is persisted.
                if not 200 <= response.status < 300:
                    raise Refused("webhook response refused")
        except urllib.error.HTTPError as error:
            error.close()
            raise Refused("webhook HTTP failure") from None
        except (OSError, urllib.error.URLError, ValueError):
            raise Refused("webhook connection failed") from None



class Transport(WebhookTransport):
    def __init__(self, source_token, destination_token):
        if source_token == destination_token:
            raise Refused("source and webhook credentials must differ")
        super().__init__(destination_token)
        self.source_token = source_token

    def fetch(self, url):
        request = urllib.request.Request(url, headers={
            "Authorization": "Bearer " + self.source_token,
            "Accept": "application/json",
        }, method="GET")
        try:
            with self.opener.open(request, timeout=TIMEOUT) as response:
                if response.status != 200 or response.headers.get_content_type() != "application/json":
                    raise Refused("source response refused")
                if response.headers.get("Content-Encoding", "identity") != "identity":
                    raise Refused("encoded source response refused")
                data = response.read(MAX_RESPONSE + 1)
        except urllib.error.HTTPError as error:
            error.close()
            raise Refused("source HTTP failure") from None
        except (OSError, urllib.error.URLError, ValueError):
            raise Refused("source connection failed") from None
        if len(data) > MAX_RESPONSE:
            raise Refused("source response exceeds capacity")
        return data

def private_file(path):
    flags = os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW
    fd = os.open(path, flags, 0o600)
    info = os.fstat(fd)
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
            or info.st_mode & 0o077 or info.st_nlink != 1):
        os.close(fd)
        raise Refused("state file must be private and owned")
    return fd


@contextlib.contextmanager
def locked_outbox(directory, config):
    directory = Path(directory)
    if not directory.is_absolute():
        raise Refused("absolute private state directory required")
    directory.mkdir(mode=0o700, parents=False, exist_ok=True)
    info = directory.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
            or info.st_mode & 0o077):
        raise Refused("state directory must be private and owned")
    lock = private_file(directory / "relay.lock")
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Refused("another relay invocation holds the state lock") from None
        path = directory / "outbox.sqlite3"
        os.close(private_file(path))
        with contextlib.closing(sqlite3.connect(path, timeout=2)) as db:
            db.execute("PRAGMA journal_mode=DELETE")
            db.execute("PRAGMA synchronous=FULL")
            outbox = Outbox(db, scope_for(config))
            yield outbox
    finally:
        os.close(lock)


class Outbox:
    def __init__(self, db, scope):
        self.db = db
        self.scope = scope
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS relay_scope (singleton INTEGER PRIMARY KEY CHECK(singleton=1), scope TEXT NOT NULL)")
            db.execute("""CREATE TABLE IF NOT EXISTS events (
                occurrence TEXT PRIMARY KEY, delivery_key TEXT NOT NULL UNIQUE,
                payload TEXT NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('pending','accepted','suppressed'))
            )""")
            existing = db.execute("SELECT scope FROM relay_scope WHERE singleton=1").fetchone()
            if existing is None:
                if db.execute("SELECT COUNT(*) FROM events").fetchone()[0]:
                    raise Refused("unbound outbox rows")
                db.execute("INSERT INTO relay_scope VALUES (1, ?)", (scope,))
            elif existing != (scope,):
                raise Refused("outbox scope differs from configuration")

    def enqueue(self, snapshot):
        # Whole snapshot is validated before entering this transaction.
        # Scope and immutable payload bind each occurrence on every poll.
        added = 0
        with self.db:
            count = self.db.execute("SELECT COUNT(*) FROM events").fetchone()[0]
            for event, ack in snapshot:
                event_id = event["occurrence"]
                payload = canonical(event)
                key = event_key(self.scope, event_id)
                existing = self.db.execute(
                    "SELECT delivery_key,payload FROM events WHERE occurrence=?", (event_id,)
                ).fetchone()
                if existing is not None:
                    if existing != (key, payload):
                        raise Refused("occurrence evidence changed")
                    continue
                if count >= MAX_RETAINED:
                    raise Refused("outbox capacity reached")
                self.db.execute(
                    "INSERT INTO events VALUES (?,?,?,?)",
                    (event_id, key, payload, "suppressed" if ack else "pending"),
                )
                count += 1
                added += 1
        return added

    def pending(self):
        rows = self.db.execute(
            "SELECT occurrence,delivery_key,payload FROM events WHERE state='pending' ORDER BY rowid LIMIT ?",
            (MAX_DELIVERIES,),
        ).fetchall()
        for event_id, key, payload in rows:
            event = decode(payload)
            fields(event, ("schema_version", "event", "session_id", "kind", "occurrence", "first_observed_at"))
            if (type(event["schema_version"]) is not int or event["schema_version"] != 1
                    or event["event"] != "session_alert_observed"
                    or not isinstance(event["kind"], str) or event["kind"] not in KINDS
                    or occurrence(event["occurrence"]) != event_id
                    or event_key(self.scope, event_id) != key
                    or canonical(event) != payload):
                raise Refused("invalid retained delivery")
            label(event["session_id"])
            utc(event["first_observed_at"])
        return rows

    def accepted(self, event_id, key):
        with self.db:
            cursor = self.db.execute(
                "UPDATE events SET state='accepted' WHERE occurrence=? AND delivery_key=? AND state='pending'",
                (event_id, key),
            )
            if cursor.rowcount != 1:
                raise Refused("outbox acceptance state changed")

    def counts(self):
        rows = dict(self.db.execute("SELECT state,COUNT(*) FROM events GROUP BY state"))
        return {state: rows.get(state, 0) for state in ("pending", "accepted", "suppressed")}


def relay(config, outbox, transport):
    source_ok = True
    try:
        snapshot = parse_snapshot(transport.fetch(config["source"]), config)
        outbox.enqueue(snapshot)
    except Refused:
        # Pending events remain deliverable independently of the source.
        # The invocation nevertheless fails if this source observation failed.
        source_ok = False
    delivered = 0
    delivery_ok = True
    for event_id, key, payload in outbox.pending():
        if decode(payload)["session_id"] != config["session_id"]:
            raise Refused("retained delivery session differs")
        try:
            transport.send(config["webhook"], key, payload)
        except Refused:
            delivery_ok = False
            break
        # A crash after send but before commit causes at-least-once retry
        # with the same immutable body and idempotency key.
        outbox.accepted(event_id, key)
        delivered += 1
    return {
        "schema_version": 1, "source_ok": source_ok, "delivery_ok": delivery_ok,
        "accepted_this_run": delivered, **outbox.counts(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--state-dir", type=Path, required=True)
    args = parser.parse_args()
    try:
        config = read_config(args.config)
        transport = Transport(token(os.environ, SOURCE_TOKEN_ENV), token(os.environ, DESTINATION_TOKEN_ENV))
        with locked_outbox(args.state_dir, config) as outbox:
            result = relay(config, outbox, transport)
        print(canonical(result))
        return 0 if result["source_ok"] and result["delivery_ok"] and not result["pending"] else 2
    except Refused as error:
        print(f"alert relay refused: {error}", file=sys.stderr)
    except (OSError, sqlite3.Error, UnicodeError, ValueError):
        print("alert relay refused: local configuration or state failure", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
