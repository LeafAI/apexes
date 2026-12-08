#!/usr/bin/env python3
"""Capture exact read-only Binance Spot myTrades responses for offline review.

Explicit HMAC or pinned Ed25519 agent credential scope, fixed HTTPS endpoints, no order methods.
The capture receipt is a local observation, not an exchange attestation.
"""
import argparse
from contextlib import ExitStack
import hashlib
import hmac
import os
from pathlib import Path
import re
import stat
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import attest_execution_export as attestation
import canary_audit as audit
import review_spot_trade_aggregates as review
import spot_capture_agent as agent

HOSTS = {"mainnet": "https://api.binance.com",
         "testnet": "https://testnet.binance.vision"}
MAX_CONFIG = 8192
TIMEOUT = 8
RECV_WINDOW = 5000
MAX_CAPTURE_REQUESTS = 512
KEY_ENV = "APEXES_SPOT_CAPTURE_API_KEY"
SECRET_ENV = "APEXES_SPOT_CAPTURE_HMAC_SECRET"
require = audit.require
fields = attestation.exact_fields


def credential(value):
    require(type(value) is str and re.fullmatch(r"[A-Za-z0-9]{16,256}", value),
            "invalid capture credential")
    return value


def credential_digest(network, key):
    return hashlib.sha256(b"apexes-spot-capture-api-key-v1\0" +
                          network.encode() + b"\0" + key.encode()).hexdigest()


def selection_config(raw, statement):
    config = audit.parse(raw, MAX_CONFIG)
    require(type(config) is dict and type(config.get("schema_version")) is int,
            "unsupported capture configuration")
    common = ("schema_version", "network", "account_scope_sha256",
              "api_key_sha256", "symbols", "window")
    if "partition_saturated_pages" in config:
        common += ("partition_saturated_pages",)
        require(type(config["partition_saturated_pages"]) is bool, "invalid partition opt-in")
    if config["schema_version"] == 1:
        fields(config, common)
    elif config["schema_version"] == 2:
        fields(config, (*common, "signing", "agent_key_sha256"))
        require(config["signing"] == "ed25519_agent", "unsupported capture signer")
        audit.sha(config["agent_key_sha256"])
    else:
        raise ValueError("unsupported capture configuration")
    require(config["network"] in HOSTS, "unsupported capture network")
    audit.sha(config["account_scope_sha256"])
    audit.sha(config["api_key_sha256"])
    require(statement["report_kind"] == "window"
            and review.window_ms(config["window"]) == review.window_ms(statement["window"]),
            "capture window differs from report")
    symbols = config["symbols"]
    require(type(symbols) is list and 1 <= len(symbols) <= review.MAX_SYMBOLS,
            "invalid symbol scope")
    for symbol in symbols:
        review.asset(symbol)
    require(symbols == sorted(set(symbols)), "symbols must be unique and sorted")
    return config


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Client:
    def __init__(self, network, api_key, secret):
        self.host = HOSTS[network]
        self.api_key = credential(api_key)
        self.secret = credential(secret).encode("ascii")
        self.signer = lambda query: hmac.new(self.secret, query, hashlib.sha256).hexdigest()
        self.opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), NoRedirect())

    def get(self, path, query="", authenticated=False, maximum=4096):
        # No arbitrary URL, caller-controlled method, or path escapes.
        require((path, authenticated) in (("/api/v3/time", False), ("/api/v3/myTrades", True)),
                "unsupported request")
        url = self.host + path + ("?" + query if query else "")
        headers = {"Accept": "application/json", "Accept-Encoding": "identity"}
        if authenticated:
            headers["X-MBX-APIKEY"] = self.api_key
        request = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with self.opener.open(request, timeout=TIMEOUT) as response:
                require(response.status == 200
                        and response.headers.get_content_type() == "application/json"
                        and response.headers.get("Content-Encoding", "identity") == "identity",
                        "unexpected response")
                raw = response.read(maximum + 1)
        except urllib.error.HTTPError as error:
            error.close()
            # Never echo the URL, signature, header, or exchange error body.
            raise ValueError("venue HTTP refusal") from None
        except (OSError, urllib.error.URLError):
            raise ValueError("venue transport failure") from None
        require(0 < len(raw) <= maximum, "response exceeds capacity")
        return raw

    def server_time(self):
        before = time.monotonic()
        raw = self.get("/api/v3/time")
        value = audit.parse(raw, 4096)
        fields(value, ("serverTime",))
        timestamp = review.integer(value["serverTime"], 1)
        require(time.monotonic() - before <= 2, "server clock query too slow")
        return timestamp

    def trades(self, symbol, first, last):
        timestamp = self.server_time()
        require(last - 1 <= timestamp, "capture interval not yet closed")
        params = [
            ("symbol", review.asset(symbol)), ("startTime", first),
            ("endTime", last - 1), ("limit", review.PAGE_LIMIT),
            ("recvWindow", RECV_WINDOW), ("timestamp", timestamp),
        ]
        query = urllib.parse.urlencode(params)
        started = time.monotonic()
        signature = self.signer(query.encode("ascii"))
        require(time.monotonic() - started <= 3, "capture signature too slow")
        return self.get("/api/v3/myTrades", query + "&" + urllib.parse.urlencode({"signature": signature}),
                        authenticated=True, maximum=review.MAX_PAGE_BYTES)


class AgentClient(Client):
    def __init__(self, network, api_key, signer):
        self.host = HOSTS[network]
        self.api_key = credential(api_key)
        self.signer = signer.sign
        self.opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), NoRedirect())


class PartitionWitnesses:
    """Reconcile every observed saturated-parent row to a retained leaf.

    This is consistency evidence within one capture, not proof of venue
    completeness. Exact canonical row digests preserve all wire fields.
    """
    def __init__(self):
        self.pending = {}

    @staticmethod
    def digest(trade):
        return attestation.sha(audit.canonical(trade))

    def parent(self, rows, admitted):
        for trade in rows:
            key = (trade["symbol"], trade["id"])
            require(key not in admitted, "saturated parent reuses retained trade identity")
            digest = self.digest(trade)
            require(self.pending.setdefault(key, digest) == digest,
                    "saturated parent trade changed during subdivision")
            require(len(self.pending) <= review.MAX_RETAINED_TRADES,
                    "saturated parent witness capacity exhausted")

    def leaf(self, rows):
        for trade in rows:
            key = (trade["symbol"], trade["id"])
            if key in self.pending:
                require(self.pending.pop(key) == self.digest(trade),
                        "retained leaf differs from saturated parent trade")

    def finish_symbol(self):
        require(not self.pending, "saturated parent trade missing from retained partitions")


def capture(config, statement, client):
    first, last = review.window_ms(config["window"])
    pages = {}
    captures = []
    partitioned = config.get("partition_saturated_pages", False)
    version = 2 if partitioned else 1
    budget = review.CaptureBudget()
    requests = 0
    for symbol in config["symbols"]:
        witnesses = PartitionWitnesses()
        pending = [(first, last)]
        while pending:
            begin, end = pending.pop()
            requests += 1
            require(requests <= MAX_CAPTURE_REQUESTS, "capture request budget exhausted")
            raw = client.trades(symbol, begin, end)
            row = {"symbol": symbol, "endpoint": "/api/v3/myTrades",
                   "start_time_ms": begin, "end_time_ms_inclusive": end - 1,
                   "limit": review.PAGE_LIMIT, "response_sha256": attestation.sha(raw)}
            count = review.venue_page(raw, row, {}, {}, allow_saturated=partitioned)
            if count == review.PAGE_LIMIT:
                # A saturated response is never retained or treated as
                # complete. Bisect exact integer-millisecond boundaries.
                require(end - begin > 1, "saturated single-millisecond partition")
                witnesses.parent(audit.parse(raw, review.MAX_PAGE_BYTES), budget.identities)
                middle = begin + (end - begin) // 2
                pending.extend(((middle, end), (begin, middle)))
                continue
            require(len(captures) < review.MAX_CAPTURES, "capture partition capacity exhausted")
            budget.admit(raw, row, {}, {})
            if partitioned:
                witnesses.leaf(audit.parse(raw, review.MAX_PAGE_BYTES))
            pages[review.capture_key({"schema_version": version}, row)] = raw
            captures.append(row)
        witnesses.finish_symbol()
    manifest = {
        "schema_version": version, "kind": "binance_spot_mytrades_selection",
        "account_scope_sha256": config["account_scope_sha256"],
        **{key: statement[key] for key in ("database_identity_sha256", "journal_sha256",
                                          "report_sha256", "selection_sha256")},
        "window": statement["window"], "captures": captures,
    }
    # Reuse the comparator's exact manifest admission.
    review.manifest(audit.canonical(manifest), statement)
    return manifest, pages


def output_parent(directory):
    parent = Path(directory).absolute().parent
    info = parent.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid()
            and not info.st_mode & 0o077, "output requires a private owned parent")
    require(not os.path.lexists(directory), "output directory already exists")


def publish(directory, config_raw, manifest, pages):
    # Caller must use a trusted private parent. An exclusive directory is
    # our transaction boundary; manifest.json is published last.
    directory = Path(directory)
    output_parent(directory)
    directory.mkdir(mode=0o700, parents=False, exist_ok=False)
    written = []
    try:
        for symbol, raw in sorted(pages.items()):
            path = directory / review.capture_filename(symbol)
            audit.write_exclusive(path, raw)
            written.append(path)
        receipt = {
            "schema_version": 1, "kind": "binance_spot_readonly_capture_receipt",
            "config_sha256": attestation.sha(config_raw),
            "manifest_sha256": attestation.sha(audit.canonical(manifest)),
            "network": audit.parse(config_raw, MAX_CONFIG)["network"],
            "api_key_sha256": audit.parse(config_raw, MAX_CONFIG)["api_key_sha256"],
            "source_authenticity_independently_verified": False,
            "account_scope_independently_verified": False,
            "venue_coverage_verified": False,
            "capture_count": len(pages),
        }
        config = audit.parse(config_raw, MAX_CONFIG)
        if config["schema_version"] == 2:
            receipt["schema_version"] = 2
            receipt["signing"] = "ed25519_agent"
            receipt["agent_key_sha256"] = config["agent_key_sha256"]
        path = directory / "capture-receipt.json"
        audit.write_exclusive(path, audit.canonical(receipt))
        written.append(path)
        audit.write_exclusive(directory / "manifest.json", audit.canonical(manifest))
    except BaseException:
        # Remove only files created in this invocation; never recurse into
        # an existing directory. A crash may leave an incomplete directory
        # without its final manifest; that is not a completed capture.
        for path in reversed(written):
            path.unlink(missing_ok=True)
        try:
            directory.rmdir()
        except OSError:
            pass
        raise


def run(args, environment=os.environ, client_factory=Client,
        agent_factory=agent.Agent, agent_client_factory=AgentClient):
    with ExitStack() as stack:
        def read(path, maximum, pin):
            return stack.enter_context(audit.pinned_regular(path, maximum, pin))[0]
        selection = read(args.selection, attestation.MAX_SELECTION, args.selection_sha256)
        report = read(args.report, attestation.MAX_REPORT, args.report_sha256)
        config_raw = read(args.config, MAX_CONFIG, args.config_sha256)
        statement = attestation.validate_export(selection, report)
        require(attestation.selected(selection).get("expected_journal_sha256") ==
                statement["journal_sha256"], "independent journal digest required")
        config = selection_config(config_raw, statement)
        review.oms_amounts(report, set(config["symbols"]))
        output_parent(args.output_dir)
        key = credential(environment.get(KEY_ENV))
        require(credential_digest(config["network"], key) == config["api_key_sha256"],
                "credential selection mismatch")
        if config["schema_version"] == 1:
            require(agent.SOCKET_ENV not in environment, "ambiguous capture signer")
            secret = credential(environment.get(SECRET_ENV))
            require(key != secret, "invalid distinct credential")
            client = client_factory(config["network"], key, secret)
        else:
            require(SECRET_ENV not in environment, "ambiguous capture signer")
            signer = agent_factory(environment.get(agent.SOCKET_ENV), config["agent_key_sha256"])
            client = agent_client_factory(config["network"], key, signer)
        manifest, pages = capture(config, statement, client)
    publish(args.output_dir, config_raw, manifest, pages)
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "report", "config"):
        parser.add_argument("--" + name, type=Path, required=True)
        parser.add_argument("--" + name + "-sha256", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        return run(args)
    except (OSError, ValueError, TypeError, OverflowError, RecursionError):
        print("Spot trade history capture refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
