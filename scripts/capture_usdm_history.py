#!/usr/bin/env python3
"""Capture exact read-only Binance USD-M Futures userTrades and income responses.

Explicit HMAC credential scope, fixed HTTPS endpoints, no order or margin methods.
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
import review_usdm_income as income_review
import review_usdm_trade_evidence as trade_review

HOSTS = {
    "mainnet": "https://fapi.binance.com",
    "demo": "https://demo-fapi.binance.com",
}
MAX_CONFIG = 8192
TIMEOUT = 8
RECV_WINDOW = 5000
MAX_CAPTURE_REQUESTS = 512
KEY_ENV = "APEXES_USDM_CAPTURE_API_KEY"
SECRET_ENV = "APEXES_USDM_CAPTURE_HMAC_SECRET"
require = audit.require
fields = attestation.exact_fields


def credential(value):
    require(type(value) is str and re.fullmatch(r"[A-Za-z0-9]{16,256}", value),
            "invalid capture credential")
    return value


def credential_digest(network, key):
    return hashlib.sha256(
        b"apexes-usdm-capture-api-key-v1\0" + network.encode() + b"\0" + key.encode()
    ).hexdigest()


def selection_config(raw, statement):
    config = audit.parse(raw, MAX_CONFIG)
    require(type(config) is dict and type(config.get("schema_version")) is int,
            "unsupported capture configuration")
    common = ("schema_version", "network", "account_scope_sha256",
              "api_key_sha256", "symbols", "window")
    allowed_optional = ("partition_saturated_pages", "capture_income")
    extra = tuple(k for k in allowed_optional if k in config)
    require(config["schema_version"] == 1, "unsupported capture configuration")
    fields(config, (*common, *extra))
    if "partition_saturated_pages" in config:
        require(type(config["partition_saturated_pages"]) is bool, "invalid partition opt-in")
    if "capture_income" in config:
        require(type(config["capture_income"]) is bool, "invalid income capture opt-in")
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
        require((path, authenticated) in (
            ("/fapi/v1/time", False),
            ("/fapi/v1/userTrades", True),
            ("/fapi/v1/income", True),
        ), "unsupported request")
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
        raw = self.get("/fapi/v1/time")
        value = audit.parse(raw, 4096)
        fields(value, ("serverTime",))
        timestamp = review.integer(value["serverTime"], 1)
        require(time.monotonic() - before <= 2, "server clock query too slow")
        return timestamp

    def _signed_get(self, path, params):
        started = time.monotonic()
        query = urllib.parse.urlencode(params)
        signature = self.signer(query.encode("ascii"))
        require(time.monotonic() - started <= 3, "capture signature too slow")
        return self.get(
            path,
            query + "&" + urllib.parse.urlencode({"signature": signature}),
            authenticated=True,
            maximum=review.MAX_PAGE_BYTES,
        )

    def trades(self, symbol, first, last):
        timestamp = self.server_time()
        require(last - 1 <= timestamp, "capture interval not yet closed")
        return self._signed_get("/fapi/v1/userTrades", [
            ("symbol", review.asset(symbol)),
            ("startTime", first),
            ("endTime", last - 1),
            ("limit", review.PAGE_LIMIT),
            ("recvWindow", RECV_WINDOW),
            ("timestamp", timestamp),
        ])

    def income(self, first, last):
        timestamp = self.server_time()
        require(last - 1 <= timestamp, "capture interval not yet closed")
        return self._signed_get("/fapi/v1/income", [
            ("startTime", first),
            ("endTime", last - 1),
            ("limit", review.PAGE_LIMIT),
            ("recvWindow", RECV_WINDOW),
            ("timestamp", timestamp),
        ])


def _validate_trade_page(raw, symbol, begin, end, seen):
    page = audit.parse(raw, review.MAX_PAGE_BYTES)
    require(type(page) is list and len(page) <= review.PAGE_LIMIT,
            "invalid USD-M trade page")
    for row in page:
        trade_review.validate_trade_row_fields(row)
        require(row["symbol"] == symbol, "unexpected USD-M symbol")
        key = (symbol, str(review.integer(row["id"])))
        require(row["side"] in ("BUY", "SELL") and row["positionSide"] == "BOTH",
                "unsupported USD-M trade side or positionSide")
        require(type(row["buyer"]) is bool and type(row["maker"]) is bool,
                "invalid USD-M trade flags")
        ts = review.integer(row["time"])
        require(begin <= ts < end, "USD-M trade outside requested interval")
        if len(page) < review.PAGE_LIMIT:
            require(key not in seen, "duplicate USD-M trade identity")
            seen.add(key)
            require(len(seen) <= review.MAX_RETAINED_TRADES,
                    "selected trade count exceeds capacity")
    return len(page)


def _validate_income_page(raw, begin, end, seen):
    page = audit.parse(raw, review.MAX_PAGE_BYTES)
    require(type(page) is list and len(page) <= review.PAGE_LIMIT,
            "invalid USD-M income page")
    for row in page:
        fields(row, income_review.INCOME_FIELDS)
        ts = review.integer(row["time"])
        require(begin <= ts < end, "USD-M income row outside requested interval")
        kind = row["incomeType"]
        require(type(kind) is str and len(kind) > 0, "invalid USD-M incomeType")
        tx = review.integer(row["tranId"], 0)
        identity = (kind, tx)
        if len(page) < review.PAGE_LIMIT:
            require(identity not in seen, "duplicate USD-M income transaction identity")
            seen.add(identity)
            require(len(seen) <= income_review.MAX_INCOME_ROWS,
                    "income row count exceeds capacity")
    return len(page)


def capture(config, statement, client):
    first, last = review.window_ms(config["window"])
    partitioned = config.get("partition_saturated_pages", False)
    version = 2 if partitioned else 1
    pages = {}
    captures = []
    seen_trades = set()
    total_bytes = 0
    requests = 0

    for symbol in config["symbols"]:
        pending = [(first, last)]
        while pending:
            begin, end = pending.pop()
            requests += 1
            require(requests <= MAX_CAPTURE_REQUESTS, "capture request budget exhausted")
            raw = client.trades(symbol, begin, end)
            count = _validate_trade_page(raw, symbol, begin, end, seen_trades)
            if count == review.PAGE_LIMIT:
                require(partitioned, "saturated USD-M trade page without partition opt-in")
                require(end - begin > 1, "saturated single-millisecond partition")
                middle = begin + (end - begin) // 2
                pending.extend(((middle, end), (begin, middle)))
                continue
            require(len(captures) < review.MAX_CAPTURES, "capture partition capacity exhausted")
            total_bytes += len(raw)
            require(total_bytes <= review.MAX_CAPTURE_BYTES, "capture bytes exceed capacity")
            row = {
                "symbol": symbol,
                "endpoint": "/fapi/v1/userTrades",
                "start_time_ms": begin,
                "end_time_ms_inclusive": end - 1,
                "limit": review.PAGE_LIMIT,
                "response_sha256": attestation.sha(raw),
            }
            captures.append(row)
            key = review.capture_key({"schema_version": version}, row)
            pages[review.capture_filename(key)] = raw

    manifest = {
        "schema_version": version,
        "kind": "binance_usdm_usertrades_selection",
        "account_scope_sha256": config["account_scope_sha256"],
        **{key: statement[key] for key in (
            "database_identity_sha256", "journal_sha256",
            "report_sha256", "selection_sha256",
        )},
        "window": statement["window"],
        "captures": captures,
    }
    review.manifest(
        audit.canonical(manifest),
        statement,
        product="Perpetual",
    )

    income_captures = []
    if config.get("capture_income", True):
        seen_income = set()
        income_bytes = 0
        pending = [(first, last)]
        while pending:
            begin, end = pending.pop()
            requests += 1
            require(requests <= MAX_CAPTURE_REQUESTS, "capture request budget exhausted")
            raw = client.income(begin, end)
            count = _validate_income_page(raw, begin, end, seen_income)
            if count == review.PAGE_LIMIT:
                require(end - begin > 1, "saturated single-millisecond income partition")
                middle = begin + (end - begin) // 2
                pending.extend(((middle, end), (begin, middle)))
                continue
            require(len(income_captures) < review.MAX_CAPTURES,
                    "income partition capacity exhausted")
            income_bytes += len(raw)
            require(income_bytes <= review.MAX_CAPTURE_BYTES,
                    "income capture bytes exceed capacity")
            row = {
                "endpoint": "/fapi/v1/income",
                "start_time_ms": begin,
                "end_time_ms_inclusive": end - 1,
                "limit": review.PAGE_LIMIT,
                "symbol_filter": None,
                "income_type_filter": None,
                "page": 1,
                "response_sha256": attestation.sha(raw),
            }
            income_captures.append(row)
            pages[review.capture_filename(income_review.capture_key(row))] = raw

    return manifest, income_captures, pages


def output_parent(directory):
    parent = Path(directory).absolute().parent
    info = parent.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid()
            and not info.st_mode & 0o077, "output requires a private owned parent")
    require(not os.path.lexists(directory), "output directory already exists")


def publish(directory, config_raw, manifest, income_captures, pages,
            income_manifest=None):
    directory = Path(directory)
    output_parent(directory)
    directory.mkdir(mode=0o700, parents=False, exist_ok=False)
    written = []
    try:
        for filename, raw in sorted(pages.items()):
            path = directory / filename
            audit.write_exclusive(path, raw)
            written.append(path)
        config = audit.parse(config_raw, MAX_CONFIG)
        receipt = {
            "schema_version": 1,
            "kind": "binance_usdm_readonly_capture_receipt",
            "config_sha256": attestation.sha(config_raw),
            "manifest_sha256": attestation.sha(audit.canonical(manifest)),
            "network": config["network"],
            "api_key_sha256": config["api_key_sha256"],
            "source_authenticity_independently_verified": False,
            "account_scope_independently_verified": False,
            "venue_coverage_verified": False,
            "capture_count": len(manifest["captures"]),
            "income_capture_count": len(income_captures),
        }
        if income_manifest is not None:
            income_bytes = audit.canonical(income_manifest)
            receipt["income_manifest_sha256"] = attestation.sha(income_bytes)
            path = directory / "income-manifest.json"
            audit.write_exclusive(path, income_bytes)
            written.append(path)
        path = directory / "capture-receipt.json"
        audit.write_exclusive(path, audit.canonical(receipt))
        written.append(path)
        audit.write_exclusive(directory / "manifest.json", audit.canonical(manifest))
    except BaseException:
        for path in reversed(written):
            path.unlink(missing_ok=True)
        try:
            directory.rmdir()
        except OSError:
            pass
        raise


def run(args, environment=os.environ, client_factory=Client):
    with ExitStack() as stack:
        def read(path, maximum, pin):
            return stack.enter_context(audit.pinned_regular(path, maximum, pin))[0]
        selection = read(args.selection, attestation.MAX_SELECTION, args.selection_sha256)
        report = read(args.report, attestation.MAX_REPORT, args.report_sha256)
        config_raw = read(args.config, MAX_CONFIG, args.config_sha256)
        statement = attestation.validate_export(selection, report)
        require(attestation.selected(selection).get("expected_journal_sha256")
                == statement["journal_sha256"], "independent journal digest required")
        config = selection_config(config_raw, statement)
        review.oms_amounts(report, set(config["symbols"]), product="Perpetual")
        income_manifest = None
        if args.trade_evidence is not None or args.contracts is not None:
            require(args.trade_evidence is not None
                    and args.trade_evidence_sha256 is not None
                    and args.contracts is not None
                    and args.contracts_sha256 is not None,
                    "both trade-evidence and contracts pins are required for income-manifest")
            require(config.get("capture_income", True),
                    "income-manifest requested with capture_income disabled")
            read(args.trade_evidence, review.MAX_CAPTURE_BYTES, args.trade_evidence_sha256)
            read(args.contracts, trade_review.MAX_MAPPING, args.contracts_sha256)
        output_parent(args.output_dir)
        key = credential(environment.get(KEY_ENV))
        require(credential_digest(config["network"], key) == config["api_key_sha256"],
                "credential selection mismatch")
        secret = credential(environment.get(SECRET_ENV))
        require(key != secret, "invalid distinct credential")
        client = client_factory(config["network"], key, secret)
        manifest, income_captures, pages = capture(config, statement, client)
        if args.trade_evidence is not None:
            income_manifest = {
                "schema_version": 1,
                "kind": income_review.KIND,
                "account_scope_sha256": config["account_scope_sha256"],
                "database_identity_sha256": statement["database_identity_sha256"],
                "journal_sha256": statement["journal_sha256"],
                "selection_sha256": statement["selection_sha256"],
                "report_sha256": statement["report_sha256"],
                "trade_evidence_sha256": audit.sha(args.trade_evidence_sha256),
                "trade_manifest_sha256": attestation.sha(audit.canonical(manifest)),
                "contracts_sha256": audit.sha(args.contracts_sha256),
                "window": statement["window"],
                "captures": income_captures,
            }
        publish(args.output_dir, config_raw, manifest, income_captures, pages,
                income_manifest=income_manifest)
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("selection", "report", "config"):
        parser.add_argument("--" + name, required=True, type=Path)
        parser.add_argument("--" + name + "-sha256", required=True)
    parser.add_argument("--trade-evidence", type=Path)
    parser.add_argument("--trade-evidence-sha256")
    parser.add_argument("--contracts", type=Path)
    parser.add_argument("--contracts-sha256")
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        return run(args)
    except (OSError, ValueError, RuntimeError):
        print("USD-M capture refused", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
