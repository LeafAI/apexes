#!/usr/bin/env python3
"""Independently verify retained OKX funding observations and accounting.

This offline verifier checks exact retained public REST response bytes. It
never infers historical publication time from settlement time or retrieval
metadata, and does not claim exchange signatures or production qualification.
"""
import argparse
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
from urllib.parse import parse_qs, urlsplit

SOURCE = "OKX public REST API"
INSTRUMENT = "BTC-USDT-SWAP"
FUNDING_PATH = "/api/v5/public/funding-rate-history"
MARK_PATH = "/api/v5/market/history-mark-price-candles"
INTERVAL_MS = 8 * 60 * 60 * 1000
MAX_FILE = 1024 * 1024
HEX = re.compile(r"[0-9a-f]{64}")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON field")
        result[key] = value
    return result


def reject_number(_):
    raise ValueError("unexpected JSON numeric literal")


def parse_json(raw):
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                      parse_float=reject_number, parse_constant=reject_number)


def read_regular(directory_fd, name):
    require(type(name) is str and name not in ("", ".", "..")
            and "/" not in name and "\\" not in name,
            "invalid fixture file name")
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                 dir_fd=directory_fd)
    try:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                and before.st_size <= MAX_FILE,
                "fixture must be a bounded singly-linked regular file")
        chunks = bytearray()
        while len(chunks) <= MAX_FILE:
            block = os.read(fd, min(65536, MAX_FILE + 1 - len(chunks)))
            if not block:
                break
            chunks.extend(block)
        after = os.fstat(fd)
        named = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        identity = lambda info: (info.st_dev, info.st_ino, info.st_mode,
                                 info.st_nlink, info.st_size, info.st_mtime_ns,
                                 info.st_ctime_ns)
        require(identity(before) == identity(after) == identity(named),
                "fixture identity changed while reading")
        require(len(chunks) <= MAX_FILE, "oversized fixture")
        return bytes(chunks)
    finally:
        os.close(fd)


def utc(value):
    require(type(value) is str, "timestamp must be a string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise ValueError("invalid RFC3339 timestamp") from None
    require(parsed.tzinfo is not None and parsed.utcoffset().total_seconds() == 0,
            "timestamp must be UTC")
    return parsed


def epoch_ms(value):
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    elapsed = value - epoch
    return elapsed.days * 86_400_000 + elapsed.seconds * 1000 + elapsed.microseconds // 1000


def decimal(value, name):
    require(type(value) is str and len(value) <= 64, f"invalid {name}")
    try:
        result = Decimal(value)
    except InvalidOperation:
        raise ValueError(f"invalid {name}") from None
    require(result.is_finite(), f"nonfinite {name}")
    return result


def endpoint(url, path, expected):
    require(type(url) is str and len(url) <= 2048, "invalid endpoint URL")
    parsed = urlsplit(url)
    require(parsed.scheme == "https" and parsed.netloc == "www.okx.com"
            and parsed.path == path and not parsed.fragment,
            "endpoint is not the official OKX public API")
    query = parse_qs(parsed.query, keep_blank_values=True, strict_parsing=True)
    require(set(query) == set(expected), "unexpected endpoint query parameters")
    for key, value in expected.items():
        require(query[key] == [str(value)], f"unexpected endpoint parameter {key}")


def validate_manifest(manifest):
    expected = {"schema_version", "source", "instrument_id", "settlement_date_utc",
                "funding_rate_endpoint", "mark_price_candle_endpoints",
                "selected_funding_boundaries_utc", "publication_time_note",
                "files", "retrieval_window_by_file_utc"}
    require(type(manifest) is dict and set(manifest) == expected,
            "unexpected selection manifest fields")
    require(type(manifest["schema_version"]) is int and manifest["schema_version"] == 1,
            "unsupported selection manifest version")
    require(manifest["source"] == SOURCE and manifest["instrument_id"] == INSTRUMENT,
            "unexpected funding source or instrument")
    note = manifest["publication_time_note"]
    require(type(note) is str and "no separate" in note.lower()
            and "settlement boundary" in note.lower()
            and "pre-boundary" in note.lower(),
            "missing explicit no-lookahead availability limitation")
    try:
        date = datetime.strptime(manifest["settlement_date_utc"], "%Y-%m-%d").replace(
            tzinfo=timezone.utc)
    except (TypeError, ValueError):
        raise ValueError("invalid settlement date") from None
    values = manifest["selected_funding_boundaries_utc"]
    require(type(values) is list and len(values) == 3,
            "fixture must retain exactly three funding boundaries")
    boundaries = [utc(value) for value in values]
    require(boundaries == sorted(set(boundaries)), "funding boundaries are not unique and ordered")
    require(all(value.date() == date.date() for value in boundaries),
            "selected boundary outside settlement date")
    require(all(value.microsecond == 0 and epoch_ms(value) % INTERVAL_MS == 0
                for value in boundaries), "funding boundary is not on an exact 8-hour UTC schedule")
    require([epoch_ms(value) for value in boundaries] ==
            [epoch_ms(date) + i * INTERVAL_MS for i in range(3)],
            "fixture does not cover the complete UTC settlement day")
    return boundaries


def verify_retrieval_windows(manifest, names, boundaries):
    windows = manifest["retrieval_window_by_file_utc"]
    require(type(windows) is dict and set(windows) == set(names),
            "retrieval windows must cover every retained response exactly")
    for value in windows.values():
        require(type(value) is dict and set(value) == {"started_at_utc", "completed_at_utc"},
                "invalid retrieval window schema")
        started, completed = utc(value["started_at_utc"]), utc(value["completed_at_utc"])
        require(started <= completed, "retrieval window is reversed")
        require(epoch_ms(started) > epoch_ms(boundaries[-1]),
                "fixture retrieval must occur after historical settlement")


def verify_endpoints(manifest, boundaries):
    day_end = epoch_ms(boundaries[-1]) + INTERVAL_MS - 1
    endpoint(manifest["funding_rate_endpoint"], FUNDING_PATH,
             {"instId": INSTRUMENT, "after": day_end + 1, "limit": 3})
    urls = manifest["mark_price_candle_endpoints"]
    require(type(urls) is list and len(urls) == len(boundaries),
            "mark-price endpoint count mismatch")
    for url, boundary in zip(urls, boundaries):
        endpoint(url, MARK_PATH, {"instId": INSTRUMENT, "bar": "1m",
                                  "after": epoch_ms(boundary) + 60_000, "limit": 1})


def verify_funding_records(records, boundaries):
    require(type(records) is dict and set(records) == {"code", "data", "msg"}
            and records["code"] == "0" and records["msg"] == "",
            "OKX funding response is not a successful API envelope")
    data = records["data"]
    require(type(data) is list and len(data) == len(boundaries),
            "funding response count does not match selected boundaries")
    by_time = {}
    for record in data:
        require(type(record) is dict and set(record) == {
            "formulaType", "fundingRate", "fundingTime", "instId", "instType",
            "method", "realizedRate"}, "unexpected OKX funding record fields")
        require(record["instId"] == INSTRUMENT and record["instType"] == "SWAP"
                and record["formulaType"] == "withRate"
                and record["method"] == "current_period",
                "unexpected OKX instrument, formula or funding method")
        timestamp = record["fundingTime"]
        require(type(timestamp) is str and timestamp.isdigit(), "invalid funding timestamp")
        timestamp = int(timestamp)
        require(timestamp not in by_time, "duplicate funding settlement timestamp")
        rate = decimal(record["fundingRate"], "funding rate")
        realized = decimal(record["realizedRate"], "realized funding rate")
        require(rate == realized, "fundingRate differs from realizedRate")
        by_time[timestamp] = rate
    result = []
    for boundary in boundaries:
        timestamp = epoch_ms(boundary)
        require(timestamp in by_time, "missing selected funding settlement")
        result.append({"boundary_utc": boundary.isoformat().replace("+00:00", "Z"),
                       "funding_time_ms": timestamp, "funding_rate": str(by_time[timestamp])})
    require(set(by_time) == {epoch_ms(value) for value in boundaries},
            "funding response contains an unselected settlement")
    require(any(Decimal(item["funding_rate"]) < 0 for item in result)
            and any(Decimal(item["funding_rate"]) > 0 for item in result),
            "fixture must exercise both positive and negative funding")
    return result


def verify_mark_candle(envelope, boundary):
    require(type(envelope) is dict and set(envelope) == {"code", "data", "msg"}
            and envelope["code"] == "0" and envelope["msg"] == "",
            "OKX mark-price response is not a successful API envelope")
    data = envelope["data"]
    require(type(data) is list and len(data) == 1,
            "mark-price response must contain exactly one selected candle")
    candle = data[0]
    require(type(candle) is list and len(candle) == 6,
            "invalid OKX mark-price candle shape")
    start = epoch_ms(boundary)
    require(candle[0] == str(start), "mark-price candle does not open at funding boundary")
    opening, high, low, close = [decimal(value, "mark-price OHLC") for value in candle[1:5]]
    require(low > 0 and low <= opening <= high and low <= close <= high,
            "invalid mark-price candle range")
    require(candle[5] == "1", "mark-price candle is not confirmed")
    return {"open_time_ms": start, "open": str(opening), "high": str(high),
            "low": str(low), "close": str(close), "confirmed": True}


def verify_fixture(directory):
    directory = Path(directory).absolute()
    dir_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        manifest = parse_json(read_regular(dir_fd, "selection.json"))
        boundaries = validate_manifest(manifest)
        files = manifest["files"]
        mark_names = [f"mark-price-{epoch_ms(value)}.json" for value in boundaries]
        expected_names = {"funding-rate.json", *mark_names}
        require(type(files) is dict and set(files) == expected_names,
                "retained response manifest does not match expected files")
        require(set(os.listdir(dir_fd)) == expected_names | {"selection.json", "README.md"},
                "fixture directory contains missing or unselected files")
        verify_retrieval_windows(manifest, expected_names, boundaries)
        verify_endpoints(manifest, boundaries)
        raw = {}
        for name, metadata in files.items():
            require(type(metadata) is dict and set(metadata) == {"sha256", "bytes"},
                    "invalid retained response metadata")
            require(type(metadata["sha256"]) is str and HEX.fullmatch(metadata["sha256"]),
                    "invalid retained response digest")
            require(type(metadata["bytes"]) is int and metadata["bytes"] > 0,
                    "invalid retained response byte count")
            body = read_regular(dir_fd, name)
            require(len(body) == metadata["bytes"], f"byte count mismatch: {name}")
            digest = hashlib.sha256(body).hexdigest()
            require(digest == metadata["sha256"], f"digest mismatch: {name}")
            raw[name] = body
        funding = verify_funding_records(parse_json(raw["funding-rate.json"]), boundaries)
        marks = [verify_mark_candle(parse_json(raw[name]), boundary)
                 for name, boundary in zip(mark_names, boundaries)]
        # Independent fixed-notional sign checks use no implementation code.
        notional = Decimal("10000")
        cash_checks = []
        for record in funding:
            rate = Decimal(record["funding_rate"])
            long_cash, short_cash = -notional * rate, notional * rate
            require(long_cash == -short_cash, "long/short funding cash is not symmetric")
            require((long_cash < 0) == (rate > 0), "long funding direction mismatch")
            require((short_cash < 0) == (rate < 0), "short funding direction mismatch")
            cash_checks.append({"boundary_utc": record["boundary_utc"],
                                "notional": str(notional), "long_cash": str(long_cash),
                                "short_cash": str(short_cash)})
        # Fixed-unit 2x reference using only selected OKX mark-candle opens.
        capital, leverage = Decimal("10000"), Decimal("2")
        marks_open = [Decimal(item["open"]) for item in marks]
        units = capital * leverage / marks_open[0]
        funding_cash = sum((-units * marks_open[index] * Decimal(funding[index]["funding_rate"])
                            for index in range(1, len(funding))), Decimal("0"))
        price_pnl = units * (marks_open[-1] - marks_open[0])
        long_equity, short_equity = capital + price_pnl + funding_cash, capital - price_pnl - funding_cash
        benchmark = {"capital": str(capital), "leverage": str(leverage), "fixed_units": str(units),
                     "start_mark_open_proxy": str(marks_open[0]),
                     "end_mark_open_proxy": str(marks_open[-1]),
                     "price_pnl": str(price_pnl), "funding_cash": str(funding_cash),
                     "long_final_equity": str(long_equity), "short_final_equity": str(short_equity),
                     "assumptions": ["fixed units", "one-minute mark-candle open proxy at each boundary",
                                     "no fees", "no rebalancing", "no liquidation simulation"]}
        return {"schema_version": 1, "kind": "independent_funding_provenance_review",
                "source": SOURCE, "instrument_id": INSTRUMENT,
                "settlement_date_utc": manifest["settlement_date_utc"],
                "raw_response_sha256": {name: metadata["sha256"] for name, metadata in files.items()},
                "retrieval_windows": manifest["retrieval_window_by_file_utc"],
                "funding_records": funding, "mark_price_checks": marks,
                "fixed_notional_signed_cash_checks": cash_checks,
                "leveraged_benchmark": benchmark,
                "publication_availability": "settlement_boundary_only",
                "source_signature_verified": False,
                "publication_timestamp_verified": False,
                "production_qualified": False}
    finally:
        os.close(dir_fd)


def verify_all(root):
    report = verify_fixture(Path(root) / "okx-funding-2026-12-01")
    return {"schema_version": 1, "kind": "okx_funding_provenance_review_set",
            "fixtures": [report], "positive_and_negative_rates_verified": True,
            "source_signature_verified": False,
            "publication_timestamp_verified": False, "production_qualified": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("crates/apexes-backtest/tests/fixtures"))
    args = parser.parse_args()
    try:
        result = verify_all(args.root)
    except (ValueError, TypeError, KeyError, OSError, ArithmeticError, RecursionError):
        print("OKX funding provenance verification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
