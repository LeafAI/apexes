#!/usr/bin/env python3
"""Independently verify retained Binance funding fixtures and accounting claims.

This verifier is deliberately offline: it validates exact retained response
bytes and their retrieval manifests, but does not claim a source signature or
historical publication timestamp that the public endpoint does not expose.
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

SOURCE = "Binance USDⓈ-M Futures public REST API"
FUNDING_URL = "https://fapi.binance.com/fapi/v1/fundingRate"
MARK_URL = "https://fapi.binance.com/fapi/v1/markPriceKlines"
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
    raise ValueError("noninteger JSON number")


def parse_json(raw):
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                      parse_float=reject_number, parse_constant=reject_number)


def read_regular(directory_fd, name):
    require(type(name) is str and name not in ("", ".", "..")
            and "/" not in name and "\\" not in name,
            "invalid fixture file name")
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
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
    return (elapsed.days * 86_400_000 + elapsed.seconds * 1000
            + elapsed.microseconds // 1000)


def decimal(value, name):
    require(type(value) is str and len(value) <= 64, f"invalid {name}")
    try:
        result = Decimal(value)
    except InvalidOperation:
        raise ValueError(f"invalid {name}") from None
    require(result.is_finite(), f"nonfinite {name}")
    return result


def endpoint(url, expected_path, expected):
    require(type(url) is str and len(url) <= 2048, "invalid endpoint URL")
    parsed = urlsplit(url)
    require(parsed.scheme == "https" and parsed.netloc == "fapi.binance.com"
            and parsed.path == expected_path and not parsed.fragment,
            "endpoint is not the official Binance USD-M API")
    query = parse_qs(parsed.query, keep_blank_values=True, strict_parsing=True)
    require(set(query) == set(expected), "unexpected endpoint query parameters")
    for key, value in expected.items():
        require(query[key] == [str(value)], f"unexpected endpoint parameter {key}")


def validate_manifest(manifest):
    require(type(manifest) is dict, "selection manifest must be an object")
    positive = "selected_funding_boundaries_utc" in manifest
    expected = ({"schema_version", "source", "symbol", "settlement_date_utc",
                 "funding_rate_endpoint", "mark_price_kline_endpoints",
                 "selected_funding_boundaries_utc", "publication_time_note",
                 "files", "retrieval_window_by_file_utc"} if positive else
                {"schema_version", "source", "symbol", "settlement_date_utc",
                 "funding_rate_endpoint", "mark_price_kline_endpoint",
                 "scheduled_boundary_utc", "publication_time_note",
                 "files", "retrieval_window_by_file_utc"})
    require(set(manifest) == expected, "unexpected selection manifest fields")
    require(type(manifest["schema_version"]) is int and manifest["schema_version"] == 1,
            "unsupported selection manifest version")
    require(manifest["source"] == SOURCE and manifest["symbol"] == "BTCUSDT",
            "unexpected funding source or symbol")
    note = manifest["publication_time_note"]
    require(type(note) is str and "no separate" in note.lower()
            and "settlement boundary" in note.lower()
            and "pre-boundary" in note.lower(),
            "missing explicit no-lookahead availability assumption")
    try:
        date = datetime.strptime(manifest["settlement_date_utc"], "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        raise ValueError("invalid settlement date") from None
    if positive:
        boundaries = [utc(value) for value in manifest["selected_funding_boundaries_utc"]]
        require(len(boundaries) == 3 and boundaries == sorted(set(boundaries)),
                "positive fixture must retain three ordered boundaries")
        require(all(value.date() == date.date() for value in boundaries),
                "selected boundary outside settlement date")
    else:
        boundaries = [utc(manifest["scheduled_boundary_utc"])]
        require(len(boundaries) == 1 and boundaries[0].date() == date.date(),
                "negative fixture boundary does not match settlement date")
    for boundary in boundaries:
        ms = epoch_ms(boundary)
        require(boundary.microsecond == 0 and ms % INTERVAL_MS == 0,
                "funding boundary is not on an exact 8-hour UTC schedule")
    return positive, boundaries


def verify_retrieval_windows(manifest, file_names, boundaries):
    windows = manifest["retrieval_window_by_file_utc"]
    require(type(windows) is dict and set(windows) == set(file_names),
            "retrieval windows must cover every retained response exactly")
    for name, value in windows.items():
        require(type(value) is dict and set(value) == {"started_at_utc", "completed_at_utc"},
                "invalid retrieval window schema")
        started = utc(value["started_at_utc"])
        completed = utc(value["completed_at_utc"])
        require(started <= completed, "retrieval window is reversed")
        require(epoch_ms(started) > epoch_ms(boundaries[-1]),
                "fixture retrieval must occur after historical settlement")


def verify_funding_records(records, manifest, boundaries):
    require(type(records) is list and len(records) == len(boundaries),
            "funding response count does not match selected boundaries")
    result = []
    for record, boundary in zip(records, boundaries):
        require(type(record) is dict and set(record) == {
            "symbol", "fundingTime", "fundingRate", "markPrice", "rateType"},
            "invalid funding record fields")
        require(record["symbol"] == manifest["symbol"] and record["rateType"] == "Regular",
                "unexpected funding symbol or special rate type")
        funding_time = record["fundingTime"]
        require(type(funding_time) is int and funding_time >= 0,
                "invalid funding timestamp")
        scheduled = epoch_ms(boundary)
        require(0 <= funding_time - scheduled <= 1000,
                "funding timestamp is outside the one-second boundary tolerance")
        rate = decimal(record["fundingRate"], "funding rate")
        mark = decimal(record["markPrice"], "funding mark price")
        require(mark > 0, "funding mark price must be positive")
        result.append({"boundary_utc": boundary.isoformat().replace("+00:00", "Z"),
                       "raw_funding_time_ms": funding_time,
                       "funding_rate": str(rate), "mark_price": str(mark),
                       "rate_type": record["rateType"]})
    return result


def verify_mark_candle(raw, boundary, mark):
    candles = parse_json(raw)
    require(type(candles) is list and len(candles) >= 1,
            "mark-price response must contain a candle")
    candle = candles[0]
    require(type(candle) is list and len(candle) == 12,
            "invalid mark-price candle shape")
    start = epoch_ms(boundary)
    require(type(candle[0]) is int and candle[0] == start,
            "mark-price candle does not open at the selected funding boundary")
    high = decimal(candle[2], "mark-price candle high")
    low = decimal(candle[3], "mark-price candle low")
    require(low > 0 and high >= low and low <= mark <= high,
            "funding mark is outside independent mark-price candle range")
    require(type(candle[6]) is int and start <= candle[6] <= start + 59_999,
            "mark-price candle close time is outside its one-minute interval")
    return {"open_time_ms": start, "low": str(low), "high": str(high),
            "funding_mark_within_range": True}


def verify_endpoint_set(manifest, positive, boundaries):
    funding_start = epoch_ms(boundaries[0])
    if positive:
        settlement_date = datetime.strptime(
            manifest["settlement_date_utc"], "%Y-%m-%d").replace(tzinfo=timezone.utc)
        funding_end = epoch_ms(settlement_date) + 86_400_000 - 1
    else:
        funding_end = funding_start + 999
    endpoint(manifest["funding_rate_endpoint"], "/fapi/v1/fundingRate",
             {"symbol": "BTCUSDT", "startTime": funding_start,
              "endTime": funding_end, "limit": 10})
    if positive:
        urls = manifest["mark_price_kline_endpoints"]
        require(type(urls) is list and len(urls) == len(boundaries),
                "mark-price endpoint count mismatch")
    else:
        urls = [manifest["mark_price_kline_endpoint"]]
    for url, boundary in zip(urls, boundaries):
        start = epoch_ms(boundary)
        endpoint(url, "/fapi/v1/markPriceKlines",
                 {"symbol": "BTCUSDT", "interval": "1m", "startTime": start,
                  "endTime": start + 60_000, "limit": 2})


def verify_fixture(directory):
    directory = Path(directory).absolute()
    dir_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        manifest_raw = read_regular(dir_fd, "selection.json")
        manifest = parse_json(manifest_raw)
        positive, boundaries = validate_manifest(manifest)
        files = manifest["files"]
        require(type(files) is dict and "funding-rate.json" in files,
                "missing funding response digest")
        mark_names = sorted(name for name in files if name.startswith("mark-price"))
        require(len(mark_names) == len(boundaries), "mark response count mismatch")
        expected_names = {"funding-rate.json", *mark_names}
        require(set(files) == expected_names, "unexpected raw response names")
        directory_names = set(os.listdir(dir_fd))
        require(directory_names == expected_names | {"selection.json", "README.md"},
                "fixture directory contains missing or unselected files")
        verify_retrieval_windows(manifest, expected_names, boundaries)
        verify_endpoint_set(manifest, positive, boundaries)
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
        funding = verify_funding_records(parse_json(raw["funding-rate.json"]),
                                          manifest, boundaries)
        marks = []
        for index, (name, record, boundary) in enumerate(zip(mark_names, funding, boundaries)):
            candle = verify_mark_candle(raw[name], boundary, Decimal(record["mark_price"]))
            marks.append({"file": name, **candle})
        rate_values = [Decimal(record["funding_rate"]) for record in funding]
        require(all(value > 0 for value in rate_values) if positive
                else all(value < 0 for value in rate_values),
                "fixture does not represent the declared funding sign")
        # Independent signed linear cash equation for both position directions.
        cash = []
        for record in funding:
            rate = Decimal(record["funding_rate"])
            mark = Decimal(record["mark_price"])
            for quantity in (Decimal("1.25"), Decimal("-0.75")):
                delta = Decimal("0") - quantity * mark * rate
                expected_negative = quantity * rate > 0
                require((delta < 0) == expected_negative and (delta > 0) == (quantity * rate < 0),
                        "signed funding cash direction mismatch")
                cash.append({"boundary_utc": record["boundary_utc"],
                             "position_quantity": str(quantity),
                             "funding_cash": str(delta)})
        benchmark = None
        if positive:
            capital = Decimal("10000")
            leverage = Decimal("2")
            units = capital * leverage / Decimal(funding[0]["mark_price"])
            price_change = Decimal(funding[-1]["mark_price"]) - Decimal(funding[0]["mark_price"])
            funding_cash = sum((Decimal("0") - units * Decimal(record["mark_price"])
                                * Decimal(record["funding_rate"]) for record in funding[1:]),
                               Decimal("0"))
            long_equity = capital + units * price_change + funding_cash
            short_equity = capital - units * price_change - funding_cash
            require(long_equity.quantize(Decimal("0.00000001")) == Decimal("10470.01089889")
                    and short_equity.quantize(Decimal("0.00000001")) == Decimal("9529.98910111"),
                    "fixed-unit 2x benchmark identity mismatch")
            benchmark = {"capital": str(capital), "leverage": str(leverage),
                         "units": str(units), "funding_cash": str(funding_cash),
                         "long_final_equity": str(long_equity),
                         "short_final_equity": str(short_equity),
                         "assumptions": ["fixed units", "no fees", "no rebalancing",
                                         "no liquidation simulation"]}
        return {"schema_version": 1, "kind": "independent_funding_provenance_review",
                "source": SOURCE, "symbol": "BTCUSDT",
                "settlement_date_utc": manifest["settlement_date_utc"],
                "raw_response_sha256": {name: metadata["sha256"] for name, metadata in files.items()},
                "retrieval_windows": manifest["retrieval_window_by_file_utc"],
                "funding_records": funding, "mark_price_checks": marks,
                "signed_cash_checks": cash, "leveraged_benchmark": benchmark,
                "publication_availability": "settlement_boundary_only",
                "source_signature_verified": False,
                "publication_timestamp_verified": False,
                "production_qualified": False}
    finally:
        os.close(dir_fd)


def verify_all(root):
    root = Path(root)
    fixtures = (root / "binance-funding-2026-12-01",
                root / "binance-funding-negative-2026-11-21")
    reports = [verify_fixture(path) for path in fixtures]
    require({report["settlement_date_utc"] for report in reports}
            == {"2026-12-01", "2026-11-21"}, "funding fixture set is incomplete")
    return {"schema_version": 1, "kind": "funding_provenance_review_set",
            "fixtures": reports, "positive_and_negative_rates_verified": True,
            "source_signature_verified": False,
            "publication_timestamp_verified": False,
            "production_qualified": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("crates/apexes-backtest/tests/fixtures"))
    args = parser.parse_args()
    try:
        result = verify_all(args.root)
    except (ValueError, TypeError, KeyError, OSError, ArithmeticError, RecursionError):
        print("Funding provenance verification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
