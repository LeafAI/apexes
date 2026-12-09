#!/usr/bin/env python3
"""Independently verify contemporaneous funding-rate provenance across Binance and OKX.

Checks exact retained public REST response bytes against selection commitments,
verifies causal pre-boundary observation timestamps (event_time < boundary),
cross-checks aligned settlement boundaries, and validates stream observation
payload commitments. Does not claim exchange signatures or production readiness.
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

MAX_FILE = 1024 * 1024
HEX = re.compile(r"[0-9a-f]{64}\Z")
ROOT = Path(__file__).resolve().parents[1]
DEFAULT_FIXTURE = (
    ROOT
    / "crates"
    / "apexes-backtest"
    / "tests"
    / "fixtures"
    / "contemporaneous-funding-2026-12-09"
)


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
    return json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=unique_pairs,
        parse_float=reject_number,
        parse_constant=reject_number,
    )


def parse_decimal(value, label):
    require(type(value) is str and value.strip() == value and bool(value), f"invalid {label}")
    try:
        parsed = Decimal(value)
    except InvalidOperation:
        raise ValueError(f"invalid {label}") from None
    require(parsed.is_finite(), f"non-finite {label}")
    return parsed


def utc(value):
    require(type(value) is str, "timestamp must be a string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise ValueError("invalid RFC3339 timestamp") from None
    require(
        parsed.tzinfo is not None and parsed.utcoffset().total_seconds() == 0,
        "timestamp must be UTC",
    )
    return parsed


def read_regular(directory_fd, name):
    require(
        type(name) is str
        and name not in ("", ".", "..")
        and "/" not in name
        and "\\" not in name,
        "invalid fixture file name",
    )
    fd = os.open(
        name,
        os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
        dir_fd=directory_fd,
    )
    try:
        before = os.fstat(fd)
        require(
            stat.S_ISREG(before.st_mode)
            and before.st_nlink == 1
            and before.st_size <= MAX_FILE,
            "fixture must be a bounded singly-linked regular file",
        )
        chunks = bytearray()
        while len(chunks) <= MAX_FILE:
            block = os.read(fd, min(65536, MAX_FILE + 1 - len(chunks)))
            if not block:
                break
            chunks.extend(block)
        after = os.fstat(fd)
        named = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        identity = lambda info: (
            info.st_dev,
            info.st_ino,
            info.st_mode,
            info.st_nlink,
            info.st_size,
            info.st_mtime_ns,
            info.st_ctime_ns,
        )
        require(
            identity(before) == identity(after) == identity(named),
            "fixture identity changed while reading",
        )
        require(len(chunks) <= MAX_FILE, "oversized fixture")
        return bytes(chunks)
    finally:
        os.close(fd)


def verify_binance_premium_index(entry, raw):
    parsed_url = urlsplit(entry["url"])
    require(
        parsed_url.scheme == "https"
        and parsed_url.netloc == "fapi.binance.com"
        and parsed_url.path == "/fapi/v1/premiumIndex",
        "unexpected Binance premiumIndex URL",
    )
    params = parse_qs(parsed_url.query, strict_parsing=True)
    require(params == {"symbol": ["BTCUSDT"]}, "unexpected Binance query parameters")
    payload = parse_json(raw)
    require(type(payload) is dict, "Binance premiumIndex payload must be an object")
    require(payload.get("symbol") == "BTCUSDT", "unexpected Binance symbol")
    mark_price = parse_decimal(payload.get("markPrice"), "markPrice")
    require(mark_price > 0, "markPrice must be positive")
    last_rate = parse_decimal(payload.get("lastFundingRate"), "lastFundingRate")
    event_ms = payload.get("time")
    next_ms = payload.get("nextFundingTime")
    require(type(event_ms) is int and type(next_ms) is int, "Binance timestamps must be integers")
    require(0 < event_ms < next_ms, "Binance observation time must precede nextFundingTime")
    return {
        "source_id": entry["source_id"],
        "symbol": "BTCUSDT",
        "observation_time_ms": event_ms,
        "next_funding_time_ms": next_ms,
        "mark_price": str(mark_price),
        "funding_rate": str(last_rate),
        "sha256": entry["sha256"],
    }


def verify_okx_funding_rate(entry, raw):
    parsed_url = urlsplit(entry["url"])
    require(
        parsed_url.scheme == "https"
        and parsed_url.netloc == "www.okx.com"
        and parsed_url.path == "/api/v5/public/funding-rate",
        "unexpected OKX funding-rate URL",
    )
    params = parse_qs(parsed_url.query, strict_parsing=True)
    require(params == {"instId": ["BTC-USDT-SWAP"]}, "unexpected OKX query parameters")
    payload = parse_json(raw)
    require(type(payload) is dict and payload.get("code") == "0", "OKX response code must be '0'")
    data = payload.get("data")
    require(type(data) is list and len(data) == 1 and type(data[0]) is dict, "unexpected OKX data list")
    row = data[0]
    require(row.get("instId") == "BTC-USDT-SWAP" and row.get("instType") == "SWAP", "unexpected OKX instrument")
    require(row.get("settState") == "settled", "expected settled OKX prior period")
    rate = parse_decimal(row.get("fundingRate"), "fundingRate")
    sett_rate = parse_decimal(row.get("settFundingRate"), "settFundingRate")
    ts_ms = int(row.get("ts"))
    funding_ms = int(row.get("fundingTime"))
    next_ms = int(row.get("nextFundingTime"))
    prev_ms = int(row.get("prevFundingTime"))
    require(prev_ms < ts_ms < funding_ms < next_ms, "OKX observation ts must fall strictly within settlement period")
    return {
        "source_id": entry["source_id"],
        "inst_id": "BTC-USDT-SWAP",
        "observation_time_ms": ts_ms,
        "next_funding_time_ms": funding_ms,
        "funding_rate": str(rate),
        "settled_rate": str(sett_rate),
        "sha256": entry["sha256"],
    }


def verify_stream_observation(observation):
    """Independently validate one FundingRateObservationEvidence-compatible dict."""
    require(type(observation) is dict, "stream observation must be an object")
    payload = observation.get("source_payload")
    require(type(payload) is str and len(payload.encode("utf-8")) <= 4096, "invalid source_payload")
    expected_sha = observation.get("source_payload_sha256")
    require(type(expected_sha) is str and HEX.fullmatch(expected_sha), "invalid source_payload_sha256")
    actual_sha = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    require(actual_sha == expected_sha, "source_payload_sha256 mismatch")

    parsed = parse_json(payload.encode("utf-8"))
    require(type(parsed) is dict and type(parsed.get("data")) is dict, "invalid stream envelope")
    data = parsed["data"]
    require(data.get("e") == "markPriceUpdate", "unexpected stream event type")
    event_ms = data.get("E")
    next_ms = data.get("T")
    require(type(event_ms) is int and type(next_ms) is int, "stream timestamps must be integers")
    require(0 < event_ms < next_ms, "stream event time must precede nextFundingTime")
    mark_price = parse_decimal(data.get("p"), "stream mark price")
    rate = parse_decimal(data.get("r"), "stream funding rate")
    require(mark_price > 0, "stream mark price must be positive")
    require(parse_decimal(str(observation.get("rate")), "observation rate") == rate, "rate mismatch")
    require(
        parse_decimal(str(observation.get("mark_price")), "observation mark_price") == mark_price,
        "mark_price mismatch",
    )
    event_dt = utc(observation.get("event_time"))
    received_dt = utc(observation.get("received_at"))
    next_dt = utc(observation.get("next_funding_time"))
    require(int(event_dt.timestamp() * 1000) == event_ms, "event_time mismatch")
    require(int(next_dt.timestamp() * 1000) == next_ms, "next_funding_time mismatch")
    require(received_dt >= event_dt, "received_at precedes event_time")
    return {"verified": True, "source_payload_sha256": actual_sha, "event_time_ms": event_ms}


def verify_fixture(fixture_dir):
    fixture_dir = Path(fixture_dir)
    dir_fd = os.open(fixture_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        selection_raw = read_regular(dir_fd, "selection.json")
        selection = parse_json(selection_raw)
        require(
            type(selection) is dict
            and selection.get("schema_version") == 1
            and selection.get("kind") == "contemporaneous_funding_provenance_selection",
            "invalid selection schema",
        )
        sources = selection.get("sources")
        require(type(sources) is list and len(sources) == 2, "expected two contemporaneous sources")
        expected_files = {"selection.json"} | {entry["file"] for entry in sources}
        actual_files = set(os.listdir(dir_fd))
        require(actual_files == expected_files, "unexpected or missing fixture files")

        results = {}
        for entry in sources:
            started = utc(entry.get("started_at"))
            finished = utc(entry.get("finished_at"))
            require(started <= finished, "retrieval window inverted")
            require(HEX.fullmatch(entry.get("sha256", "")), "invalid entry sha256")
            raw = read_regular(dir_fd, entry["file"])
            require(len(raw) == entry.get("byte_count"), "byte_count mismatch")
            require(hashlib.sha256(raw).hexdigest() == entry["sha256"], "sha256 mismatch")
            if entry["source_id"] == "binance-usdm-premium-index":
                results["binance"] = verify_binance_premium_index(entry, raw)
            elif entry["source_id"] == "okx-swap-funding-rate":
                results["okx"] = verify_okx_funding_rate(entry, raw)
            else:
                raise ValueError("unknown contemporaneous source_id")

        require(
            results["binance"]["next_funding_time_ms"] == results["okx"]["next_funding_time_ms"],
            "cross-venue settlement boundary mismatch",
        )
        return {
            "schema_version": 1,
            "kind": "contemporaneous_funding_provenance_review",
            "fixture": fixture_dir.name,
            "selection_sha256": hashlib.sha256(selection_raw).hexdigest(),
            "aligned_settlement_boundary_ms": results["binance"]["next_funding_time_ms"],
            "sources": results,
            "source_signature_verified": False,
            "historical_publication_timestamp_verified": False,
            "production_qualified": False,
        }
    finally:
        os.close(dir_fd)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", type=Path, default=DEFAULT_FIXTURE)
    args = parser.parse_args(argv)
    try:
        result = verify_fixture(args.fixture)
    except (ValueError, OSError, UnicodeError) as error:
        print(f"Contemporaneous funding provenance refused: {error}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
