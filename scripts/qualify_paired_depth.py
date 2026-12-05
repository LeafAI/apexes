#!/usr/bin/env python3
"""Qualify two separate public-depth acquisitions and retain their exact selections.

No account access, order submission, or assertion of upstream completeness.
The caller must provide an authorized, isolated capture store and trusted binaries.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys
from types import SimpleNamespace
import uuid

import acquire_depth_evidence as acquisition
import verify_depth_selection as review
from depth_evidence_pinning import pinned_directory

MARKETS = ("spot", "usd_m_perpetual")
PAIR_NAME = "pair.json"
MAX_PAIR_BYTES = 16 * 1024
SYMBOL = re.compile(r"[A-Z0-9]{1,32}")
PAIR_FIELDS = {"schema_version", "kind", "symbol", "duration_seconds", "markets",
               "upstream_completeness_verified", "independently_attested",
               "deployment_authorized"}
ENTRY_FIELDS = {"market", "run_id", "event_count", "selection_sha256"}
INSTRUMENT_FIELDS = {"symbol", "market_type", "venue", "asset_class",
                     "base_currency", "quote_currency", "tick_size",
                     "lot_size", "multiplier"}


class PairError(ValueError):
    """Paired qualification refused."""


def require(condition, reason):
    if not condition:
        raise PairError(reason)


def validate_symbol(symbol):
    require(type(symbol) is str and SYMBOL.fullmatch(symbol), "invalid symbol")


def validate_duration(duration):
    require(type(duration) is int and 1 <= duration <= 3600, "invalid duration")


def validate_instrument(raw, market, symbol):
    return validate_instrument_value(acquisition.parse_json(raw), market, symbol)


def validate_instrument_value(value, market, symbol):
    from decimal import Decimal, InvalidOperation
    require(type(value) is dict and set(value) == INSTRUMENT_FIELDS,
            "unexpected instrument fields")
    require(value["symbol"] == symbol and value["venue"] == "Binance"
            and value["market_type"] == "Crypto"
            and value["asset_class"] == ("Spot" if market == "spot" else "Perpetual"),
            "instrument identity mismatch")
    for key in ("base_currency", "quote_currency"):
        require(type(value[key]) is str and SYMBOL.fullmatch(value[key]),
                "invalid instrument currency")
    require(value["base_currency"] != value["quote_currency"]
            and value["base_currency"] + value["quote_currency"] == symbol,
            "instrument currency pair mismatch")
    for key in ("tick_size", "lot_size", "multiplier"):
        raw_value = value[key]
        require(type(raw_value) is str and len(raw_value) <= 40
                and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", raw_value),
                "instrument decimal must be an explicit positive string")
        try:
            number = Decimal(raw_value)
        except InvalidOperation:
            raise PairError("invalid instrument decimal") from None
        require(number.is_finite() and number > 0, "invalid instrument decimal")
    return value


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def validate_pair(value):
    require(type(value) is dict and set(value) == PAIR_FIELDS, "unexpected pair fields")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1
            and value["kind"] == "paired_public_depth_acquisition", "unknown pair schema")
    validate_symbol(value["symbol"])
    validate_duration(value["duration_seconds"])
    for field in ("upstream_completeness_verified", "independently_attested",
                  "deployment_authorized"):
        require(value[field] is False, "unexpected assurance claim")
    entries = value["markets"]
    require(type(entries) is list and len(entries) == 2, "expected two market entries")
    for market, entry in zip(MARKETS, entries):
        require(type(entry) is dict and set(entry) == ENTRY_FIELDS, "unexpected market fields")
        require(entry["market"] == market, "unexpected market ordering")
        run_id = entry["run_id"]
        require(type(run_id) is str and len(run_id) == 36
                and str(uuid.UUID(run_id)) == run_id, "invalid run ID")
        require(type(entry["event_count"]) is int and entry["event_count"] > 0,
                "invalid event count")
        require(review.valid_digest(entry["selection_sha256"]), "invalid selection digest")
    require(entries[0]["run_id"] != entries[1]["run_id"], "reused run ID")
    require(entries[0]["selection_sha256"] != entries[1]["selection_sha256"],
            "reused selection digest")
    return value


def review_market(prepared, market, symbol, digest):
    result = review.verify_prepared(prepared, instrument_validator=validate_instrument_value)
    require(result["selection_sha256"] == digest, "market selection mismatch")
    require(result["market"] == market and result["symbol"] == symbol,
            "market review identity mismatch")
    require(result["artifact_bytes_verified"] is True
            and result["retained_contract_verified"] is True,
            "market review did not verify evidence")
    return {"market": market, "run_id": result["run_id"],
            "event_count": result["event_count"], "selection_sha256": digest}


def make_pair(symbol, duration, entries):
    return validate_pair({
        "schema_version": 1, "kind": "paired_public_depth_acquisition",
        "symbol": symbol, "duration_seconds": duration, "markets": entries,
        "upstream_completeness_verified": False, "independently_attested": False,
        "deployment_authorized": False,
    })


def review_entries(directory, pair):
    # Prepare both closures first. Keep the parent, both markets, their receipt
    # directories and every selected leaf pinned throughout both validations.
    prepared = [review.Review(directory.child(entry["market"]), entry["selection_sha256"])
                for entry in pair["markets"]]
    for entry, selected in zip(pair["markets"], prepared):
        actual = review_market(selected, entry["market"], pair["symbol"],
                               entry["selection_sha256"])
        require(actual == entry, "market entry mismatch")


def verify_pair(root, expected):
    """Review both complete selections against a separately retained pair digest."""
    require(review.valid_digest(expected), "invalid pair digest")
    with pinned_directory(root) as directory:
        try:
            raw = directory.read(PAIR_NAME, MAX_PAIR_BYTES, expected)
        except ValueError as error:
            raise PairError("pair marker verification failed") from error
        pair = validate_pair(acquisition.parse_json(raw))
        review_entries(directory, pair)
        # The shared context rechecks every pinned identity, not merely the
        # pair marker. No success receipt escapes before that recheck.
    return {
        "schema_version": 1, "kind": "paired_public_depth_review",
        "pair_sha256": expected, "symbol": pair["symbol"],
        "markets": pair["markets"], "retained_contract_verified": True,
        "replay_executed": False, "upstream_completeness_verified": False,
        "independently_attested": False, "deployment_authorized": False,
        "duration_independently_verified": False,
    }


def qualify(args):
    validate_symbol(args.symbol)
    validate_duration(args.duration_seconds)
    acquisition.child_env()  # Fail before allocating output if store is missing.
    collector = args.collector.resolve(strict=True)
    manifest = args.manifest.resolve(strict=True)
    # Read and validate BOTH instruments before the first acquisition.
    raw_instruments = {}
    for market, path in zip(MARKETS, (args.spot_instrument, args.perpetual_instrument)):
        raw = acquisition.read_bytes(path, acquisition.MAX_INSTRUMENT_BYTES)
        validate_instrument(raw, market, args.symbol)
        raw_instruments[market] = raw
    root = args.output.absolute()
    root.mkdir(mode=0o700)
    acquisition.sync_dir(root.parent)
    inputs = root / "inputs"
    inputs.mkdir(mode=0o700)
    for market, raw in raw_instruments.items():
        acquisition.write_bytes(inputs / (market + ".json"), raw)
    acquisition.sync_dir(inputs)
    acquisition.sync_dir(root)
    entries = []
    for market in MARKETS:
        path = inputs / (market + ".json")
        require(acquisition.read_bytes(path, acquisition.MAX_INSTRUMENT_BYTES)
                == raw_instruments[market], "instrument changed")
        marker = acquisition.acquire(SimpleNamespace(
            collector=collector, manifest=manifest, instrument=path,
            output=root / market, symbol=args.symbol, market=market,
            duration_seconds=args.duration_seconds,
        ))
        retained = acquisition.read_bytes(root / market / "instrument.json",
                                          acquisition.MAX_INSTRUMENT_BYTES)
        require(retained == raw_instruments[market], "retained instrument changed")
        digest = sha256(acquisition.read_bytes(marker, review.MAX_SELECTION))
        with pinned_directory(root / market) as directory:
            entries.append(review_market(review.Review(directory, digest), market, args.symbol, digest))
    pair = make_pair(args.symbol, args.duration_seconds, entries)
    # Perform the shared review before publishing, then again after publication
    # against the exact pair marker. Failed publication is still ambiguous.
    with pinned_directory(root) as directory:
        review_entries(directory, pair)
    data = (json.dumps(pair, sort_keys=True, indent=2) + "\n").encode("utf-8")
    # Exclusive final marker, synced only after both children succeeded.
    acquisition.write_bytes(root / PAIR_NAME, data)
    acquisition.sync_dir(root)
    return verify_pair(root, sha256(data))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    capture = sub.add_parser("qualify")
    capture.add_argument("--collector", type=Path, required=True)
    capture.add_argument("--manifest", type=Path, required=True)
    capture.add_argument("--spot-instrument", type=Path, required=True)
    capture.add_argument("--perpetual-instrument", type=Path, required=True)
    capture.add_argument("--output", type=Path, required=True)
    capture.add_argument("--symbol", required=True)
    capture.add_argument("--duration-seconds", type=int, required=True)
    offline = sub.add_parser("verify")
    offline.add_argument("root", type=Path)
    offline.add_argument("--sha256", required=True)
    args = parser.parse_args()
    try:
        result = qualify(args) if args.command == "qualify" else verify_pair(args.root, args.sha256)
    except (acquisition.AcquisitionError, OSError, ValueError, KeyError, TypeError,
            AttributeError, RecursionError, OverflowError):
        print("Paired depth qualification refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
