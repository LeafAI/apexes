#!/usr/bin/env python3
"""Independently recompute schema-v1 normalized collector payload and manifest hashes.

Only the qualified Binance raw depth wire contract is supported. This is not
a general serde implementation or verification of original exchange frames.
"""
import argparse
from datetime import date, timedelta
import hashlib
import json
from pathlib import Path
import re
import sys

import acquire_depth_evidence as acquisition
import review_depth_availability as availability
import review_depth_book as book
import review_depth_journal as journal

require = journal.require
MAX_COEFFICIENT = 2**96 - 1
MAX_PARTITIONS = 100_000
MAX_PAYLOAD_BYTES = acquisition.MAX_ARTIFACT_BYTES
DECIMAL = re.compile(r"(?:0|[1-9][0-9]{0,28})(?:\.[0-9]{1,28})?")
SYMBOL = re.compile(r"[A-Z0-9]{1,128}")


def decimal_text(value):
    """Preserve Decimal's serialized scale, never float-round or normalize."""
    require(type(value) is str and len(value) <= 58
            and DECIMAL.fullmatch(value) is not None, "noncanonical depth decimal")
    require(int(value.replace(".", "")) <= MAX_COEFFICIENT,
            "depth decimal coefficient exceeds u96")
    return value


def canonical_timestamp(value):
    journal.timestamp(value)
    # chrono's UTC AutoSi serialization uses seconds or exactly 3/6/9
    # fractional digits, choosing the shortest such exact representation.
    fraction = value[20:-1] if "." in value else ""
    require(not fraction or (len(fraction) in (3, 6, 9)
                             and fraction[-3:] != "000"),
            "noncanonical depth timestamp")
    return value


def canonical_levels(rows):
    require(type(rows) is list and len(rows) <= book.MAX_EVENT_LEVELS,
            "depth wire level budget exceeded")
    result = []
    for row in rows:
        journal.fields(row, {"price", "quantity"})
        result.append({"price": decimal_text(row["price"]),
                       "quantity": decimal_text(row["quantity"])})
    return result


def canonical_event(event, symbol):
    """Encode only the fixed Rust struct order of an admitted depth event."""
    require(type(symbol) is str and SYMBOL.fullmatch(symbol) is not None,
            "invalid normalized depth symbol")
    value, _, _ = journal.depth(event, symbol)
    # Optional source_range is skipped when absent, not emitted as null.
    ordered = {"symbol": symbol, "venue": "Binance",
               "bids": canonical_levels(value["bids"]),
               "asks": canonical_levels(value["asks"]),
               "sequence": value["sequence"]}
    if "source_range" in value:
        source = value["source_range"]
        require(source is not None, "null source_range is noncanonical")
        ordered["source_range"] = {key: source[key] for key in
                                   ("first", "last", "previous_final")}
    ordered["is_snapshot"] = value["is_snapshot"]
    ordered["timestamp"] = canonical_timestamp(value["timestamp"])
    return json.dumps({"Depth": ordered}, separators=(",", ":"),
                      ensure_ascii=True).encode("ascii")


def iso_day(value):
    require(type(value) is str and len(value) == 10, "invalid partition date")
    day = date.fromisoformat(value)
    require(day.isoformat() == value, "noncanonical partition date")
    return day


class FramedDigest:
    def __init__(self):
        self.count = 0
        self.digest = hashlib.sha256()

    def add(self, encoded):
        self.count += 1
        self.digest.update(len(encoded).to_bytes(8, "big"))
        self.digest.update(encoded)

    def hex(self):
        return self.digest.hexdigest()


def manifest_definition(dataset, selection, first, last):
    manifest = dataset["manifest"]
    journal.fields(manifest, {"schema_version", "definition", "partitions", "replay_sha256"})
    require(type(manifest["schema_version"]) is int and manifest["schema_version"] == 1,
            "unsupported raw depth manifest schema")
    definition = manifest["definition"]
    journal.fields(definition, {"dataset_id", "version", "source_id", "start_day",
                                "end_day_exclusive", "streams"})
    stream = {"venue": "Binance", "symbol": selection["symbol"], "kind": "depth"}
    start = iso_day(definition["start_day"])
    end = iso_day(definition["end_day_exclusive"])
    require(journal.strict_equal(definition, {
        "dataset_id": "binance-raw-" + selection["run_id"],
        "version": "v1", "source_id": selection["source_id"],
        "start_day": first.isoformat(),
        "end_day_exclusive": (last+timedelta(days=1)).isoformat(),
        "streams": [stream],
    }), "collector manifest definition mismatch")
    count = (end-start).days
    require(1 <= count <= MAX_PARTITIONS, "collector partition budget exceeded")
    partitions = manifest["partitions"]
    require(type(partitions) is list and len(partitions) == count,
            "collector partition count mismatch")
    return manifest, stream, start, count


def recompute(bundle, raw, selection):
    _, batches = journal.parse_journal(raw, selection)
    events = bundle["events"]
    require(type(events) is list and 0 < len(events) <= book.MAX_EVENTS
            and sum(count for count, _, _ in batches) == len(events)
            == selection["event_count"], "collector event count mismatch")
    first = iso_day(events[0]["Depth"]["timestamp"][:10])
    last = iso_day(events[-1]["Depth"]["timestamp"][:10])
    dataset = bundle["dataset"]
    manifest, stream, start, day_count = manifest_definition(dataset, selection, first, last)
    replay = FramedDigest()
    by_day = {}
    offset = payload_bytes = 0
    smallest = largest = None
    for count, _, expected in batches:
        digest = hashlib.sha256()
        digest.update(b"[")
        batch_bytes = 2
        for index in range(offset, offset+count):
            event = events[index]
            encoded = canonical_event(event, selection["symbol"])
            if index != offset:
                digest.update(b",")
                batch_bytes += 1
            digest.update(encoded)
            batch_bytes += len(encoded)
            require(payload_bytes + batch_bytes <= MAX_PAYLOAD_BYTES,
                    "canonical collector payload byte budget exceeded")
            replay.add(encoded)
            day = iso_day(event["Depth"]["timestamp"][:10])
            require(0 <= (day-start).days < day_count, "event outside manifest day range")
            if day not in by_day:
                by_day[day] = FramedDigest()
            by_day[day].add(encoded)
        digest.update(b"]")
        require(digest.hexdigest() == expected, "collector batch payload digest mismatch")
        payload_bytes += batch_bytes
        smallest = batch_bytes if smallest is None else min(smallest, batch_bytes)
        largest = batch_bytes if largest is None else max(largest, batch_bytes)
        offset += count
    require(replay.count == len(events) and replay.hex() == manifest["replay_sha256"],
            "collector ordered replay digest mismatch")
    empty = 0
    total = 0
    for index, partition in enumerate(manifest["partitions"]):
        day = start + timedelta(days=index)
        digest = by_day.get(day)
        if digest is None:
            digest = FramedDigest()
            empty += 1
        require(journal.strict_equal(partition, {"stream": stream, "day": day.isoformat(),
                "event_count": digest.count, "sha256": digest.hex()}),
                "collector partition evidence mismatch")
        total += digest.count
    require(total == replay.count and type(dataset["empty_partitions"]) is int
            and empty == dataset["empty_partitions"], "collector empty partition count mismatch")
    return {"wire_contract": "binance_raw_depth_serde_v1",
            "recomputed_batches": len(batches), "recomputed_events": replay.count,
            "canonical_batch_bytes": payload_bytes, "min_batch_bytes": smallest,
            "max_batch_bytes": largest, "replay_sha256": replay.hex(),
            "recomputed_partitions": day_count, "empty_partitions": empty}


def inspect(bundle, raw, selection, instrument):
    # Reuse the stricter existing grid, book, native range, and journal checks.
    result = availability.inspect(bundle, raw, selection, instrument)
    return {**result, "payload_integrity": recompute(bundle, raw, selection)}


def verify(root, selected):
    result = journal.verify(root, selected, instrument_bundle_inspector=inspect)
    return {**result, "kind": "paired_depth_payload_integrity_review",
            "batch_payload_hashes_recomputed": True,
            "ordered_replay_hashes_recomputed": True,
            "partition_hashes_recomputed": True,
            "selected_instrument_grid_alignment_verified": True,
            "recorded_pair_support": availability.pair_support(result["markets"]),
            "original_exchange_frames_verified": False,
            "continuous_market_coverage_verified": False,
            "historical_exchange_grid_attested": False,
            "execution_replay_equivalence_verified": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = verify(args.root, args.sha256)
    except (acquisition.AcquisitionError, OSError, ValueError, TypeError, KeyError,
            AttributeError, ArithmeticError, RecursionError):
        print("Paired depth payload integrity review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
