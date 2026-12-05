#!/usr/bin/env python3
"""Independent bounded journal accounting and segmentation of selected paired depth.

Not a recreation of Rust payload serialization, live reconciliation or replay.
"""
import argparse
from datetime import datetime, timezone
import io
import json
from pathlib import Path
import re
import sys

import acquire_depth_evidence as acquisition
import qualify_paired_depth as paired
import verify_depth_selection as review
from depth_evidence_pinning import pinned_directory

MAX_BATCHES = 100_000
MAX_BATCH_EVENTS = 64
MAX_LINE = 4096
U64 = 2**64 - 1
TIMESTAMP = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?Z")
DEPTH_FIELDS = {"symbol", "venue", "bids", "asks", "sequence", "is_snapshot", "timestamp"}
require = review.require


def timestamp(value):
    require(type(value) is str and len(value) <= 30, "invalid recorded UTC timestamp")
    match = TIMESTAMP.fullmatch(value)
    require(match is not None, "invalid recorded UTC timestamp")
    parsed = datetime.fromisoformat(match.group(1)).replace(tzinfo=timezone.utc)
    delta = parsed - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 10**9 + int((match.group(2) or "").ljust(9, "0"))


def integer(value, low=0, high=U64):
    require(type(value) is int and low <= value <= high, "invalid receipt integer")
    return value


def fields(value, expected):
    require(type(value) is dict and set(value) == expected, "unexpected record fields")


def records(raw):
    require(type(raw) is bytes and 0 < len(raw) <= acquisition.MAX_JOURNAL_BYTES
            and raw.endswith(b"\n"), "invalid journal bounds")
    stream = io.BytesIO(raw)
    while line := stream.readline(MAX_LINE+1):
        require(len(line) <= MAX_LINE and line.endswith(b"\n"), "oversized or unterminated record")
        yield acquisition.parse_json(line)


def parse_journal(raw, selection):
    stream = iter(records(raw))
    header = next(stream, None)
    fields(header, {"kind", "schema_version", "run_id", "symbol", "market", "started_at"})
    require(header["kind"] == "header" and type(header["schema_version"]) is int
            and header["schema_version"] == 1, "invalid journal header")
    require(all(header[key] == selection[key] for key in ("run_id", "symbol", "market")),
            "journal selection mismatch")
    timestamp(header["started_at"])
    batches = []
    for item in stream:
        require(type(item) is dict, "invalid journal record")
        if item.get("kind") == "terminal":
            fields(item, {"kind", "stopped", "reason", "committed_batches"})
            require(item["stopped"] is True and item["reason"] is None
                    and integer(item["committed_batches"]) == len(batches)
                    and batches and next(stream, None) is None, "invalid terminal receipt")
            return header, batches
        fields(item, {"kind", "batch_index", "expected_count", "payload_sha256", "invalidations"})
        require(item["kind"] == "intent" and len(batches) < MAX_BATCHES
                and integer(item["batch_index"]) == len(batches)
                and review.valid_digest(item["payload_sha256"]), "invalid batch intent")
        count = integer(item["expected_count"], 1, MAX_BATCH_EVENTS)
        invalidations = integer(item["invalidations"], 0, count)
        commit = next(stream, None)
        fields(commit, {"kind", "batch_index"})
        require(commit["kind"] == "commit" and integer(commit["batch_index"]) == len(batches),
                "missing or mismatched commit")
        batches.append((count, invalidations, item["payload_sha256"]))
    raise ValueError("missing terminal receipt")


def journal(raw, selection):
    """Preserve the accounting-only interface for existing reviewers."""
    header, batches = parse_journal(raw, selection)
    return header, [(count, invalidations) for count, invalidations, _ in batches]


def depth(event, symbol):
    fields(event, {"Depth"})
    value = event["Depth"]
    require(type(value) is dict and set(value) in (DEPTH_FIELDS, DEPTH_FIELDS | {"source_range"}),
            "unexpected depth fields")
    require(value["symbol"] == symbol and value["venue"] == "Binance"
            and type(value["is_snapshot"]) is bool and type(value["bids"]) is list
            and type(value["asks"]) is list, "unexpected depth event identity")
    stamp = timestamp(value["timestamp"])
    seq = value["sequence"]
    if seq is not None:
        integer(seq)
    source = value.get("source_range")
    if source is not None:
        fields(source, {"first", "last", "previous_final"})
        first, last = integer(source["first"]), integer(source["last"])
        prev = source["previous_final"]
        require(not value["is_snapshot"] and seq == last and first <= last
                and (prev is None or integer(prev) < last), "invalid native range")
    invalidation = value["is_snapshot"] and seq is None and not value["bids"] and not value["asks"]
    require(invalidation or seq is not None, "missing depth sequence")
    return value, stamp, invalidation


class Segments:
    def __init__(self, market):
        self.market = market
        self.segments = []
        self.gaps = []
        self.active = self.gap = None
        self.previous = None

    def close(self):
        if self.active is not None:
            require(self.active["increments"] > 0, "unbridged snapshot")
            self.segments.append(self.active)
            self.active = None

    def add(self, index, d, stamp, invalidation):
        require(self.previous is None or stamp >= self.previous, "regressed observation time")
        self.previous = stamp
        at = d["timestamp"]
        if invalidation:
            self.close()
            if self.gap is None:
                self.gap = {"first_invalidation_index": index, "first_invalidation_at": at,
                            "previous_valid_at": self.segments[-1]["last_observed_at"] if self.segments else None,
                            "next_snapshot_at": None}
            self.gap.update(end_index_exclusive=index+1, last_invalidation_at=at)
        elif d["is_snapshot"]:
            require(self.active is None, "snapshot without invalidation")
            if self.gap is not None:
                self.gap["next_snapshot_at"] = at
                self.gaps.append(self.gap)
                self.gap = None
            self.active = {"start_index": index, "end_index_exclusive": index+1,
                           "first_observed_at": at, "last_observed_at": at,
                           "snapshot_sequence": d["sequence"], "final_sequence": d["sequence"],
                           "increments": 0}
        else:
            self.increment(index, d, at)

    def increment(self, index, d, at):
        require(self.active is not None and d.get("source_range") is not None,
                "increment without snapshot or range")
        source = d["source_range"]
        prior = self.active["final_sequence"]
        if self.market == "spot":
            linked = source["previous_final"] is None and prior < U64 and source["first"] <= prior+1 <= source["last"]
        elif self.active["increments"] == 0:
            linked = (source["first"] <= prior and source["previous_final"] is not None
                      and source["previous_final"] <= prior)
        else:
            linked = source["previous_final"] == prior
        require(linked and source["last"] > prior, "invalid advancing native link")
        self.active.update(final_sequence=d["sequence"], end_index_exclusive=index+1,
                           last_observed_at=at, increments=self.active["increments"]+1)

    def finish(self):
        self.close()
        if self.gap is not None:
            self.gaps.append(self.gap)
            self.gap = None
        require(self.segments, "no synchronized observed segment")
        return {"segments": self.segments, "gaps": self.gaps}


def strict_equal(value, expected):
    """Avoid Python equality accepting booleans as counts."""
    if type(value) is not type(expected):
        return False
    if type(expected) is dict:
        return value.keys() == expected.keys() and all(strict_equal(value[k], v) for k, v in expected.items())
    if type(expected) is list:
        return len(value) == len(expected) and all(strict_equal(a, b) for a, b in zip(value, expected))
    return value == expected


def inspect(bundle, raw, selection):
    header, batches = journal(raw, selection)
    events = bundle["events"]
    dataset = bundle["dataset"]
    report = dataset["collector_receipts"]
    require(sum(count for count, _ in batches) == len(events) == selection["event_count"],
            "journal and selected event counts differ")
    scan = Segments(selection["market"])
    offset = invalidations = 0
    for count, expected in batches:
        observed = 0
        for index in range(offset, offset+count):
            d, stamp, invalidation = depth(events[index], selection["symbol"])
            scan.add(index, d, stamp, invalidation)
            observed += invalidation
        require(observed == expected, "batch invalidation count mismatch")
        invalidations += observed
        offset += count
    segmentation = scan.finish()
    for key, expected in (("started_at", header["started_at"]), ("committed_batches", len(batches)),
                          ("invalidations", invalidations), ("segmentation", segmentation)):
        require(strict_equal(report[key], expected), "recorded collector accounting mismatch")
    return {"committed_batches": len(batches), "event_count": offset, "invalidations": invalidations,
            "segment_count": len(segmentation["segments"]), "gap_count": len(segmentation["gaps"]),
            "first_observed_at": events[0]["Depth"]["timestamp"],
            "last_observed_at": events[-1]["Depth"]["timestamp"]}


def verify(root, selected, *, bundle_inspector=None, instrument_bundle_inspector=None):
    require(bundle_inspector is None or instrument_bundle_inspector is None,
            "ambiguous selected bundle inspector")
    require(review.valid_digest(selected), "invalid pair digest")
    with pinned_directory(root) as directory:
        pair = paired.validate_pair(acquisition.parse_json(directory.read(paired.PAIR_NAME, paired.MAX_PAIR_BYTES, selected)))
        prepared = [review.Review(directory.child(entry["market"]), entry["selection_sha256"])
                    for entry in pair["markets"]]
        results = []
        for entry, leaf in zip(pair["markets"], prepared):
            instrument = None

            def validate_instrument(value, market, symbol):
                nonlocal instrument
                instrument = paired.validate_instrument_value(value, market, symbol)

            def inspect_selected(bundle, raw, selection):
                require(instrument is not None, "selected instrument not validated")
                if instrument_bundle_inspector is not None:
                    result = instrument_bundle_inspector(bundle, raw, selection, instrument)
                else:
                    result = (bundle_inspector or inspect)(bundle, raw, selection)
                results.append({"market": entry["market"], "selection_sha256": entry["selection_sha256"],
                                **result})
            actual = review.verify_prepared(leaf, instrument_validator=validate_instrument,
                                            bundle_validator=inspect_selected)
            require(all(actual[key] == entry[key] for key in paired.ENTRY_FIELDS)
                    and actual["symbol"] == pair["symbol"], "pair entry mismatch")
    return {"schema_version": 1, "kind": "paired_depth_journal_accounting_review",
            "pair_sha256": selected, "symbol": pair["symbol"], "markets": results,
            "selected_artifact_bytes_verified": True, "journal_accounting_verified": True,
            "recorded_segmentation_verified": True, "batch_payload_hashes_recomputed": False,
            "replay_executed": False, "upstream_completeness_verified": False,
            "independently_attested": False, "deployment_authorized": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args()
    try:
        result = verify(args.root, args.sha256)
    except (acquisition.AcquisitionError, ValueError, OSError, KeyError, TypeError, AttributeError,
            RecursionError, OverflowError):
        print("Paired depth journal review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
