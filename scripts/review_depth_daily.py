#!/usr/bin/env python3
"""Reconcile UTC daily retained depth partitions and observation support.

Empty partitions are not evidence of an empty exchange or missing frames.
"""
import argparse
from collections import Counter
from datetime import timedelta
import json
from pathlib import Path
import sys

import acquire_depth_evidence as acquisition
import review_depth_availability as availability
import review_depth_inventory as inventory
import review_depth_journal as journal
import review_depth_payload as payload

require = journal.require
DAY_NS = 86400 * 10**9
KINDS = ("snapshot", "increment", "invalidation")
MAX_EXAMPLES = 32


def day_start(day):
    return journal.timestamp(day.isoformat() + "T00:00:00Z")


class Daily:
    """One UTC partition, using half-open index and time boundaries."""

    def __init__(self, day, expected):
        self.day = day
        self.start = day_start(day)
        self.expected = expected
        self.counts = Counter()
        self.first = self.last = None
        self.first_index = self.end_index = None
        self.bridged_ns = 0
        self.segment_pieces = 0
        self.segment_starts = self.segment_ends = 0

    def add(self, index, stamp, kind):
        require(self.start <= stamp < self.start + DAY_NS, "event outside UTC day")
        require(kind in KINDS, "invalid daily event kind")
        if self.first is None:
            self.first, self.first_index = stamp, index
        else:
            require(stamp >= self.last and index == self.end_index,
                    "daily event ordering mismatch")
        self.last, self.end_index = stamp, index + 1
        self.counts[kind] += 1

    def add_piece(self, start, end):
        require(self.start <= start < end <= self.start + DAY_NS,
                "invalid daily support piece")
        self.bridged_ns += end - start
        self.segment_pieces += 1
        require(self.bridged_ns <= DAY_NS, "daily support exceeds UTC day")

    def report(self):
        total = sum(self.counts.values())
        require(total == self.expected, "daily partition event count mismatch")
        require((self.first is None) == (total == 0), "daily boundary mismatch")
        if total:
            require(self.end_index - self.first_index == total,
                    "daily index conservation mismatch")
        return {
            "day": self.day.isoformat(),
            "events": total,
            "by_kind": {kind: self.counts[kind] for kind in KINDS},
            "first_event_ns": self.first,
            "last_event_ns": self.last,
            "first_event_index": self.first_index,
            "end_event_index_exclusive": self.end_index,
            "within_day_observation_span_ns": self.last - self.first if total else 0,
            "bridged_support_ns": self.bridged_ns,
            "bridged_support_pieces": self.segment_pieces,
            "segment_starts": self.segment_starts,
            "segment_ends": self.segment_ends,
            "has_retained_events": bool(total),
        }


def allocate_support(days, start_ns, segments):
    """Split only first-to-last increment intervals; no extrapolation."""
    previous = None
    cross_day = total = pieces = 0
    for segment in segments:
        first, last = segment["first_increment_ns"], segment["last_increment_ns"]
        snapshot = segment["snapshot_ns"]
        require(all(type(t) is int for t in (snapshot, first, last))
                and snapshot <= first <= last
                and (previous is None or previous <= snapshot),
                "invalid daily segment ordering")
        previous = last
        start_index = (snapshot - start_ns) // DAY_NS
        end_index = (last - start_ns) // DAY_NS
        require(0 <= start_index <= end_index < len(days),
                "segment outside UTC partition range")
        days[start_index].segment_starts += 1
        days[end_index].segment_ends += 1
        cross_day += int(start_index != end_index)
        if first == last:
            continue
        # A last increment exactly at midnight contributes zero duration
        # to its day, even though the event itself belongs to that day.
        begin = (first - start_ns) // DAY_NS
        finish = (last - 1 - start_ns) // DAY_NS
        for index in range(begin, finish + 1):
            day = days[index]
            lo, hi = max(first, day.start), min(last, day.start + DAY_NS)
            day.add_piece(lo, hi)
            total += hi - lo
            pieces += 1
    return cross_day, total, pieces


def empty_runs(rows):
    """Report exact counts and bounded chronological empty-run examples."""
    count = longest = length = 0
    examples = []
    first = None

    def finish(last):
        nonlocal count, longest, length, first
        if not length:
            return
        count += 1
        longest = max(longest, length)
        if len(examples) < MAX_EXAMPLES:
            examples.append({"first_day": first, "last_day": last, "days": length})
        first, length = None, 0

    prior = None
    for row in rows:
        if row["events"] == 0:
            if first is None:
                first = row["day"]
            length += 1
        else:
            finish(prior)
        prior = row["day"]
    finish(prior)
    return {"runs": count, "longest_run_days": longest, "examples": examples,
            "omitted_examples": count - len(examples)}


def daily(bundle, selection, support):
    manifest = bundle["dataset"]["manifest"]
    definition = manifest["definition"]
    start = payload.iso_day(definition["start_day"])
    end = payload.iso_day(definition["end_day_exclusive"])
    count = (end - start).days
    require(1 <= count <= payload.MAX_PARTITIONS
            and len(manifest["partitions"]) == count, "daily partition bounds")
    days = []
    for index, partition in enumerate(manifest["partitions"]):
        date = start + timedelta(days=index)
        require(partition["day"] == date.isoformat(), "daily partition order mismatch")
        days.append(Daily(date, journal.integer(partition["event_count"])))
    start_ns = days[0].start
    events = bundle["events"]
    require(type(events) is list and 0 < len(events) <= inventory.book.MAX_EVENTS,
            "daily event budget exceeded")
    prior = None
    for index, event in enumerate(events):
        value, stamp, invalid = journal.depth(event, selection["symbol"])
        require(prior is None or stamp >= prior, "regressed daily event time")
        prior = stamp
        day_index = (stamp - start_ns) // DAY_NS
        require(0 <= day_index < count, "event outside daily partition range")
        kind = "invalidation" if invalid else "snapshot" if value["is_snapshot"] else "increment"
        days[day_index].add(index, stamp, kind)
    segments = support["segments"]
    cross, bridged, pieces = allocate_support(days, start_ns, segments)
    rows = [day.report() for day in days]
    empty = sum(row["events"] == 0 for row in rows)
    nonempty = [row for row in rows if row["events"]]
    require(nonempty and nonempty[0]["first_event_index"] == 0
            and nonempty[-1]["end_event_index_exclusive"] == len(events)
            and all(a["end_event_index_exclusive"] == b["first_event_index"]
                    for a, b in zip(nonempty, nonempty[1:])),
            "daily index coverage mismatch")
    require(sum(row["events"] for row in rows) == len(events) == selection["event_count"]
            and empty == bundle["dataset"]["empty_partitions"],
            "daily partition totals mismatch")
    require(sum(row["segment_starts"] for row in rows) == len(segments)
            == sum(row["segment_ends"] for row in rows)
            and sum(row["bridged_support_ns"] for row in rows) == bridged
            == support["bridged_observation_span_ns"]
            and sum(row["bridged_support_pieces"] for row in rows) == pieces,
            "daily segment coverage mismatch")
    require(nonempty[0]["first_event_ns"] == support["first_recorded_ns"]
            and nonempty[-1]["last_event_ns"] == support["last_recorded_ns"],
            "daily observation boundary mismatch")
    within = sum(row["within_day_observation_span_ns"] for row in rows)
    between = sum(b["first_event_ns"] - a["last_event_ns"]
                  for a, b in zip(nonempty, nonempty[1:]))
    require(within + between == support["recorded_span_ns"],
            "daily time conservation mismatch")
    return {
        "partition_count": count,
        "nonempty_partition_count": len(nonempty),
        "empty_partition_count": empty,
        "empty_partition_runs": empty_runs(rows),
        "events_by_kind": {kind: sum(row["by_kind"][kind] for row in rows)
                           for kind in KINDS},
        "cross_day_segments": cross,
        "bridged_support_ns": bridged,
        "bridged_support_pieces": pieces,
        "within_day_observation_span_ns": within,
        "between_nonempty_day_observation_span_ns": between,
        "days": rows,
        "empty_partitions_are_upstream_empty_days": False,
        "bridged_support_is_continuous_market_coverage": False,
    }


def inspect(bundle, raw, selection, instrument):
    result = inventory.inspect(bundle, raw, selection, instrument)
    return {**result, "daily_partition_coverage": daily(
        bundle, selection, result["observation_support"])}


def verify(root, selected):
    result = journal.verify(root, selected, instrument_bundle_inspector=inspect)
    return {**result, "kind": "paired_depth_daily_partition_review",
            "selected_daily_partition_counts_verified": True,
            "batch_payload_hashes_recomputed": True,
            "ordered_replay_hashes_recomputed": True,
            "partition_hashes_recomputed": True,
            "selected_inventory_conservation_verified": True,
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
        print("Paired depth daily partition review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
