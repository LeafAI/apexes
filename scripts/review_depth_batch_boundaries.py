#!/usr/bin/env python3
"""Reconcile retained journal batch boundaries with native depth segments.

Batch boundaries are collector persistence boundaries, not exchange frames,
latency measurements or evidence of upstream completeness.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys

import acquire_depth_evidence as acquisition
import review_depth_availability as availability
import review_depth_book as book
import review_depth_journal as journal
import review_depth_payload as payload

require = journal.require
KINDS = ("snapshot", "increment", "invalidation")
POSITIONS = ("within_batch", "across_batch")
RELATIONS = ("overlap", "adjacent", "numeric_gap")


def counts(counter, keys):
    return {key: counter[key] for key in keys}


class BoundaryStats:
    def __init__(self):
        self.transitions = Counter()
        self.gaps = availability.Gaps()
        self.native = Counter()
        self.advance = self.width = self.overlap = self.gap = 0

    def add(self, before, after, stamp, prior_stamp, source, prior):
        transition = availability.transition(before, after)
        self.transitions[transition] += 1
        self.gaps.add(stamp-prior_stamp)
        if after == "increment":
            relation, advance, width, overlap, gap = availability.native_range(source, prior)
            self.native[relation] += 1
            self.advance += advance
            self.width += width
            self.overlap += overlap
            self.gap += gap

    def report(self):
        require(sum(self.transitions.values()) == self.gaps.count,
                "boundary transition count mismatch")
        require(sum(self.native.values()) == sum(self.transitions[k]
                for k in availability.KINDS[:2]), "boundary native count mismatch")
        require(self.width-self.overlap+self.gap == self.advance,
                "boundary native arithmetic mismatch")
        return {
            "transitions": counts(self.transitions, availability.KINDS),
            "observation_intervals": self.gaps.report(),
            "native_relation_counts": counts(self.native, RELATIONS),
            "numeric_sequence_advance": str(self.advance),
            "native_range_width": str(self.width),
            "range_labels_at_or_below_prior": str(self.overlap),
            "numeric_labels_between_prior_and_range": str(self.gap),
        }


class Segment:
    def __init__(self, index, batch, sequence):
        self.start = index
        self.end = index+1
        self.first_batch = self.last_batch = batch
        self.initial = self.final = sequence
        self.increments = self.crossings = 0

    def add(self, index, batch, sequence):
        require(index == self.end and batch in (self.last_batch, self.last_batch+1),
                "noncontiguous retained segment")
        self.crossings += int(batch != self.last_batch)
        self.last_batch = batch
        self.final = sequence
        self.end = index+1
        self.increments += 1

    def report(self):
        require(self.increments > 0 and self.crossings == self.last_batch-self.first_batch,
                "segment batch accounting mismatch")
        return {"start_index": self.start, "end_index_exclusive": self.end,
                "first_batch_index": self.first_batch, "last_batch_index": self.last_batch,
                "batches_touched": self.crossings+1,
                "cross_batch_increments": self.crossings,
                "snapshot_sequence": self.initial, "final_sequence": self.final,
                "increments": self.increments}


class Gap:
    def __init__(self, index, batch):
        self.start = index
        self.end = index
        self.first_batch = self.last_batch = batch

    def add(self, index, batch):
        require(index == self.end and batch in (self.last_batch, self.last_batch+1),
                "noncontiguous retained invalidations")
        self.end += 1
        self.last_batch = batch

    def report(self):
        require(self.end > self.start, "empty invalidation group")
        return {"start_index": self.start, "end_index_exclusive": self.end,
                "first_batch_index": self.first_batch, "last_batch_index": self.last_batch,
                "batches_touched": self.last_batch-self.first_batch+1,
                "invalidations": self.end-self.start}


def reconcile_partitions(stats, support):
    for kind in availability.KINDS:
        expected = support["adjacent_intervals"][kind]
        require(sum(s.transitions[kind] for s in stats.values()) == expected["count"],
                "transition partition differs from observation support")
    require(sum(s.gaps.total for s in stats.values()) == support["recorded_span_ns"],
            "boundary interval duration mismatch")
    native = support["native_range_diagnostics"]
    for relation in RELATIONS:
        require(sum(s.native[relation] for s in stats.values()) == native["relation_counts"][relation],
                "boundary relation partition mismatch")
    for attr, key in (
        ("advance", "sum_numeric_sequence_advance"), ("width", "sum_native_range_width"),
        ("overlap", "sum_range_labels_at_or_below_prior"),
        ("gap", "sum_numeric_labels_between_prior_and_range"),
    ):
        require(sum(getattr(s, attr) for s in stats.values()) == int(native[key]),
                "boundary numeric partition mismatch")


def diagnostics(events, raw, selection, validated):
    _, batches = journal.parse_journal(raw, selection)
    require(type(events) is list and 0 < len(events) <= book.MAX_EVENTS
            and sum(n for n, _, _ in batches) == len(events),
            "invalid boundary event inventory")
    stats = {key: BoundaryStats() for key in POSITIONS}
    event_counts = Counter()
    batch_types = Counter()
    batch_sizes = Counter()
    batch_spans = availability.Gaps()
    segments, gaps = [], []
    active = gap = None
    prior_kind = prior_stamp = prior_seq = None
    chain = journal.Segments(selection["market"])
    offset = 0
    for batch_index, (size, expected_invalidations, _) in enumerate(batches):
        batch_counts = Counter()
        first_stamp = None
        for local in range(size):
            index = offset+local
            d, stamp, invalid = journal.depth(events[index], selection["symbol"])
            chain.add(index, d, stamp, invalid)
            kind = "invalidation" if invalid else "snapshot" if d["is_snapshot"] else "increment"
            event_counts[kind] += 1
            batch_counts[kind] += 1
            if first_stamp is None:
                first_stamp = stamp
            if prior_kind is not None:
                position = "across_batch" if local == 0 else "within_batch"
                stats[position].add(prior_kind, kind, stamp, prior_stamp,
                                    d.get("source_range"), prior_seq)
            if invalid:
                if active is not None:
                    segments.append(active.report())
                    active = None
                if gap is None:
                    gap = Gap(index, batch_index)
                gap.add(index, batch_index)
            elif kind == "snapshot":
                require(active is None, "snapshot without invalidation")
                if gap is not None:
                    gaps.append(gap.report())
                    gap = None
                active = Segment(index, batch_index, d["sequence"])
            else:
                require(active is not None, "increment without retained segment")
                active.add(index, batch_index, d["sequence"])
            prior_kind, prior_stamp, prior_seq = kind, stamp, d["sequence"]
        require(batch_counts["invalidation"] == expected_invalidations,
                "batch invalidation mismatch")
        batch_types["+".join(kind for kind in KINDS if batch_counts[kind])] += 1
        batch_sizes[size] += 1
        batch_spans.add(prior_stamp-first_stamp)
        offset += size
    if active is not None:
        segments.append(active.report())
    if gap is not None:
        gaps.append(gap.report())
    segmentation = chain.finish()
    require(len(segments) == len(segmentation["segments"]) == validated["segment_count"]
            and len(gaps) == len(segmentation["gaps"]) == validated["gap_count"],
            "boundary segmentation mismatch")
    for actual, expected in zip(segments, segmentation["segments"]):
        require(all(actual[k] == expected[k] for k in (
            "start_index", "end_index_exclusive", "snapshot_sequence", "final_sequence", "increments")),
            "boundary segment mismatch")
    for actual, expected in zip(gaps, segmentation["gaps"]):
        require(actual["start_index"] == expected["first_invalidation_index"]
                and actual["end_index_exclusive"] == expected["end_index_exclusive"],
                "boundary invalidation group mismatch")
    require(sum(s["increments"] for s in segments) == event_counts["increment"]
            and sum(g["invalidations"] for g in gaps) == event_counts["invalidation"]
            and event_counts["snapshot"] == len(segments)
            and sum(event_counts.values()) == offset == validated["event_count"],
            "boundary event count mismatch")
    require(sum(batch_types.values()) == sum(batch_sizes.values()) == len(batches)
            == validated["committed_batches"]
            and sum(size*n for size,n in batch_sizes.items()) == offset,
            "batch histogram mismatch")
    require(stats["across_batch"].gaps.count == len(batches)-1
            and stats["within_batch"].gaps.count == offset-len(batches)
            and batch_spans.total == stats["within_batch"].gaps.total
            and sum(s["cross_batch_increments"] for s in segments)
            == sum(stats["across_batch"].native.values()),
            "boundary count or duration mismatch")
    reconcile_partitions(stats, validated["observation_support"])
    return {
        "batch_count": len(batches),
        "event_counts": counts(event_counts, KINDS),
        "batch_size_histogram": {str(k): batch_sizes[k] for k in sorted(batch_sizes)},
        "batch_event_composition_counts": dict(sorted(batch_types.items())),
        "within_batch_observation_spans": batch_spans.report(),
        "by_boundary_position": {key: stats[key].report() for key in POSITIONS},
        "segments": segments, "invalidation_groups": gaps,
        "batch_boundaries_are_exchange_frame_boundaries": False,
        "observation_intervals_measure_persistence_latency": False,
        "numeric_gaps_are_missing_frames": False,
    }


def inspect(bundle, raw, selection, instrument):
    result = payload.inspect(bundle, raw, selection, instrument)
    return {**result, "batch_boundaries": diagnostics(bundle["events"], raw, selection, result)}


def verify(root, selected):
    result = journal.verify(root, selected, instrument_bundle_inspector=inspect)
    return {**result, "kind": "paired_depth_batch_boundary_review",
            "batch_payload_hashes_recomputed": True,
            "ordered_replay_hashes_recomputed": True,
            "partition_hashes_recomputed": True,
            "selected_instrument_grid_alignment_verified": True,
            "retained_batch_boundary_accounting_verified": True,
            "recorded_pair_support": availability.pair_support(result["markets"]),
            "original_exchange_frames_verified": False,
            "continuous_market_coverage_verified": False,
            "historical_exchange_grid_attested": False,
            "execution_replay_equivalence_verified": False,
            "persistence_latency_verified": False,
            "batch_atomicity_independently_attested": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    try:
        result = verify(args.root, args.sha256)
    except (acquisition.AcquisitionError, OSError, ValueError, TypeError, KeyError,
            AttributeError, ArithmeticError, RecursionError):
        print("Paired depth batch boundary review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
