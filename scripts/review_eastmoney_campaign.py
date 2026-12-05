#!/usr/bin/env python3
"""Review independently selected Eastmoney sustained baseline windows offline.

The selected windows are not a continuous market feed or authenticated source.
"""
import argparse
from collections import Counter
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys

import eastmoney_observation_receipt as evidence
import probe_eastmoney_quotes as probe
import qualify_eastmoney_sustained as sustained
from production_release_gate import identity, open_directory, read_regular, unique_pairs

MAX_WINDOWS = 16
MAX_MANIFEST = 16 * 1024
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,119}\.json")
BOUNDARIES = ("advanced", "duplicate", "conflicting", "regressed")
COUNTS = ("attempts", "successful_responses", "advancing_observations",
          "duplicates", "transient_failures", "recovered_failure_sequences",
          "advances_after_failure")
require = sustained.require


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def decode(raw):
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs,
                      parse_constant=probe.invalid_constant)


def parse_manifest(raw, selected):
    require(type(raw) is bytes and 0 < len(raw) <= MAX_MANIFEST, "manifest size outside bounds")
    require(evidence.digest(selected) and sha(raw) == selected, "manifest digest mismatch")
    value = decode(raw)
    require(type(value) is dict and set(value) == {"schema_version", "windows"},
            "unexpected campaign manifest fields")
    require(type(value["schema_version"]) is int and value["schema_version"] == 1,
            "unsupported campaign manifest version")
    windows = value["windows"]
    require(type(windows) is list and 2 <= len(windows) <= MAX_WINDOWS,
            "campaign window count outside bounds")
    names, digests = set(), set()
    for entry in windows:
        require(type(entry) is dict and set(entry) == {"file", "sha256"},
                "unexpected window fields")
        name, digest = entry["file"], entry["sha256"]
        require(type(name) is str and NAME.fullmatch(name), "invalid window filename")
        require(evidence.digest(digest), "invalid window digest")
        require(name not in names and digest not in digests, "duplicate selected window")
        names.add(name)
        digests.add(digest)
    return windows


class SelectedLeaf:
    """Pin a regular leaf relative to the selected evidence directory."""

    def __init__(self, root, name, fd, limit, selected):
        self.root, self.name, self.fd = root, name, fd
        self.limit, self.selected = limit, selected
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
                "expected singly linked regular file")
        require(0 < info.st_size <= limit, "file size outside bounds")
        self.before = identity(info)
        self.recheck()

    def recheck(self):
        require(self.before == identity(os.fstat(self.fd)) ==
                identity(os.stat(self.name, dir_fd=self.root, follow_symlinks=False)),
                "selected campaign leaf changed")

    def read(self, consume):
        self.recheck()
        os.lseek(self.fd, 0, os.SEEK_SET)
        read_regular(self.fd, self.limit, consume)
        self.recheck()

    def bytes(self):
        raw = bytearray()
        self.read(raw.extend)
        require(sha(raw) == self.selected, "selected digest mismatch")
        return bytes(raw)

    def verify(self):
        digest = hashlib.sha256()
        self.read(digest.update)
        require(digest.hexdigest() == self.selected, "selected digest changed")


def pin(stack, root, name, limit, selected):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=root)
    stack.callback(os.close, fd)
    return SelectedLeaf(root, name, fd, limit, selected)


def parse_window(raw):
    receipt = decode(raw)
    summaries = sustained.validate(receipt)
    require(sustained.canonical(receipt) == raw, "noncanonical sustained receipt")
    records = receipt["records"]
    edges = {}
    for index, scope in enumerate(probe.SCOPES):
        items = records[index*sustained.ATTEMPTS:(index+1)*sustained.ATTEMPTS]
        successful = []
        for item in items:
            if item["outcome"] == "success":
                data = probe.parse(evidence.decode_body(item), scope,
                                   item["received_unix_seconds"], candidate_fields=False)
                successful.append((item["received_unix_seconds"], data))
        # The existing validator enforces minimum successes for every scope.
        edges[scope] = (successful[0], successful[-1])
    return summaries, edges, records[0]["received_unix_seconds"], records[-1]["received_unix_seconds"]


def boundary(previous, current):
    previous_received, previous_data = previous
    received, data = current
    stamp_delta = data["f86"] - previous_data["f86"]
    require(received > previous_received, "overlapping selected scope observations")
    if stamp_delta > 0:
        kind = "advanced"
    elif stamp_delta < 0:
        kind = "regressed"
    else:
        kind = "duplicate" if data == previous_data else "conflicting"
    return {
        "kind": kind,
        "recorded_success_receipt_gap_seconds": received - previous_received,
        "source_timestamp_delta_seconds": stamp_delta,
    }


class Campaign:
    def __init__(self):
        self.windows = []
        self.summaries = {scope: Counter() for scope in probe.SCOPES}
        self.boundaries = {scope: Counter() for scope in probe.SCOPES}
        self.previous = {}
        self.last_received = None

    def add(self, selected, raw):
        summaries, edges, first, last = parse_window(raw)
        gap = None
        if self.last_received is not None:
            require(first > self.last_received, "selected windows overlap or are out of order")
            gap = first - self.last_received
        observations = {}
        for summary in summaries:
            scope = summary["scope"]
            start, end = edges[scope]
            self.summaries[scope].update({key: summary[key] for key in COUNTS})
            change = None
            if scope in self.previous:
                change = boundary(self.previous[scope], start)
                self.boundaries[scope][change["kind"]] += 1
            self.previous[scope] = end
            observations[scope] = {
                "within_window": summary,
                "first_success_received_unix_seconds": start[0],
                "last_success_received_unix_seconds": end[0],
                "first_source_timestamp": start[1]["f86"],
                "boundary_from_previous_window": change,
            }
        self.windows.append({
            "receipt_sha256": selected,
            "first_attempt_received_unix_seconds": first,
            "last_attempt_received_unix_seconds": last,
            "recorded_gap_from_previous_window_seconds": gap,
            "scopes": observations,
        })
        self.last_received = last

    def report(self, selected):
        require(2 <= len(self.windows) <= MAX_WINDOWS, "invalid campaign size")
        totals = {}
        for scope in probe.SCOPES:
            counts = self.summaries[scope]
            boundaries = self.boundaries[scope]
            require(counts["attempts"] == len(self.windows) * sustained.ATTEMPTS,
                    "attempt accounting mismatch")
            require(counts["attempts"] == counts["successful_responses"] + counts["transient_failures"],
                    "outcome accounting mismatch")
            require(counts["successful_responses"] ==
                    len(self.windows) + counts["advancing_observations"] + counts["duplicates"],
                    "success accounting mismatch")
            require(sum(boundaries.values()) == len(self.windows)-1, "boundary accounting mismatch")
            totals[scope] = {
                "within_window_totals": {key: counts[key] for key in COUNTS},
                "between_window_boundary_counts": {key: boundaries[key] for key in BOUNDARIES},
            }
        return {
            "schema_version": 1, "kind": "offline_eastmoney_baseline_campaign_review",
            "manifest_sha256": selected,
            "window_count": len(self.windows),
            "windows": self.windows, "scopes": totals,
            "selected_bytes_verified": True,
            "recorded_window_contracts_verified": True,
            "recorded_window_order_verified": True,
            "continuous_coverage_verified": False,
            "live_source_authenticated": False,
            "market_event_qualified": False, "reconnect_qualified": False,
            "deployment_authorized": False,
        }


def review(manifest, selected, *, campaign_factory=None):
    require(evidence.digest(selected), "invalid manifest digest")
    manifest = Path(manifest).absolute()
    with ExitStack() as stack:
        root = open_directory(manifest.parent)
        stack.callback(os.close, root)
        root_before = identity(os.fstat(root))
        def recheck_root():
            require(root_before == identity(os.fstat(root)) == identity(manifest.parent.lstat()),
                    "selected campaign directory changed")
        recheck_root()
        selection = pin(stack, root, manifest.name, MAX_MANIFEST, selected)
        entries = parse_manifest(selection.bytes(), selected)
        require(all(entry["file"] != manifest.name for entry in entries),
                "manifest cannot select itself")
        # Open every receipt before any receipt's semantic validation.
        leaves = [pin(stack, root, entry["file"], evidence.MAX_RECEIPT, entry["sha256"])
                  for entry in entries]
        identifiers = [leaf.before[:2] for leaf in [selection, *leaves]]
        require(len(set(identifiers)) == len(identifiers), "duplicate selected file identity")
        recheck_root()
        campaign = (campaign_factory or Campaign)()
        for leaf in leaves:
            campaign.add(leaf.selected, leaf.bytes())
        result = campaign.report(selected)
        for leaf in [selection, *leaves]:
            leaf.verify()
        for leaf in [selection, *leaves]:
            leaf.recheck()
        recheck_root()
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args()
    try:
        result = review(args.manifest, args.sha256)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, OverflowError):
        print("Eastmoney campaign review refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
