#!/usr/bin/env python3
"""Offline review of a selected public-depth acquisition; no store or subprocess."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import uuid

from acquire_depth_evidence import (AcquisitionError, MAX_ARTIFACT_BYTES,
                                    MAX_INSTRUMENT_BYTES, MAX_JOURNAL_BYTES,
                                    parse_json, validate_bundle, validate_completion,
                                    validate_replay)
from production_release_gate import identity, open_directory, read_regular

MAX_SELECTION = 16 * 1024
SHA256 = re.compile(r"[0-9a-f]{64}")
SYMBOL = re.compile(r"[A-Z0-9]{1,32}")
FIELDS = {"schema_version", "run_id", "symbol", "market", "event_count", "source_id",
          "upstream_completeness_verified", "independently_attested", "sha256"}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def valid_digest(value):
    return type(value) is str and SHA256.fullmatch(value) is not None


def paths(run_id):
    return {"completion.json": MAX_INSTRUMENT_BYTES,
            f"receipts/{run_id}.jsonl": MAX_JOURNAL_BYTES,
            "qualified.json": MAX_ARTIFACT_BYTES,
            "instrument.json": MAX_INSTRUMENT_BYTES,
            "replay.json": MAX_ARTIFACT_BYTES}


def validate_selection(selection):
    require(type(selection) is dict and set(selection) == FIELDS, "unexpected selection fields")
    require(type(selection["schema_version"]) is int and selection["schema_version"] == 1,
            "unexpected selection version")
    run_id = selection["run_id"]
    require(type(run_id) is str and len(run_id) == 36 and str(uuid.UUID(run_id)) == run_id,
            "invalid selected run ID")
    require(type(selection["symbol"]) is str and SYMBOL.fullmatch(selection["symbol"]), "invalid symbol")
    require(selection["market"] in ("spot", "usd_m_perpetual"), "invalid market")
    require(type(selection["event_count"]) is int and selection["event_count"] > 0, "invalid event count")
    require(selection["source_id"] == f"binance-raw:{selection['market']}:{run_id}", "source identity mismatch")
    require(selection["upstream_completeness_verified"] is False and selection["independently_attested"] is False,
            "unexpected upstream assurance")
    digests = selection["sha256"]
    require(type(digests) is dict and set(digests) == set(paths(run_id)), "unexpected selected artifact paths")
    require(all(valid_digest(digest) for digest in digests.values()), "invalid artifact digest")
    return selection


class Review:
    def __init__(self, root, root_fd, receipts_fd):
        self.root = root
        self.root_fd = root_fd
        self.receipts_fd = receipts_fd
        self.root_before = identity(os.fstat(root_fd))
        self.receipts_before = identity(os.fstat(receipts_fd))
        self.observed = {}

    def location(self, relative):
        if relative.startswith("receipts/"):
            return self.receipts_fd, relative.split("/", 1)[1]
        return self.root_fd, relative

    def read(self, relative, limit, expected):
        parent, name = self.location(relative)
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = identity(os.fstat(fd))
            raw = bytearray()
            read_regular(fd, limit, raw.extend)
            require(hashlib.sha256(raw).hexdigest() == expected, "selected digest mismatch")
            require(before == identity(os.fstat(fd)) == identity(os.stat(name, dir_fd=parent, follow_symlinks=False)),
                    "selected artifact changed")
            self.observed[relative] = before
            return bytes(raw)
        finally:
            os.close(fd)

    def recheck(self):
        for relative, before in self.observed.items():
            parent, name = self.location(relative)
            require(identity(os.stat(name, dir_fd=parent, follow_symlinks=False)) == before,
                    "previously reviewed artifact changed")
        require(self.receipts_before == identity(os.fstat(self.receipts_fd)) ==
                identity(os.stat("receipts", dir_fd=self.root_fd, follow_symlinks=False)), "receipt directory changed")
        require(self.root_before == identity(os.fstat(self.root_fd)) == identity(self.root.lstat()), "capture root changed")


@contextmanager
def pinned_review(root):
    root = Path(root).absolute()
    fd = open_directory(root)
    try:
        receipts = open_directory("receipts", dir_fd=fd)
        try:
            review = Review(root, fd, receipts)
            yield review
            review.recheck()
        finally:
            os.close(receipts)
    finally:
        os.close(fd)


def verify(root, selected_digest, *, instrument_validator=None):
    require(valid_digest(selected_digest), "invalid selected digest")
    with pinned_review(root) as review:
        selection = validate_selection(parse_json(review.read("selection.json", MAX_SELECTION, selected_digest)))
        run_id, symbol, market = (selection[key] for key in ("run_id", "symbol", "market"))
        limits = paths(run_id)
        def read(relative):
            return review.read(relative, limits[relative], selection["sha256"][relative])
        completion = parse_json(read("completion.json"))
        journal = read(f"receipts/{run_id}.jsonl")
        # A copied capture can be reviewed in a new directory. The original
        # recorded path is a label only, never an input locator.
        recorded = Path(completion["receipt_path"])
        require(recorded.is_absolute() and recorded.parent.name == "receipts"
                and recorded.name == f"{run_id}.jsonl" and ".." not in recorded.parts,
                "invalid original receipt path")
        observed_id, _, _ = validate_completion(completion, recorded.parent, symbol, market, raw=journal)
        require(observed_id == run_id, "completion identity mismatch")
        instrument = parse_json(read("instrument.json"))
        require(type(instrument) is dict, "invalid instrument envelope")
        if instrument_validator is not None:
            instrument_validator(instrument, market, symbol)
        bundle = parse_json(read("qualified.json"))
        dataset = validate_bundle(bundle, journal, run_id, symbol, market)
        del bundle, journal
        require(dataset["event_count"] == selection["event_count"], "selected event count mismatch")
        replay = parse_json(read("replay.json"))
        validate_replay(replay, dataset)
        return {"schema_version": 1, "kind": "offline_depth_selection_review",
                "selection_sha256": selected_digest, "run_id": run_id, "symbol": symbol, "market": market,
                "event_count": selection["event_count"], "artifact_bytes_verified": True,
                "retained_contract_verified": True, "replay_executed": False,
                "upstream_completeness_verified": False, "independently_attested": False,
                "deployment_authorized": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args()
    try:
        result = verify(args.root, args.sha256)
    except (AcquisitionError, OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, OverflowError):
        print("Selected depth acquisition refused", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
