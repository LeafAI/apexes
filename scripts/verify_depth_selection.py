#!/usr/bin/env python3
"""Offline review of a selected public-depth acquisition; no store or subprocess."""
import argparse
import json
from pathlib import Path
import re
import sys
import uuid

from acquire_depth_evidence import (AcquisitionError, MAX_ARTIFACT_BYTES,
                                    MAX_INSTRUMENT_BYTES, MAX_JOURNAL_BYTES,
                                    parse_json, validate_bundle, validate_completion,
                                    validate_replay)
from depth_evidence_pinning import pinned_directory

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
    """Prepare a selected closure before any large artifact is read."""

    def __init__(self, directory, selected_digest):
        require(valid_digest(selected_digest), "invalid selected digest")
        self.directory = directory
        self.selected_digest = selected_digest
        self.selection = validate_selection(parse_json(directory.read(
            "selection.json", MAX_SELECTION, selected_digest)))
        self.receipts = directory.child("receipts")
        self.limits = paths(self.selection["run_id"])
        # Pin every selected leaf now, not at first semantic use. A paired
        # review can prepare both closures before reading either large bundle.
        for relative in self.limits:
            parent, name = self.location(relative)
            parent.pin(name)

    def location(self, relative):
        if relative.startswith("receipts/"):
            return self.receipts, relative.split("/", 1)[1]
        return self.directory, relative

    def read(self, relative):
        parent, name = self.location(relative)
        return parent.read(name, self.limits[relative], self.selection["sha256"][relative])


def verify_prepared(prepared, *, instrument_validator=None, bundle_validator=None):
    selection = prepared.selection
    run_id, symbol, market = (selection[key] for key in ("run_id", "symbol", "market"))
    completion = parse_json(prepared.read("completion.json"))
    journal = prepared.read(f"receipts/{run_id}.jsonl")
    # A copied capture can be reviewed in a new directory. The original
    # recorded path is a label only, never an input locator.
    recorded = Path(completion["receipt_path"])
    require(recorded.is_absolute() and recorded.parent.name == "receipts"
            and recorded.name == f"{run_id}.jsonl" and ".." not in recorded.parts,
            "invalid original receipt path")
    observed_id, _, _ = validate_completion(completion, recorded.parent, symbol, market, raw=journal)
    require(observed_id == run_id, "completion identity mismatch")
    instrument = parse_json(prepared.read("instrument.json"))
    require(type(instrument) is dict, "invalid instrument envelope")
    if instrument_validator is not None:
        instrument_validator(instrument, market, symbol)
    bundle = parse_json(prepared.read("qualified.json"))
    dataset = validate_bundle(bundle, journal, run_id, symbol, market)
    if bundle_validator is not None:
        bundle_validator(bundle, journal, selection)
    del bundle, journal
    require(dataset["event_count"] == selection["event_count"], "selected event count mismatch")
    replay = parse_json(prepared.read("replay.json"))
    validate_replay(replay, dataset)
    return {"schema_version": 1, "kind": "offline_depth_selection_review",
            "selection_sha256": prepared.selected_digest, "run_id": run_id, "symbol": symbol, "market": market,
            "event_count": selection["event_count"], "artifact_bytes_verified": True,
            "retained_contract_verified": True, "replay_executed": False,
            "upstream_completeness_verified": False, "independently_attested": False,
            "deployment_authorized": False}


def verify(root, selected_digest, *, instrument_validator=None):
    require(valid_digest(selected_digest), "invalid selected digest")
    with pinned_directory(root) as directory:
        return verify_prepared(Review(directory, selected_digest),
                               instrument_validator=instrument_validator)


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
