#!/usr/bin/env python3
"""F03.03: retain a fresh public-depth capture and its no-order replay evidence."""

import argparse
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import uuid

from production_release_gate import identity, read_regular

MAX_ARTIFACT_BYTES = 256 * 1024 * 1024
MAX_JOURNAL_BYTES = 64 * 1024 * 1024
MAX_INSTRUMENT_BYTES = 1024 * 1024


class AcquisitionError(Exception):
    """Acquisition refused; retain the incomplete directory for inspection."""


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def read_bytes(path, limit, *, observed=None):
    path = Path(path).absolute()
    parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parent_before = identity(os.fstat(parent))
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = identity(os.fstat(fd))
            data = bytearray()
            read_regular(fd, limit, data.extend)
            if before != identity(os.fstat(fd)) or before != identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)):
                raise AcquisitionError("artifact identity changed")
            if parent_before != identity(os.fstat(parent)) or parent_before != identity(path.parent.lstat()):
                raise AcquisitionError("artifact parent changed")
            if observed is not None:
                snapshot = (before, parent_before[:2])
                if path in observed and observed[path] != snapshot:
                    raise AcquisitionError("previously read artifact replaced")
                observed[path] = snapshot
            return bytes(data)
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def parse_json(data):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise AcquisitionError("duplicate JSON key")
            result[key] = value
        return result

    def invalid_constant(_):
        raise AcquisitionError("non-finite JSON number")

    return json.loads(data.decode("utf-8"), object_pairs_hook=unique, parse_constant=invalid_constant,
                      parse_float=Decimal)


def write_bytes(path, data):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def publish_selection(root, selection):
    """Publish complete bytes exclusively; retain ambiguous output on failure."""
    data = (json.dumps(selection, sort_keys=True, indent=2) + "\n").encode("utf-8")
    root = Path(root).absolute()
    parent = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fd = os.open(".selection.tmp", os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                     0o600, dir_fd=parent)
        try:
            with os.fdopen(fd, "wb", closefd=False) as stream:
                stream.write(data)
                stream.flush()
            os.fsync(fd)
            meta = os.fstat(fd)
            before = identity(meta)
            if (meta.st_uid != os.geteuid() or stat.S_IMODE(meta.st_mode) != 0o600
                    or before != identity(os.stat(".selection.tmp", dir_fd=parent, follow_symlinks=False))):
                raise AcquisitionError("selection staging identity changed")
            os.link(".selection.tmp", "selection.json", src_dir_fd=parent, dst_dir_fd=parent,
                    follow_symlinks=False)
            linked = os.fstat(fd)
            if (linked.st_nlink != 2 or identity(linked) != identity(os.stat("selection.json", dir_fd=parent, follow_symlinks=False))
                    or identity(linked) != identity(os.stat(".selection.tmp", dir_fd=parent, follow_symlinks=False))):
                raise AcquisitionError("selection publication identity changed")
            os.unlink(".selection.tmp", dir_fd=parent)
            final = identity(os.fstat(fd))
            os.lseek(fd, 0, os.SEEK_SET)
            raw = bytearray()
            read_regular(fd, MAX_INSTRUMENT_BYTES, raw.extend)
            if raw != data:
                raise AcquisitionError("selection bytes changed")
            parent_before = identity(os.fstat(parent))
            os.fsync(parent)
            if (final != identity(os.fstat(fd))
                    or final != identity(os.stat("selection.json", dir_fd=parent, follow_symlinks=False))
                    or parent_before != identity(os.fstat(parent)) or parent_before != identity(root.lstat())):
                raise AcquisitionError("selection publication changed")
        finally:
            os.close(fd)
    finally:
        os.close(parent)
    return root / "selection.json"


def run_stage(command, output, timeout, env):
    # Preserve stdout and stderr even on failure. Never echo credentials or
    # an underlying database diagnostic to the operator's terminal.
    with output.open("xb") as stdout, output.with_suffix(".stderr").open("xb") as stderr:
        try:
            result = subprocess.run(
                command, stdout=stdout, stderr=stderr, timeout=timeout,
                env=env, check=False,
            )
        except subprocess.TimeoutExpired:
            raise AcquisitionError(f"{output.stem} timed out; do not reuse the run") from None
        finally:
            for stream in (stdout, stderr):
                stream.flush()
                os.fsync(stream.fileno())
    if result.returncode != 0:
        raise AcquisitionError(f"{output.stem} exited with status {result.returncode}")


def child_env():
    if not os.environ.get("APEXES_CAPTURE_CLICKHOUSE_URL"):
        raise AcquisitionError("explicit isolated APEXES_CAPTURE_CLICKHOUSE_URL required")
    # Do not pass account credentials, arbitrary tokens or trading configuration.
    keys = ("PATH", "HOME", "LANG", "LC_ALL", "SSL_CERT_FILE", "SSL_CERT_DIR",
            "RUST_LOG", "APEXES_CAPTURE_CLICKHOUSE_URL")
    return {key: os.environ[key] for key in keys if key in os.environ}


def validate_completion(completion, receipts, symbol, market, *, raw=None, observed=None):
    run_id = completion["run_id"]
    if str(uuid.UUID(run_id)) != run_id:
        raise AcquisitionError("noncanonical run ID")
    journal = receipts / f"{run_id}.jsonl"
    if Path(completion["receipt_path"]) != journal:
        raise AcquisitionError("unexpected completion receipt path")
    if completion["stop_reason"] != "duration_elapsed":
        raise AcquisitionError("capture did not finish its requested duration")
    if completion["upstream_completeness_verified"] is not False:
        raise AcquisitionError("unexpected upstream completeness claim")
    if raw is None:
        raw = read_bytes(journal, MAX_JOURNAL_BYTES, observed=observed)
    header = parse_json(raw.split(b"\n", 1)[0])
    if type(header.get("schema_version")) is not int or (header.get("kind"), header.get("schema_version"), header.get("run_id"),
            header.get("symbol"), header.get("market")) != (
                "header", 1, run_id, symbol, market):
        raise AcquisitionError("journal header does not match requested capture")
    return run_id, journal, raw


def validate_bundle(bundle, raw, run_id, symbol, market):
    if bundle["qualification_method"] != "direct_click_house_read":
        raise AcquisitionError("qualification was not a direct capture-store read")
    if bundle["journal"].encode("utf-8") != raw:
        raise AcquisitionError("qualified bundle changed the original journal")
    dataset = bundle["dataset"]
    events = bundle["events"]
    report = dataset["collector_receipts"]
    definition = dataset["manifest"]["definition"]
    if (report["run_id"] != run_id
            or report["symbol"] != symbol or report["market"] != market
            or report["source_id"] != f"binance-raw:{market}:{run_id}"
            or report["source_id"] != definition["source_id"]
            or report["journal_sha256"] != hashlib.sha256(raw).hexdigest()
            or report["independently_attested"] is not False
            or report["upstream_completeness_verified"] is not False
            or type(report["event_count"]) is not int
            or report["event_count"] != dataset["event_count"]):
        raise AcquisitionError("collector receipt identity or provenance mismatch")
    if (dataset["manifest"]["definition"]["dataset_id"] != f"binance-raw-{run_id}"
            or dataset["upstream_completeness_verified"] is not False
            or not isinstance(events, list) or not events
            or type(dataset["event_count"]) is not int
            or dataset["event_count"] != len(events)):
        raise AcquisitionError("qualified dataset identity, count or coverage mismatch")
    return dataset


def validate_replay(replay, dataset):
    if (replay["dataset"] != dataset
            or replay["declared_qualification_method"] != "direct_click_house_read"
            or type(replay["events_observed"]) is not int
            or replay["events_observed"] != dataset["event_count"]
            or type(replay["fills"]) is not int or replay["fills"] != 0
            or replay["independently_attested"] is not False
            or replay["simulated_depth"]["sequence"] != "verified_ranges"):
        raise AcquisitionError("no-order replay evidence mismatch")


def acquire(args):
    if not re.fullmatch(r"[A-Z0-9]{1,32}", args.symbol):
        raise AcquisitionError("symbol must be 1–32 uppercase ASCII letters/digits")
    if not 1 <= args.duration_seconds <= 3600:
        raise AcquisitionError("duration must be 1–3600 seconds")
    env = child_env()
    collector = args.collector.resolve(strict=True)
    manifest = args.manifest.resolve(strict=True)
    instrument = read_bytes(args.instrument, MAX_INSTRUMENT_BYTES)
    parse_json(instrument)
    root = args.output.absolute()
    root.mkdir(mode=0o700)  # Never overwrite, resume or mix prior acquisitions.
    receipts = root / "receipts"
    receipts.mkdir(mode=0o700)
    sync_dir(root.parent)
    instrument_path = root / "instrument.json"
    write_bytes(instrument_path, instrument)
    observed = {}
    if read_bytes(instrument_path, MAX_INSTRUMENT_BYTES, observed=observed) != instrument:
        raise AcquisitionError("instrument publication changed")
    completion_path = root / "completion.json"
    run_stage([str(collector), "--symbol", args.symbol, "--market", args.market,
               "--duration-seconds", str(args.duration_seconds),
               "--receipt-dir", str(receipts)], completion_path,
              args.duration_seconds + 180, env)
    completion_bytes = read_bytes(completion_path, MAX_INSTRUMENT_BYTES, observed=observed)
    run_id, journal, raw = validate_completion(
        parse_json(completion_bytes), receipts, args.symbol, args.market, observed=observed)
    qualified = root / "qualified.json"
    run_stage([str(manifest), "qualify-collector", str(journal)], qualified, 120, env)
    # Preserve the exact bytes that the offline replay is about to consume.
    qualified_bytes = read_bytes(qualified, MAX_ARTIFACT_BYTES, observed=observed)
    dataset = validate_bundle(parse_json(qualified_bytes), raw, run_id,
                              args.symbol, args.market)
    replay_path = root / "replay.json"
    # The no-order replay is offline: do not pass even the capture-store URL.
    offline_env = {key: value for key, value in env.items()
                   if key != "APEXES_CAPTURE_CLICKHOUSE_URL"}
    run_stage([str(manifest), "verify-collector-replay", str(qualified),
               str(instrument_path)], replay_path, 120, offline_env)
    replay_bytes = read_bytes(replay_path, MAX_ARTIFACT_BYTES, observed=observed)
    validate_replay(parse_json(replay_bytes), dataset)
    if read_bytes(journal, MAX_JOURNAL_BYTES, observed=observed) != raw:
        raise AcquisitionError("original journal changed during qualification")
    if (read_bytes(qualified, MAX_ARTIFACT_BYTES, observed=observed) != qualified_bytes
            or read_bytes(instrument_path, MAX_INSTRUMENT_BYTES, observed=observed) != instrument
            or read_bytes(completion_path, MAX_INSTRUMENT_BYTES, observed=observed) != completion_bytes):
        raise AcquisitionError("replay inputs changed during qualification")
    # Check every previously observed leaf again after the final reads.
    for path, (before, parent_id) in observed.items():
        parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            if (identity(os.fstat(parent))[:2] != parent_id
                    or identity(path.parent.lstat())[:2] != parent_id
                    or identity(os.stat(path.name, dir_fd=parent, follow_symlinks=False)) != before):
                raise AcquisitionError("previously read artifact changed")
        finally:
            os.close(parent)
    # This is a local byte commitment, NOT independent upstream attestation.
    selection = {
        "schema_version": 1, "run_id": run_id, "symbol": args.symbol,
        "market": args.market, "event_count": dataset["event_count"],
        "source_id": dataset["manifest"]["definition"]["source_id"],
        "upstream_completeness_verified": False, "independently_attested": False,
        "sha256": {str(path.relative_to(root)): hashlib.sha256(data).hexdigest()
                   for path, data in ((completion_path, completion_bytes),
                                      (journal, raw), (qualified, qualified_bytes),
                                      (instrument_path, instrument), (replay_path, replay_bytes))},
    }
    sync_dir(receipts)
    sync_dir(root)
    return publish_selection(root, selection)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collector", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--instrument", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--market", choices=("spot", "usd_m_perpetual"), required=True)
    parser.add_argument("--duration-seconds", type=int, required=True)
    args = parser.parse_args()
    try:
        marker = acquire(args)
    except (AcquisitionError, OSError, ValueError, KeyError, TypeError, AttributeError, RecursionError, OverflowError) as error:
        # Avoid printing exception details from arbitrary malformed subprocess JSON.
        message = str(error) if isinstance(error, AcquisitionError) else type(error).__name__
        print(f"Acquisition refused: {message}", file=sys.stderr)
        return 1
    print(marker)
    return 0


if __name__ == "__main__":
    sys.exit(main())
